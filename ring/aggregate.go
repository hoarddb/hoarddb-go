// Copyright 2026 Boeger IT Sh.p.k
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package ring

import (
	"context"

	"github.com/hoarddb/hoarddb-bson/bson"
	ringwire "github.com/hoarddb/hoarddb-wire"
)

// AggregateQuery names one maintained aggregate of a store field, or asks for all of them.
// Kind is "sum", "sum by", "count by" or "describe"; Field is the summed element path (sum and
// sum by), By the grouping path (sum by and count by). Limit and After page a by form: a Limit
// of 0 takes the server's default of 100, at most 10000 for one document ([Bucket.Aggregate])
// and 1000 across a bucket ([Bucket.AggregateAll]).
//
// Filter narrows the documents [Bucket.AggregateAll] reads: one BSON document of equality
// matches on the bucket's scalar fields, as [Bucket.List] takes, or nil for every document.
// [Bucket.Aggregate] reads one document and refuses a Filter.
type AggregateQuery struct {
	Kind, Field, By string
	Filter          any
	Limit           int
	After           []byte
}

// AggregatePage is an aggregate read's answer: the BSON document ({sum}, {values: [...]} or
// {aggregates: [...]}), and for a by form whether more values follow and the cursor to resume.
// Scanned is how many elements the server read to answer [Bucket.AggregateAll]; it is 0 for
// [Bucket.Aggregate], which reads a number the server keeps current.
type AggregatePage struct {
	Document bson.Raw
	More     bool
	Cursor   []byte
	Scanned  int
}

// AggregateNumber is a sum: an int64 until a double was added to the store, a float64 after.
type AggregateNumber struct {
	Int     int64
	Float   float64
	IsFloat bool
}

var aggregateKinds = map[string]byte{
	"describe": ringwire.AggregateReadDescribe, "sum": ringwire.AggregateReadSum, "sum by": ringwire.AggregateReadSumBy, "count by": ringwire.AggregateReadCountBy,
}

// Aggregate reads a maintained aggregate of a store field of document id. The aggregate must be
// declared on the field when the bucket is created; an undeclared one is refused naming the ones
// the field keeps. A hashStore, btreeStore, heapStore, fifoStore or lifoStore field takes it.
func (b *Bucket) Aggregate(ctx context.Context, id, field string, query AggregateQuery) (AggregatePage, error) {
	kind, ok := aggregateKinds[query.Kind]
	if !ok {
		return AggregatePage{}, refuse(ringwire.CodeInvalidArgument, "Aggregate kind %q is not describe, sum, sum by or count by", query.Kind)
	}
	if query.Limit < 0 || query.Limit > 10000 {
		return AggregatePage{}, refuse(ringwire.CodeInvalidArgument, "Aggregate asks for limit %d; ask for 0 (the default 100) to 10000", query.Limit)
	}
	if query.Filter != nil {
		return AggregatePage{}, refuse(ringwire.CodeInvalidArgument, "Aggregate reads the aggregate of one document, %q, and takes no Filter. Drop Filter, or call AggregateAll to sum or count field %s across the documents the filter matches", id, field)
	}
	reply, err := b.storeRead(ctx, id, field, ringwire.RingClassAggregate, func(read *ringwire.RingRead) {
		read.Aggregate = &ringwire.RingAggregateRead{Kind: kind, Field: query.Field, By: query.By}
		read.Limit, read.After = uint16(query.Limit), query.After
	})
	if err != nil {
		return AggregatePage{}, err
	}
	if len(reply.Aggregate) == 0 {
		return AggregatePage{}, unreadable("the server answered an aggregate read of %s without a document", field)
	}
	return AggregatePage{Document: bson.Raw(reply.Aggregate), More: reply.More, Cursor: reply.Cursor}, nil
}

// bucketAggregateKinds are the kinds AggregateAll takes. There is no describe across a bucket:
// nothing is declared for these reads.
var bucketAggregateKinds = map[string]byte{
	"sum": ringwire.AggregateReadBucketSum, "sum by": ringwire.AggregateReadBucketSumBy, "count by": ringwire.AggregateReadBucketCountBy,
}

// AggregateAll sums or counts a store field over every document of the bucket, or over the
// documents query.Filter matches. Nothing is declared for it and nothing is kept current: the
// server reads every element of the field in every matching document on each call, and on each
// page of a by form, so the cost grows with the data and [AggregatePage.Scanned] says how many
// elements it read. An element a Claim holds is counted. For a number read often, declare an
// aggregate on the field and read it per document with [Bucket.Aggregate].
//
// query.Kind is "sum", "sum by" or "count by". A page of a by form holds at most 1000 values;
// pass [AggregatePage.Cursor] as After while [AggregatePage.More] is true. A hashStore,
// btreeStore, heapStore, fifoStore or lifoStore field takes it. The server needs cluster
// version 9.
func (b *Bucket) AggregateAll(ctx context.Context, field string, query AggregateQuery) (AggregatePage, error) {
	kind, ok := bucketAggregateKinds[query.Kind]
	if !ok {
		return AggregatePage{}, refuse(ringwire.CodeInvalidArgument, "AggregateAll kind %q is not sum, sum by or count by", query.Kind)
	}
	if query.Limit < 0 || query.Limit > ringwire.BucketAggregateMaxLimit {
		return AggregatePage{}, refuse(ringwire.CodeInvalidArgument, "AggregateAll asks for limit %d; ask for 0 (the default 100) to %d", query.Limit, ringwire.BucketAggregateMaxLimit)
	}
	filter, err := filterBytes(query.Filter)
	if err != nil {
		return AggregatePage{}, refuse(ringwire.CodeInvalidArgument, "the AggregateAll filter is one document of equality matches such as bson.D{{Key: \"City\", Value: \"Oslo\"}}: %w", err)
	}
	reply, err := b.keyed(ctx, nil, func(info BucketInfo) (ringwire.RingKeyedRequest, error) {
		declared, err := b.storeField(info, field)
		if err != nil {
			return ringwire.RingKeyedRequest{}, err
		}
		// No document id: the wire writes the bucket marker in its place, and the request goes
		// to the node this client dialled, which asks every owner of the bucket.
		read := readHeader(info, ringwire.RingClassAggregate, nil)
		read.FieldID, read.Options.Snapshot = declared.ID, b.snapshot
		read.Aggregate = &ringwire.RingAggregateRead{Kind: kind, Field: query.Field, By: query.By, Filter: filter}
		read.Limit, read.After = uint16(query.Limit), query.After
		return ringwire.RingKeyedRequest{Read: &read}, nil
	})
	if err != nil {
		return AggregatePage{}, err
	}
	if len(reply.Aggregate) == 0 {
		return AggregatePage{}, unreadable("the server answered an aggregate read of %s across %s without a document", field, b.where())
	}
	page := AggregatePage{Document: bson.Raw(reply.Aggregate), More: reply.More, Cursor: reply.Cursor}
	if reply.Scanned != nil {
		page.Scanned = int(*reply.Scanned)
	}
	return page, nil
}

// SumAll returns the sum of elementField over a store field of every document of the bucket, or
// of the documents filter matches (nil for all): 0 when none holds an element. It reads every
// element on each call; see [Bucket.AggregateAll].
func (b *Bucket) SumAll(ctx context.Context, field, elementField string, filter any) (AggregateNumber, error) {
	page, err := b.AggregateAll(ctx, field, AggregateQuery{Kind: "sum", Field: elementField, Filter: filter})
	if err != nil {
		return AggregateNumber{}, err
	}
	return sumOf(page, field)
}

// SumByAll returns one page of the sums of elementField per value of by across the bucket, in
// by order. See [Bucket.AggregateAll].
func (b *Bucket) SumByAll(ctx context.Context, field, elementField, by string, filter any, limit int, after []byte) (AggregatePage, error) {
	return b.AggregateAll(ctx, field, AggregateQuery{Kind: "sum by", Field: elementField, By: by, Filter: filter, Limit: limit, After: after})
}

// CountByAll returns one page of the element counts per value of by across the bucket, in by
// order. See [Bucket.AggregateAll].
func (b *Bucket) CountByAll(ctx context.Context, field, by string, filter any, limit int, after []byte) (AggregatePage, error) {
	return b.AggregateAll(ctx, field, AggregateQuery{Kind: "count by", By: by, Filter: filter, Limit: limit, After: after})
}

// Sum returns the maintained sum of elementField over a store field: 0 for an empty store.
func (b *Bucket) Sum(ctx context.Context, id, field, elementField string) (AggregateNumber, error) {
	page, err := b.Aggregate(ctx, id, field, AggregateQuery{Kind: "sum", Field: elementField})
	if err != nil {
		return AggregateNumber{}, err
	}
	return sumOf(page, field)
}

// sumOf reads the number of a sum answer: an int64, or a float64 once a double was summed.
func sumOf(page AggregatePage, field string) (AggregateNumber, error) {
	sumAnswer, err := page.Document.LookupErr("sum")
	if err != nil {
		return AggregateNumber{}, unreadable("the sum answer of %s has no sum: %w", field, err)
	}
	if whole, ok := sumAnswer.Int64OK(); ok {
		return AggregateNumber{Int: whole}, nil
	}
	if real, ok := sumAnswer.DoubleOK(); ok {
		return AggregateNumber{Float: real, IsFloat: true}, nil
	}
	return AggregateNumber{}, unreadable("the sum answer of %s is a %s, not a number", field, sumAnswer.Type)
}

// SumBy returns one page of the sums of elementField per value of by, in by order.
func (b *Bucket) SumBy(ctx context.Context, id, field, elementField, by string, limit int, after []byte) (AggregatePage, error) {
	return b.Aggregate(ctx, id, field, AggregateQuery{Kind: "sum by", Field: elementField, By: by, Limit: limit, After: after})
}

// CountBy returns one page of the element counts per value of by, in by order.
func (b *Bucket) CountBy(ctx context.Context, id, field, by string, limit int, after []byte) (AggregatePage, error) {
	return b.Aggregate(ctx, id, field, AggregateQuery{Kind: "count by", By: by, Limit: limit, After: after})
}

// DescribeStore returns every aggregate a store field keeps and its current value.
func (b *Bucket) DescribeStore(ctx context.Context, id, field string) (bson.Raw, error) {
	page, err := b.Aggregate(ctx, id, field, AggregateQuery{Kind: "describe"})
	return page.Document, err
}
