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
	"fmt"

	"github.com/hoarddb/hoarddb-bson/bson"
	ringwire "github.com/hoarddb/hoarddb-wire"
)

const (
	defaultPageLimit = 100
	// maxPeekCount is the most elements a peek or a pop reads: the server's pop limit cap,
	// which is the contract (build SPEC-GAP U85-4). A store list page may be 1000.
	maxPeekCount = 100
	// maxElementKey is the longest element key or heap entry id.
	maxElementKey = 1024
	// maxNearestVector is the longest query vector a nearest sends: 4096 float32 values.
	maxNearestVector = 16384
)

func rawList(elements [][]byte) []bson.Raw {
	out := make([]bson.Raw, len(elements))
	for i, element := range elements {
		out[i] = bson.Raw(element)
	}
	return out
}

// expandedList is rawList that leaves a read with no expansion with none, so a plain page
// carries no empty slice.
func expandedList(answers [][]byte) []bson.Raw {
	if len(answers) == 0 {
		return nil
	}
	return rawList(answers)
}

// storeRead sends a read class that names a store field of document id.
func (b *Bucket) storeRead(ctx context.Context, id, field string, class byte, fill func(*ringwire.RingRead)) (ringwire.RingReply, error) {
	encoded, _, err := encodedID(id)
	if err != nil {
		return ringwire.RingReply{}, err
	}
	return b.keyed(ctx, nil, func(info BucketInfo) (ringwire.RingKeyedRequest, error) {
		declared, err := b.storeField(info, field)
		if err != nil {
			return ringwire.RingKeyedRequest{}, err
		}
		read := readHeader(info, class, encoded)
		read.FieldID, read.Options.Snapshot = declared.ID, b.snapshot
		fill(&read)
		return ringwire.RingKeyedRequest{Read: &read}, nil
	})
}

// Peek returns up to count elements (1 to 100) a pop would take, next first, without
// removing them. An empty store gives an empty slice.
func (b *Bucket) Peek(ctx context.Context, id, field string, count int) ([]bson.Raw, error) {
	page, err := b.PeekKeyed(ctx, id, field, count)
	return page.Elements, err
}

// PeekKeyed is Peek that also returns the entry ids and priorities of a heapStore's
// elements. A fifoStore or lifoStore has no keys.
func (b *Bucket) PeekKeyed(ctx context.Context, id, field string, count int) (ElementPage, error) {
	if count < 1 || count > maxPeekCount {
		return ElementPage{}, refuse(ringwire.CodeInvalidArgument, "Peek asks for %d elements; ask for 1 to %d (to read more, page with StoreList)", count, maxPeekCount)
	}
	reply, err := b.storeRead(ctx, id, field, ringwire.RingClassPeek, func(read *ringwire.RingRead) { read.Limit = uint16(count) })
	if err != nil {
		return ElementPage{}, err
	}
	return ElementPage{Elements: rawList(reply.Elements), Keys: reply.Keys, Priorities: reply.Priorities}, nil
}

// StoreGet reads the element a hashStore or btreeStore field holds under key, or a heapStore
// field holds under entry id key, without removing it. An absent key is an error wrapping
// [ErrNotFound].
func (b *Bucket) StoreGet(ctx context.Context, id, field, key string) (bson.Raw, error) {
	if len(key) < 1 || len(key) > maxElementKey {
		return nil, refuse(ringwire.CodeInvalidArgument, "StoreGet of field %q reads a key of 1 to %d bytes and this one is %d", field, maxElementKey, len(key))
	}
	reply, err := b.storeRead(ctx, id, field, ringwire.RingClassStoreGet, func(read *ringwire.RingRead) { read.Key = key })
	if err != nil {
		return nil, err
	}
	element, found, err := foundOne(reply)
	if err != nil {
		return nil, fmt.Errorf("ring: reading key %q of field %q of %q in bucket %s: %w", key, field, id, b.where(), err)
	}
	if !found {
		return nil, fmt.Errorf("ring: field %q of %q in bucket %s has no key %q. List the keys with StoreList: %w", field, id, b.where(), key, ErrNotFound)
	}
	return element, nil
}

// StoreList reads one page of a store field, limit elements at most (0 means 100, the
// ceiling is 1000). Pass the previous page's Cursor as after to continue; nil starts at the
// first element.
func (b *Bucket) StoreList(ctx context.Context, id, field string, limit int, after []byte) (ElementPage, error) {
	if limit == 0 {
		limit = defaultPageLimit
	}
	if limit < 1 || limit > 1000 {
		return ElementPage{}, refuse(ringwire.CodeInvalidArgument, "StoreList asks for %d elements; ask for 1 to 1000", limit)
	}
	reply, err := b.storeRead(ctx, id, field, ringwire.RingClassStoreList, func(read *ringwire.RingRead) {
		read.Limit, read.After = uint16(limit), after
	})
	if err != nil {
		return ElementPage{}, err
	}
	return ElementPage{Elements: rawList(reply.Elements), Keys: reply.Keys, Priorities: reply.Priorities, More: reply.More, Cursor: reply.Cursor}, nil
}

// StoreListExpanded is StoreList of a hashStore or btreeStore that also reads, by key, the
// document each element key names in the far bucket: one call, one round trip, never a scan.
// expand names the far bucket (or leaves it empty when the field is declared 'of' it); Fields and
// Where apply as in ExpandRequest. A nil expand with local true sends local alone, which the
// node refuses: local belongs to keyed reads and to expand. A key whose document is gone comes back with expanded false.
// local lets a ready copy on the node answer; the page says which side did in Served.
func (b *Bucket) StoreListExpanded(ctx context.Context, id, field string, limit int, after []byte, expand *ExpandRequest, local bool) (ElementPage, error) {
	if limit == 0 {
		limit = defaultPageLimit
	}
	if limit < 1 || limit > 1000 {
		return ElementPage{}, refuse(ringwire.CodeInvalidArgument, "StoreListExpanded asks for %d elements; ask for 1 to 1000", limit)
	}
	var requests []ExpandRequest
	if expand != nil {
		requests = []ExpandRequest{*expand}
	}
	options, err := readOptions(requests, local)
	if err != nil {
		return ElementPage{}, err
	}
	reply, err := b.storeRead(ctx, id, field, ringwire.RingClassStoreList, func(read *ringwire.RingRead) {
		read.Limit, read.After, read.Options = uint16(limit), after, options
	})
	if err != nil {
		return ElementPage{}, err
	}
	return ElementPage{Elements: rawList(reply.Elements), Keys: reply.Keys, Priorities: reply.Priorities, More: reply.More, Cursor: reply.Cursor,
		Expanded: expandedList(reply.Expanded), Served: reply.Served}, nil
}

// StoreCount returns how many elements a store field holds.
func (b *Bucket) StoreCount(ctx context.Context, id, field string) (int64, error) {
	reply, err := b.storeRead(ctx, id, field, ringwire.RingClassStoreCount, func(*ringwire.RingRead) {})
	if err != nil {
		return 0, err
	}
	if reply.Count == nil {
		return 0, unreadable("the server answered a store count of %s without a count", field)
	}
	return *reply.Count, nil
}

// LeaseGet reads the messages a lease still holds, so a client that lost the reply of a claim
// can recover them. Found is false when the lease is gone; then claim again.
func (b *Bucket) LeaseGet(ctx context.Context, id, field string, lease [16]byte) (LeaseRead, error) {
	reply, err := b.storeRead(ctx, id, field, ringwire.RingClassLeaseGet, func(read *ringwire.RingRead) { read.Lease = lease })
	if err != nil {
		return LeaseRead{}, err
	}
	found := reply.Found != nil && *reply.Found
	return LeaseRead{Found: found, Elements: rawList(reply.Elements)}, nil
}

// leaseOp sends a claim, ack, release or extend on a fifoStore or lifoStore field.
func (b *Bucket) leaseOp(ctx context.Context, id, field string, options []CallOption, fill func(*ringwire.Op)) (ringwire.RingReply, error) {
	encoded, _, err := encodedID(id)
	if err != nil {
		return ringwire.RingReply{}, err
	}
	return b.keyed(ctx, options, func(info BucketInfo) (ringwire.RingKeyedRequest, error) {
		declared, err := b.storeField(info, field)
		if err != nil {
			return ringwire.RingKeyedRequest{}, err
		}
		op := headerOp(info, 0, encoded)
		op.Fields = []ringwire.FieldOp{{FieldID: declared.ID}}
		fill(&op)
		return ringwire.RingKeyedRequest{Op: op}, nil
	})
}

// Claim leases up to count messages from a fifoStore or lifoStore field without removing
// them. Ack the lease when they are handled, Release it to put them back, or let it run out.
// A store with nothing to lease gives a zero lease id and no elements.
func (b *Bucket) Claim(ctx context.Context, id, field string, count int, options ...CallOption) (Lease, error) {
	if count < 1 || count > 65535 {
		return Lease{}, refuse(ringwire.CodeInvalidArgument, "Claim asks for %d messages; ask for 1 to 65535 (the server's own ceiling applies)", count)
	}
	reply, err := b.leaseOp(ctx, id, field, options, func(op *ringwire.Op) { op.Class, op.Count = ringwire.OpClaim, uint16(count) })
	if err != nil {
		return Lease{}, err
	}
	lease := Lease{Elements: rawList(reply.Elements), Write: writeResult(reply)}
	copy(lease.ID[:], reply.Lease)
	return lease, nil
}

func (b *Bucket) leaseChange(ctx context.Context, id, field string, options []CallOption, fill func(*ringwire.Op)) (LeaseChange, error) {
	reply, err := b.leaseOp(ctx, id, field, options, fill)
	if err != nil {
		return LeaseChange{}, err
	}
	return LeaseChange{Write: writeResult(reply), Live: reply.Found != nil && *reply.Found}, nil
}

// Ack confirms a lease: its messages are removed for good.
func (b *Bucket) Ack(ctx context.Context, id, field string, lease [16]byte, options ...CallOption) (LeaseChange, error) {
	return b.leaseChange(ctx, id, field, options, func(op *ringwire.Op) { op.Class, op.LeaseID = ringwire.OpAck, lease })
}

// Release gives a lease back: its messages return to the store.
func (b *Bucket) Release(ctx context.Context, id, field string, lease [16]byte, options ...CallOption) (LeaseChange, error) {
	return b.leaseChange(ctx, id, field, options, func(op *ringwire.Op) { op.Class, op.LeaseID = ringwire.OpRelease, lease })
}

// Extend moves a live lease's deadline to leaseMs milliseconds (1000 to 3600000) from now.
func (b *Bucket) Extend(ctx context.Context, id, field string, lease [16]byte, leaseMs int64, options ...CallOption) (LeaseChange, error) {
	return b.leaseChange(ctx, id, field, options, func(op *ringwire.Op) {
		op.Class, op.LeaseID, op.Until = ringwire.OpExtend, lease, leaseMs
	})
}

// Nearest returns the K elements of a store field of document id closest to query.Vector, best first, with their
// keys and scores. A hashStore, btreeStore, heapStore, fifoStore or lifoStore field takes it; a blobStore is refused.
// To search a vector field across the documents of the bucket, call [Bucket.NearestAll].
func (b *Bucket) Nearest(ctx context.Context, id, field string, query NearestQuery) (NearestResult, error) {
	k, metric, err := resolveNearest("Nearest", query)
	if err != nil {
		return NearestResult{}, err
	}
	if query.Filter != nil {
		return NearestResult{}, refuse(ringwire.CodeInvalidArgument, "Nearest searches the store of one document, %q, and takes no Filter. Drop Filter, or call NearestAll to search a vector field across the documents the filter matches", id)
	}
	element := query.Field
	if element == "" {
		element = "Vector"
	}
	reply, err := b.storeRead(ctx, id, field, ringwire.RingClassNearest, func(read *ringwire.RingRead) {
		read.Nearest = &ringwire.RingNearest{Metric: metric, K: uint8(k), Field: element, Vector: query.Vector}
	})
	if err != nil {
		return NearestResult{}, err
	}
	return nearestResultOf(field, reply)
}

// NearestAll returns the K documents of the bucket whose vector field is closest to
// query.Vector, best first, with their scores: the documents query.Filter matches, or every
// document. field is declared vector or vector(n); a query for a vector(n) field holds n values.
//
//	hits, err := articles.NearestAll(ctx, "Embedding", ring.NearestQuery{Vector: ring.Vector(embedding), K: 5})
//
// The search is exact and nothing is kept for it: on each call the server scores every document
// the filter keeps, so the cost grows with the bucket. A node refuses a search that scores more
// than its query.nearest_max_documents (100,000 unless set); narrow it with Filter.
// [NearestResult.Scanned] is how many documents were scored and [NearestResult.Skipped] how many
// held no vector in the field, or one of another length in a field declared vector; a document
// the filter leaves out is in neither. Equal scores come back in the same order from every node.
// The server needs cluster version 9.
func (b *Bucket) NearestAll(ctx context.Context, field string, query NearestQuery) (NearestResult, error) {
	k, metric, err := resolveNearest("NearestAll", query)
	if err != nil {
		return NearestResult{}, err
	}
	if query.Field != "" {
		return NearestResult{}, refuse(ringwire.CodeInvalidArgument, "NearestAll searches field %s of the documents and names no element field; drop Field %q. To search the elements of one document's store, call Bucket.Nearest with the document id", field, query.Field)
	}
	filter, err := filterBytes(query.Filter)
	if err != nil {
		return NearestResult{}, refuse(ringwire.CodeInvalidArgument, "the NearestAll filter is one document of equality matches such as bson.D{{Key: \"Lang\", Value: \"en\"}}: %w", err)
	}
	reply, err := b.keyed(ctx, nil, func(info BucketInfo) (ringwire.RingKeyedRequest, error) {
		declared, err := b.vectorField(info, field)
		if err != nil {
			return ringwire.RingKeyedRequest{}, err
		}
		// No document id: the wire writes the bucket marker in its place, and the request goes
		// to the node this client dialled, which asks every owner of the bucket.
		read := readHeader(info, ringwire.RingClassNearest, nil)
		read.FieldID = declared.ID
		read.Nearest = &ringwire.RingNearest{Metric: metric, K: uint8(k), Vector: query.Vector, Filter: filter}
		return ringwire.RingKeyedRequest{Read: &read}, nil
	})
	if err != nil {
		return NearestResult{}, err
	}
	return nearestResultOf(field, reply)
}

// nearestResultOf turns a nearest reply into the caller's result, refusing a reply that cannot be
// read as one: no counts, or fewer scores than elements.
func nearestResultOf(field string, reply ringwire.RingReply) (NearestResult, error) {
	if reply.Scanned == nil || reply.Skipped == nil {
		return NearestResult{}, unreadable("the server answered a nearest of %s without scanned and skipped", field)
	}
	if len(reply.Scores) != len(reply.Elements) {
		return NearestResult{}, unreadable("the server answered a nearest without a score per element (%d elements, %d scores)", len(reply.Elements), len(reply.Scores))
	}
	return NearestResult{
		Elements: rawList(reply.Elements),
		Keys:     reply.Keys,
		Scores:   reply.Scores,
		Scanned:  int(*reply.Scanned),
		Skipped:  int(*reply.Skipped),
	}, nil
}

// resolveNearest applies the defaults of a NearestQuery's k and metric and refuses a bad k,
// metric or vector before anything is sent. method is the caller's name, for the message.
func resolveNearest(method string, query NearestQuery) (k int, metric byte, err error) {
	k = query.K
	if k == 0 {
		k = 10
	}
	if k < 1 || k > maxPeekCount {
		return 0, 0, refuse(ringwire.CodeInvalidArgument, "%s asks for k %d; ask for 1 to %d", method, query.K, maxPeekCount)
	}
	switch query.Metric {
	case "", "cosine":
		metric = ringwire.RingMetricCosine
	case "dot":
		metric = ringwire.RingMetricDot
	case "l2":
		metric = ringwire.RingMetricL2
	default:
		return 0, 0, refuse(ringwire.CodeInvalidArgument, "%s metric %q is not cosine, dot or l2", method, query.Metric)
	}
	if size := len(query.Vector); size < 4 || size > maxNearestVector || size%4 != 0 {
		return 0, 0, refuse(ringwire.CodeInvalidArgument, "%s vector is %d bytes; send 4 to %d bytes, a multiple of 4 (ring.Vector writes them from float32 values)", method, size, maxNearestVector)
	}
	return k, metric, nil
}
