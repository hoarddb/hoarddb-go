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
	"slices"
	"strings"

	"github.com/hoarddb/hoarddb-bson/bson"
	ringwire "github.com/hoarddb/hoarddb-wire"
)

// Get reads document id and returns it as stored: its scalar fields, not its stores. A
// missing document is an error wrapping [ErrNotFound].
func (b *Bucket) Get(ctx context.Context, id string) (bson.Raw, error) {
	return b.readDocument(ctx, id, ringwire.RingClassGet, nil)
}

// readDocument sends a get (class RingClassGet, no fields) or a get_fields.
func (b *Bucket) readDocument(ctx context.Context, id string, class byte, fields []string) (bson.Raw, error) {
	encoded, _, err := encodedID(id)
	if err != nil {
		return nil, err
	}
	reply, err := b.keyed(ctx, nil, func(info BucketInfo) (ringwire.RingKeyedRequest, error) {
		read := readHeader(info, class, encoded)
		read.Fields, read.Options.Snapshot = fields, b.snapshot
		return ringwire.RingKeyedRequest{Read: &read}, nil
	})
	if err != nil {
		return nil, err
	}
	element, found, err := foundOne(reply)
	if err != nil {
		return nil, fmt.Errorf("ring: reading document %q of bucket %s: %w", id, b.where(), err)
	}
	if !found {
		return nil, fmt.Errorf("ring: no document %q in bucket %s. Insert it first, or list the ids with List: %w", id, b.where(), ErrNotFound)
	}
	return element, nil
}

// GetFields is Get returning only _id_ and the named scalar fields, in field-id order. A
// name the bucket does not declare, or that is a store field, is a FIELD_TYPE error that
// names the fix. A scalar the document never set is absent from the answer.
func (b *Bucket) GetFields(ctx context.Context, id string, fields []string) (bson.Raw, error) {
	return b.readDocument(ctx, id, ringwire.RingClassGetFields, fields)
}

// GetExpanded reads document id with the documents its fields point at, in one call. fields
// names the scalars to return (nil: every declared scalar); expand names the far documents to
// read, as in ExpandRequest; local lets a ready copy on the node answer. It returns the
// document and the expansion document (one member per expanded field, each {expanded: true,
// doc} or {expanded: false, reason}). A where that the document does not meet is ErrNotFound.
func (b *Bucket) GetExpanded(ctx context.Context, id string, fields []string, expand []ExpandRequest, local bool) (document, expanded bson.Raw, err error) {
	encoded, _, err := encodedID(id)
	if err != nil {
		return nil, nil, err
	}
	options, err := readOptions(expand, local)
	if err != nil {
		return nil, nil, err
	}
	reply, err := b.keyed(ctx, nil, func(bucketInfo BucketInfo) (ringwire.RingKeyedRequest, error) {
		read := readHeader(bucketInfo, ringwire.RingClassGetFields, encoded)
		read.Fields = fields
		if read.Fields == nil {
			for _, declared := range bucketInfo.Fields {
				if declared.Name != "_id_" && !strings.HasSuffix(declared.Type, "Store") {
					read.Fields = append(read.Fields, declared.Name)
				}
			}
		}
		read.Options = options
		return ringwire.RingKeyedRequest{Read: &read}, nil
	})
	if err != nil {
		return nil, nil, err
	}
	element, found, err := foundOne(reply)
	if err != nil {
		return nil, nil, fmt.Errorf("ring: reading document %q of bucket %s: %w", id, b.where(), err)
	}
	if !found {
		return nil, nil, fmt.Errorf("ring: no document %q in bucket %s, or its expansion did not match the where. Insert it first, or list the ids with List: %w", id, b.where(), ErrNotFound)
	}
	if len(reply.Expanded) == 1 {
		expanded = bson.Raw(reply.Expanded[0])
	}
	return element, expanded, nil
}

// storeVerb sends one push, pop, put, inc or take on a store field of document id.
func (b *Bucket) storeVerb(ctx context.Context, id, field string, call verbCall, argument func() ([]byte, error), options []CallOption) (ringwire.RingReply, error) {
	encoded, _, err := encodedID(id)
	if err != nil {
		return ringwire.RingReply{}, err
	}
	arg, err := argument()
	if err != nil {
		return ringwire.RingReply{}, fmt.Errorf("ring: building the argument for %s of %q: %w", field, id, err)
	}
	return b.keyed(ctx, options, func(info BucketInfo) (ringwire.RingKeyedRequest, error) {
		declared, err := b.storeField(info, field)
		if err != nil {
			return ringwire.RingKeyedRequest{}, err
		}
		if err := call.checkType(b, field, declared); err != nil {
			return ringwire.RingKeyedRequest{}, err
		}
		op := headerOp(info, ringwire.OpStoreVerb, encoded)
		op.Fields = []ringwire.FieldOp{{FieldID: declared.ID, Verb: call.verb, Value: arg}}
		return ringwire.RingKeyedRequest{Op: op}, nil
	})
}

func noArgument() ([]byte, error) { return nil, nil }

// verbCall is a store verb and, when the client knows them, the declared store types it works
// on. The server stays the authority and refuses a mismatch with its own text; this only
// saves the round trip and names the field.
type verbCall struct {
	verb  byte
	types []string
	// fix is the call that does fit, for the refusal text.
	fix string
}

// anyStore is a verb the client does not check against the declared type.
func anyStore(verb byte) verbCall { return verbCall{verb: verb} }

// checkType refuses a field whose declared store type the call does not work on.
func (c verbCall) checkType(b *Bucket, field string, declared FieldInfo) error {
	if len(c.types) == 0 || slices.Contains(c.types, declared.Type) {
		return nil
	}
	return refuseDeclared(ringwire.CodeInvalidArgument, "%s is a %s, not a %s (bucket %s). %s", field, declared.Type, strings.Join(c.types, " or "), b.where(), c.fix)
}

var (
	pushQueue = verbCall{verb: ringwire.VerbPush, types: []string{"fifoStore", "lifoStore"},
		fix: "Push appends to a fifoStore or lifoStore field; use PushHeap for a heapStore field"}
	pushHeap = verbCall{verb: ringwire.VerbPush, types: []string{"heapStore"},
		fix: "PushHeap adds to a heapStore field; use Push for a fifoStore or lifoStore field"}
)

var (
	pushManyQueue = verbCall{verb: ringwire.VerbPushMany, types: []string{"fifoStore", "lifoStore"},
		fix: "PushMany appends to a fifoStore or lifoStore field; use PushHeapMany for a heapStore field and PutMany for a hashStore or btreeStore field"}
	pushManyHeap = verbCall{verb: ringwire.VerbPushMany, types: []string{"heapStore"},
		fix: "PushHeapMany adds to a heapStore field; use PushMany for a fifoStore or lifoStore field and PutMany for a hashStore or btreeStore field"}
	putMany = verbCall{verb: ringwire.VerbPutMany, types: []string{"hashStore", "btreeStore"},
		fix: "PutMany stores into a hashStore or btreeStore field; use PushMany for a fifoStore or lifoStore field and PushHeapMany for a heapStore field"}
)

// HeapEntry is one entry of [Bucket.PushHeapMany]: the element, a BSON document, under entry id and priority.
//
// The fields are in the order of [Bucket.PushHeap]'s arguments: the entry id, the priority, the element.
type HeapEntry struct {
	EntryID  string
	Priority int64
	Element  any
}

// KeyedEntry is one element of [Bucket.PutMany]: the element, a BSON document, under key.
type KeyedEntry struct {
	Key     string
	Element any
}

// PushMany appends elements, each a BSON document (a bson.D, a struct, a bson.Raw ...), in list order to the
// fifoStore or lifoStore field of document id, all of them or none. A call takes 1 to 1000 elements in an
// argument of at most 1 MiB; more, or none, is refused by the client before anything is sent, and a longer list
// is sent as several calls. The owner checks every element before it writes the first: a refused call names the
// first failing element by its index (counted from 0) and has written nothing. The answer is the one a [Bucket.Push]
// gives, with no count. A lifoStore pops the last element of the list first. PushMany is one write like Push: a
// retry under the same request id (see [WithRequestID]) is answered from the server's record while it holds it,
// and after that it appends the elements again, so send a push many once and read the store before resending an
// old one. A heapStore field is refused by the client, naming [Bucket.PushHeapMany], and the same call works on
// a [Batch] made by [Bucket.In].
func (b *Bucket) PushMany(ctx context.Context, id, field string, elements []any, options ...CallOption) (WriteResult, error) {
	reply, err := b.storeVerb(ctx, id, field, pushManyQueue, func() ([]byte, error) {
		raw := make([][]byte, len(elements))
		for i, element := range elements {
			var err error
			if raw[i], err = elementBytes(element); err != nil {
				return nil, fmt.Errorf("element %d: %w", i, err)
			}
		}
		return ringwire.ElementsArg(raw)
	}, options)
	if err != nil {
		return WriteResult{}, err
	}
	return writeResult(reply), nil
}

// PushHeapMany adds entries to the heapStore field of document id, all of them or none. Each entry is what
// [Bucket.PushHeap] takes: an entry id of 1 to 1024 bytes, a priority (any int64 except math.MinInt64) and
// the element. The limits and the all-or-none rule are those of [Bucket.PushMany]. A priority and entry id named
// twice in one list is refused by the owner, naming both indexes; the same entry id at two priorities is two
// elements. A retry under the same request id (see [WithRequestID]) is answered from the server's record while it
// holds it. After that a resend does not append: an entry is named by its priority and entry id, so the same pairs
// overwrite themselves and the count does not grow. The hazard is the other way round: a resend brings back
// entries that were popped or taken in between, so read the store before resending an old call.
func (b *Bucket) PushHeapMany(ctx context.Context, id, field string, entries []HeapEntry, options ...CallOption) (WriteResult, error) {
	reply, err := b.storeVerb(ctx, id, field, pushManyHeap, func() ([]byte, error) {
		raw := make([]ringwire.HeapElement, len(entries))
		for i, entry := range entries {
			element, err := elementBytes(entry.Element)
			if err != nil {
				return nil, fmt.Errorf("entry %d: %w", i, err)
			}
			raw[i] = ringwire.HeapElement{Priority: entry.Priority, EntryID: entry.EntryID, Element: element}
		}
		return ringwire.HeapElementsArg(raw)
	}, options)
	if err != nil {
		return WriteResult{}, err
	}
	return writeResult(reply), nil
}

// PutMany stores each element under its key in the hashStore or btreeStore field of document id, replacing an
// element that has the key, all of them or none. The limits and the all-or-none rule are those of
// [Bucket.PushMany]. A key named twice in one list is refused by the owner, naming both indexes, rather than
// resolved by last-wins: give each key once. A retry under the same request id is answered from the
// server's record while it holds it. A resend under a fresh request id writes the same keys again, as a resend of
// [Bucket.Put] does: the same keys get the same values, which is harmless only if no other writer changed those
// keys in between.
func (b *Bucket) PutMany(ctx context.Context, id, field string, elements []KeyedEntry, options ...CallOption) (WriteResult, error) {
	reply, err := b.storeVerb(ctx, id, field, putMany, func() ([]byte, error) {
		raw := make([]ringwire.KeyedElement, len(elements))
		for i, entry := range elements {
			element, err := elementBytes(entry.Element)
			if err != nil {
				return nil, fmt.Errorf("element %d: %w", i, err)
			}
			raw[i] = ringwire.KeyedElement{Key: entry.Key, Element: element}
		}
		return ringwire.KeyedElementsArg(raw)
	}, options)
	if err != nil {
		return WriteResult{}, err
	}
	return writeResult(reply), nil
}

// Push appends element, a BSON document (a bson.D, a struct, a bson.Raw ...), to the
// fifoStore or lifoStore field of document id. A heapStore field is refused by the client,
// which names [Bucket.PushHeap], before anything is sent.
func (b *Bucket) Push(ctx context.Context, id, field string, element any, options ...CallOption) (WriteResult, error) {
	reply, err := b.storeVerb(ctx, id, field, pushQueue, func() ([]byte, error) {
		raw, err := elementBytes(element)
		if err != nil {
			return nil, err
		}
		return ringwire.ElementArg(raw)
	}, options)
	if err != nil {
		return WriteResult{}, err
	}
	return writeResult(reply), nil
}

// PushHeap adds element, a BSON document, to the heapStore field of document id under entryID
// (1 to 1024 bytes) with priority, any int64 except math.MinInt64, and the argument
// at most 1 MiB. An element is identified by its priority and entry id together: the same
// pair overwrites, and the same entry id at a different priority adds a second element. A
// get or take by entry id finds the higher priority first. The heap hands out the highest
// priority first. A field that is not a heapStore is refused by the client, naming the
// field's declared type, before anything is sent (the owner refuses it too, with its own
// text), and the same call works on a [Batch] made by [Bucket.In].
func (b *Bucket) PushHeap(ctx context.Context, id, field, entryID string, priority int64, element any, options ...CallOption) (WriteResult, error) {
	reply, err := b.storeVerb(ctx, id, field, pushHeap, func() ([]byte, error) {
		raw, err := elementBytes(element)
		if err != nil {
			return nil, err
		}
		return ringwire.HeapPushArg(priority, entryID, raw)
	}, options)
	if err != nil {
		return WriteResult{}, err
	}
	return writeResult(reply), nil
}

// Put stores element under key in the hashStore or btreeStore field of document id,
// replacing an element that has the key.
func (b *Bucket) Put(ctx context.Context, id, field, key string, element any, options ...CallOption) (WriteResult, error) {
	reply, err := b.storeVerb(ctx, id, field, anyStore(ringwire.VerbPut), func() ([]byte, error) {
		raw, err := elementBytes(element)
		if err != nil {
			return nil, err
		}
		return ringwire.PutArg(key, raw)
	}, options)
	if err != nil {
		return WriteResult{}, err
	}
	return writeResult(reply), nil
}

// Inc adds to the numbers of the element stored under key in the hashStore or btreeStore field of
// document id, creating the element when the key is absent. increments maps dotted key paths of at
// most three levels ("d.14.t") to the amount to add, which is an int, int32, int64 or float64: a
// counter may go negative, and a decimal is refused, so keep money in integer minor units. It is one
// write at the owner, so two callers never lose an add. A retry with the same request id is answered from
// the recorded result only while the server remembers it, the last 8192 writes of the pair by default; after
// that it adds again, so read the element before resending an old request. Use [Bucket.IncAfter] to read the
// element back.
func (b *Bucket) Inc(ctx context.Context, id, field, key string, increments map[string]any, options ...CallOption) (WriteResult, error) {
	reply, err := b.incVerb(ctx, id, field, key, increments, false, options)
	if err != nil {
		return WriteResult{}, err
	}
	return writeResult(reply), nil
}

// IncAfter is [Bucket.Inc] returning the element as it stands after the add. On a [Batch] the
// element comes back in the [BatchAnswer] and the returned element is nil.
func (b *Bucket) IncAfter(ctx context.Context, id, field, key string, increments map[string]any, options ...CallOption) (bson.Raw, WriteResult, error) {
	reply, err := b.incVerb(ctx, id, field, key, increments, true, options)
	if err != nil {
		return nil, WriteResult{}, err
	}
	written := writeResult(reply)
	if b.batch != nil || len(reply.Elements) != 1 {
		return nil, written, nil
	}
	return bson.Raw(reply.Elements[0]), written, nil
}

func (b *Bucket) incVerb(ctx context.Context, id, field, key string, increments map[string]any, returnAfter bool, options []CallOption) (ringwire.RingReply, error) {
	return b.storeVerb(ctx, id, field, anyStore(ringwire.VerbInc), func() ([]byte, error) {
		raw, err := incrementsBytes(increments)
		if err != nil {
			return nil, err
		}
		return ringwire.IncArg(key, raw, returnAfter)
	}, options)
}

// incrementsBytes is the increments document of an inc: the dotted paths in sorted order, so one
// call has one byte form, each with a number the owner can add.
func incrementsBytes(increments map[string]any) ([]byte, error) {
	paths := make([]string, 0, len(increments))
	for path := range increments {
		paths = append(paths, path)
	}
	slices.Sort(paths)
	doc := make(bson.D, 0, len(paths))
	for _, path := range paths {
		switch amount := increments[path].(type) {
		case int:
			doc = append(doc, bson.E{Key: path, Value: int64(amount)})
		case int32, int64, float64:
			doc = append(doc, bson.E{Key: path, Value: amount})
		default:
			return nil, refuse(ringwire.CodeInvalidArgument, "inc takes numbers; a decimal is refused, store money in integer minor units. The amount for %q is a %T: send an int, int32, int64 or float64", path, increments[path])
		}
	}
	raw, err := bson.Marshal(doc)
	if err != nil {
		return nil, refuse(ringwire.CodeInvalidArgument, "encoding the increments: %w", err)
	}
	return raw, nil
}

// removed is the element a pop or take removed, or ErrNotFound when there was none.
func (b *Bucket) removed(reply ringwire.RingReply, id, field, what string) (bson.Raw, error) {
	if b.batch != nil {
		return nil, nil // queued on a Batch: the element comes back in its BatchAnswer
	}
	element, found, err := foundOne(reply)
	if err != nil {
		// The server answered, so the pop or take may have removed an element this client cannot hand back.
		return nil, fmt.Errorf("ring: %s of field %q of %q in bucket %s: %w", what, field, id, b.where(), err)
	}
	if !found {
		return nil, fmt.Errorf("ring: %s of field %q of %q in bucket %s found nothing: %w", what, field, id, b.where(), ErrNotFound)
	}
	return element, nil
}

// foundOne is the one element of a reply to a request for one thing, and whether the reply says
// it was found. A reply that says found and carries no element, or more than one, is not "not
// found": the server said the opposite, so it is a reply this client cannot read
// (unreadableReply), never ErrNotFound.
func foundOne(reply ringwire.RingReply) (element bson.Raw, found bool, err error) {
	if reply.Found == nil || !*reply.Found {
		return nil, false, nil
	}
	if len(reply.Elements) != 1 {
		return nil, true, &unreadableReply{cause: fmt.Errorf("the server said found and sent %d elements where exactly one belongs. Check that the server is a hoarddb server of this version", len(reply.Elements))}
	}
	return bson.Raw(reply.Elements[0]), true, nil
}

// Pop removes and returns the next element of a fifoStore (the oldest) or lifoStore (the
// newest) field. An empty store is an error wrapping [ErrNotFound]; use Peek or StoreCount
// to look without removing.
func (b *Bucket) Pop(ctx context.Context, id, field string, options ...CallOption) (bson.Raw, error) {
	reply, err := b.storeVerb(ctx, id, field, anyStore(ringwire.VerbPop), noArgument, options)
	if err != nil {
		return nil, err
	}
	return b.removed(reply, id, field, "pop")
}

// PopN removes and returns up to n elements (1 to 100) of a fifoStore, lifoStore or heapStore
// field in one write, in the order n pops would take them. An empty store gives an empty
// slice and no error. The elements must fit the server's dedupe entry (about 1 KiB together);
// a larger pop is refused with the count that fits, and claim and ack carry no such limit.
func (b *Bucket) PopN(ctx context.Context, id, field string, n int, options ...CallOption) ([]bson.Raw, error) {
	if n < 1 || n > maxPeekCount {
		return nil, refuse(ringwire.CodeInvalidArgument, "PopN asks for %d elements; ask for 1 to %d", n, maxPeekCount)
	}
	reply, err := b.storeVerb(ctx, id, field, anyStore(ringwire.VerbPop), func() ([]byte, error) { return ringwire.PopArg(n) }, options)
	if err != nil {
		return nil, err
	}
	return rawList(reply.Elements), nil
}

// Take removes and returns the element stored under key in a hashStore or btreeStore field.
// An absent key is an error wrapping [ErrNotFound].
func (b *Bucket) Take(ctx context.Context, id, field, key string, options ...CallOption) (bson.Raw, error) {
	reply, err := b.storeVerb(ctx, id, field, anyStore(ringwire.VerbTake), func() ([]byte, error) { return ringwire.TakeKeyArg(key) }, options)
	if err != nil {
		return nil, err
	}
	return b.removed(reply, id, field, "take")
}
