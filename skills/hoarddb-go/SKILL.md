---
name: hoarddb-go
description: "Use when writing Go code that stores or reads data in hoardDB with the hoarddb-go driver (package ring): connecting, declaring buckets, choosing a store type, queues, retries, error codes."
---

# hoardDB from Go

Written for hoarddb-go v0.9.0. hoardDB is a database where each document carries its own queues, stacks, maps and priority queues. BSON is only its wire format: calls and habits from other document databases do not carry over, so use the ones below.

## Start

Needs Go 1.26 and a running server. The server prints its fingerprint when it starts.

```bash
go get github.com/hoarddb/hoarddb-go
export HOARDDB_ADDR=localhost:7433 HOARDDB_ROOT_PASSWORD='<password>' HOARDDB_FINGERPRINT='SHA256:<hex>'
```

This program connects, declares a bucket, writes, and works through a queue. It can be run again.

```go
package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"os"
	"time"

	"github.com/hoarddb/hoarddb-bson/bson"
	ringwire "github.com/hoarddb/hoarddb-wire"
	"github.com/hoarddb/hoarddb-go/ring"
)

func check(doing string, err error) {
	if err != nil {
		log.Fatalf("%s: %v", doing, err)
	}
}

func main() {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	client, err := ring.Dial(ctx, ring.Options{Addr: os.Getenv("HOARDDB_ADDR"), User: "admin",
		Password: os.Getenv("HOARDDB_ROOT_PASSWORD"), Fingerprint: os.Getenv("HOARDDB_FINGERPRINT")})
	check("connecting", err)
	defer client.Close()
	_, err = client.CreateDatabase(ctx, "shop", 0)
	var refusal *ring.Error
	if !errors.As(err, &refusal) || refusal.Code != ringwire.CodeConflict { // CONFLICT: it exists already
		check("creating the database", err)
	}
	_, err = client.CreateBucket(ctx, "shop", "Customer", []ring.FieldDecl{ // the same create again succeeds
		{Name: "Name", Type: "string"}, {Name: "ToShip", Type: "fifoStore"},
		{Name: "Orders", Type: "hashStore", Aggregates: []ring.AggregateDecl{{Kind: "sum", Field: "Cents"}}}})
	check("creating the bucket", err)
	ada := client.Bucket("shop", "Customer").Entity("ada")
	_, err = ada.Upsert(ctx, ring.Doc{"Name": "Ada"}) // the document owns its stores, so it comes first
	check("storing ada", err)
	_, err = ada.Store("Orders").Put(ctx, "order-1", bson.D{{Key: "Cents", Value: int64(450)}}) // a repeat replaces order-1
	check("storing the order", err)
	_, err = ada.Store("ToShip").Push(ctx, bson.D{{Key: "Order", Value: "order-1"}})
	check("queueing the order", err)
	job, err := ada.Store("ToShip").Claim(ctx, 1) // hidden from other workers for 30 seconds, not removed
	check("claiming", err)
	for _, order := range job.Elements {
		fmt.Println("shipping", order.Lookup("Order").StringValue())
	}
	if len(job.Elements) > 0 {
		_, err = ada.Store("ToShip").Ack(ctx, job.ID) // the work is done: now remove it
		check("acknowledging", err)
	}
	total, err := ada.Store("Orders").Sum(ctx, "Cents")
	check("adding up", err)
	fmt.Println("ada spent", total.Int, "cents")
}
```

## Pick a store type

<!-- BEGIN GENERATED: stores -->
Every document has its own copy of each store field its bucket declares. Pick the type by how you read it back:

| Declare | It is | Use it for | Calls |
|---|---|---|---|
| `fifoStore` | a queue, oldest first | orders, jobs, events | `Push`, `Pop`, `Peek`, `Claim`, `Ack` |
| `lifoStore` | a stack, newest first | a feed, recent items, undo | the same as `fifoStore` |
| `hashStore` | a map by key | settings, sessions, counters | `Put`, `Get`, `Take`, `Inc` |
| `btreeStore` | a map in key order | time series, sorted lists | the same as `hashStore` |
| `heapStore` | a priority queue, highest number first | tickets, scheduled work | `PushHeap`, `Pop`, `Peek` |
| `blobStore` | bytes | files | none in this driver yet |

A plain field is `string`, `int`, `double`, `bool`, `datetime`, `decimal` (money), `binary`, `uuid`, `object`, `array`, `vector(n)` or `any`.
<!-- END GENERATED: stores -->

`Count`, `List` and `Describe` work on every type but `blobStore`, which takes only `Count`. An element is a document (`bson.D` or a struct), never a bare string or number.

## Calls you will need

```go
ada := client.Bucket("shop", "Customer").Entity("ada")
tickets, orders := ada.Store("Tickets"), ada.Store("Orders")
_, err := tickets.PushHeap(ctx, "ticket-1", 9, bson.D{{Key: "Text", Value: "broken"}}) // id, number, element
first, err := tickets.Pop(ctx)                                                       // an empty store is ring.ErrNotFound
fmt.Println(first, err)
_, err = orders.Inc(ctx, "views", map[string]any{"n": 1}) // makes the key when it is missing
page, err := orders.List(ctx, 100, nil)                   // page.Keys[i] goes with page.Elements[i]
for err == nil && page.More {
	page, err = orders.List(ctx, 100, page.Cursor)
}
```

Reading a document also gives you `_id_` and, for each store that has been written to, a summary such as `hashStore (2 elements)`, not the elements. A store nothing was ever written to is left out.

## Write this, not that

| You want | Write this | Not this |
|---|---|---|
| Everyone over 30 | page through `List(ctx, nil, page)` and compare in Go | `List` with `{"$gt": 30}`: it finds nothing and gives no error |
| Set the id | `bucket.Insert(ctx, "ada", doc)` | an `_id` field in the document |
| A customer's orders | a store field on the customer: `ada.Store("Orders")` | one `Orders` bucket for everyone, filtered by customer |
| Add to a list that grows | a `fifoStore` field and `Push` | an array field in the document |
| Write a store | `Push` or `Put` after the document exists | a store field inside `ring.Doc` or `Update` |
| Count something many workers add to | `Inc` on a `hashStore` key | read, add one, write |
| Change some fields | `Update(ctx, id, ring.Update{Set: ...})` | `Upsert` with half the fields: it replaces them all |
| Create at start-up | `CreateBucket` every time; ignore `CONFLICT` from `CreateDatabase` | check first, then create |
| Read the answer | `raw.Lookup("Name").StringValue()` or `bson.Unmarshal` | cast to a map |

## Already in the driver

Do not write these yourself:

- **A connection pool.** Share one `Client` across goroutines.
- **Retries.** The driver sends again what is safe to send again, until the call's deadline. Set the deadline on `ctx`.
- **Request ids.** `client.NextRequestID()`.
- **Bulk writes.** `PushMany`, `PutMany` and `PushHeapMany` take 1 to 1,000 elements, all or none. `NewBatch` mixes writes to any documents. `GetMany` reads many ids.
- **Totals across a bucket.** `SumAll`, `SumByAll`, `CountByAll`.

## Traps

<!-- BEGIN GENERATED: traps -->
- **A store needs its document.** Insert or upsert the document first; a `Push`, `Put` or `Claim` on a missing one is `NOT_FOUND`.
- **A lost `Pop` answer loses the elements.** `Pop` removes them and its answer is the only copy. For work that must not be lost, `Claim`, do the work, then `Ack`.
- **A claim lasts 30 seconds**; `Extend` sets a new length. After that the next `Claim` can take the elements again. Until then `count`, `list`, `Peek` and `Pop` do not see them, so look for work with `Claim`, not with `count` or `Peek`.
- **Five claims without an `Ack` and the element is gone**, with nothing to list it. Keep a record of the work somewhere else, such as a `hashStore`, if losing it matters.
- **A claim does not hold the queue.** A claimed element is hidden from `count`, `list` and `Peek`, and the next `Claim` takes a later one, so a crashed worker's element is done late. To keep strict order, run one worker per queue: read the first element with `Peek`, do the work, record that it is done, then `Pop`.
- **A `heapStore` has no `Claim`.** Use the same steps: `Peek`, work, record, `Pop`, with one worker. Pushing the same id with the same number replaces the element; with another number it adds a second one.
- **A retry is safe only under the same request id.** When `ring.IsUnknownOutcome(err)` is true, the write may have been stored. Take `client.NextRequestID()` before the first try and pass `ring.WithRequestID(id)` on every try.
- **A request id is remembered for a limited time:** by default the last 8,192 writes to the same slot (one of the 8,192 parts a database is divided into), or one minute in a memory database. To add something exactly once, even after your program restarts, write it under a key you choose (`Put` in a `hashStore`, or a document id): a repeat replaces it. An id of your own is `[16]byte`.
- **A batch is not a transaction.** Each write succeeds or fails alone; check every answer.
- **A filter is exact matches on plain fields.** It never looks inside a store. For a range or an order, declare an ordered index and list by it: `ring.PageRequest{By: "ByAuthor", Range: &ring.Range{Field: "Ts", From: low}, Reverse: true}`. Without an index on the field a filter reads every document in the bucket, so read by id where you can.
- **A sum must be declared.** `sum` on one document's store reads a total the server keeps, and only if the bucket was created with that aggregate on the field. The sum across a bucket needs no declaration and reads every element each time.
- **Dropping a bucket finishes in the background.** Creating it again at once can answer `BUCKET_EXISTS` or `BUCKET_DROPPING`: wait a few seconds and try again.
- **A memory database is empty after the server restarts.** Its buckets stay, its documents do not. It keeps one copy.
<!-- END GENERATED: traps -->

## Error codes

Match the code, never the text. Show the message: it names the fix.

```go
_, err := client.Bucket("shop", "Customer").Insert(ctx, "ada", ring.Doc{"Name": "Ada"})
var refusal *ring.Error
switch {
case ring.IsUnknownOutcome(err): // ask this first: it can wrap a refusal
	fmt.Println("maybe stored; send it again under the same request id")
case errors.As(err, &refusal):
	fmt.Println("refused:", refusal.Code, refusal.Message)
}
```

A read that finds nothing is `errors.Is(err, ring.ErrNotFound)`.

<!-- BEGIN GENERATED: errors -->
| Code | Meaning | What to do |
|---|---|---|
| `NOT_FOUND` | The database, bucket, document or key is not there, or the document has expired | A miss is normal on a read: handle it. For a bucket or database, create it at start-up |
| `DOCUMENT_EXISTS` | An insert of an id that is taken; the stored document is unchanged | Use upsert to replace it, or update to change fields |
| `FIELD_TYPE` | A field the bucket does not declare, or a value of another type | Send the declared type, or add the field with an alter of the bucket |
| `INVALID_ARGUMENT` | A malformed request, or a call this store type does not take | Read the message: it names what the store takes |
| `DUPLICATE_KEY` | Another document holds this value of a unique field | Change the value; nothing was written |
| `BUCKET_EXISTS` | The bucket exists with other fields | Describe it and alter it; an identical create succeeds |
| `CONFLICT` | The database you create exists already | At start-up, treat it as success |
| `UNAVAILABLE` | The cluster cannot answer now; a write may have been stored | Send it again under the same request id |

Rare, and the message says what to do: `PERMISSION_DENIED`, `RESULT_TOO_LARGE`, `BUCKET_DROPPING`, `RESERVED_NAME`, `USER_EXISTS`, `STATE_MOVED`, `CLAIM_PENDING`, `CLAIM_EXPIRED`, `MINT_FAILED`.

These are about the cluster, not your program: `NOT_OWNER`, `STALE_EPOCH`, `OWNER_DOWN`, `NO_QUORUM`, `RF_UNSUPPORTED`, `LEASE_LAPSED`, `LOG_BELOW_HORIZON`, `CLUSTER_MISMATCH`, `NOT_A_DATA_NODE`, `SCHEMA_NOT_CURRENT`, `DECL_UNAVAILABLE`, `BUCKET_ID_COLLISION`, `SEED_NOT_HELD`, `REPLACE_TARGET_HAS_DATA`, `CORRUPT_KEY`, `SEED_HELD`, `STOPPING`, `SNAPSHOT_ENDED`, `ENCRYPTION_KEY_LOST`, `VALUE_UNREADABLE`. Show the server's message; it names the command to run.
<!-- END GENERATED: errors -->

## Not here yet

Blob reads and writes, change streams, transactions, joins, filters other than exact matches.

## More

`README.md`, `handbook/errors.md` and `go doc github.com/hoarddb/hoarddb-go/ring`. `examples/` has one program per store type.
