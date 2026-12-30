# The Go driver's API

Binds the Go driver only. Every name here comes from a hoardDB concept (the bucket, the document, its
store fields) or from a Go standard-library convention, never from another database's driver.

**Which module.** The published Go driver is `github.com/hoarddb/hoarddb-go` (package `ring`, v0.9.0),
and the wire codec it shares is `github.com/hoarddb/hoarddb-wire` (v0.10.0). The same API also exists in
the server module as `hoardDB/ringclient`, which is the surface this page names unless a sentence says
"the published driver": it speaks the ring opcodes of `wire.md` section 10 and ships with the server,
under the server's licence, not with this driver.

## 1. Shape

```
Client                one authenticated connection; safe for many goroutines
 ├─ admin             CreateDatabase, CreateBucket, DescribeBucket, ShowBuckets, ...
 └─ Bucket            a name; no I/O, no resources; every verb of every store field
```

A **bucket holds documents (entities); a document carries its own stores.** `Bucket` methods take the
document id, then the field, then the arguments: `users.Push(ctx, "ada", "Purchases", item)` pushes onto
`ada`'s own `Purchases` queue. The bucket has no store type; each field has one.

**A handle costs nothing.** `client.Bucket("app", "User")` allocates one small struct, does no I/O, and
holds no connection, goroutine, timer or metric of its own. The bucket's id, field ids and declaration
versions are fetched on the first call that needs them and cached per bucket in the client; a
`SCHEMA_NOT_CURRENT` refusal refreshes them and sends the request once more under the same request ID.

## 2. Connecting

```go
func Dial(ctx context.Context, opts Options) (*Client, error)
func (c *Client) Close() error                       // waits for the reader goroutine
func (c *Client) NextRequestID() [16]byte
func (c *Client) PasswordMinLength() int             // what the server reported at login

type Options struct {
    Addr           string            // host:port of the node's TCP listener
    Login          *Login            // the account every connection logs in as; make once with NewLogin
    Fingerprint    string            // pins the server certificate; set this or Insecure
    Fingerprints   []string          // more pins: the server may present any of these
    Insecure       bool              // local development only: skips certificate checks
    DialTimeout    time.Duration     // connect and AUTH; 0 means 10 seconds
    RequestTimeout time.Duration     // when the call's context has no deadline; 0 means 30 seconds
    OnRetry        func(RetryNotice) // called when a call the driver repeats waits out a refusal
}

login := ringclient.NewLogin(user, password)
client, err := ringclient.Dial(ctx, ringclient.Options{
    Addr: "127.0.0.1:7433", Login: login, Fingerprint: pin,
})
```

`Dial` refuses a connection that sets none of `Fingerprint`, `Fingerprints` or `Insecure`, and the
error says how to get the fingerprint (the server prints it when it starts; `hoarddb fingerprint
<server.crt>` prints it offline). There is no option that turns TLS off. The in-tree `ringclient`
keeps **one connection** and pipelines requests on it: each carries a 16-byte request ID and its reply
is matched by that ID, so replies may arrive in any order. It logs in with one `Login` made once per
process with `NewLogin`, which derives once and wipes the password (`auth.md` section 3).

The in-tree `ringclient` takes no connection URI and opens no pool, and it does not route: it talks to
the node it dialled, which forwards a keyed request to the bucket's owner. The published driver opens a
pool per cluster member (`Options.PoolSize`, 8 by default) and routes keyed requests to the owner from
the topology (`wire.md` section 10.7).

## 3. Databases and buckets

```go
func (c *Client) CreateDatabase(ctx context.Context, name string, rf int32) (DatabaseInfo, error)   // rf 0 means the default of 1
func (c *Client) CreateDatabaseWithStorage(ctx context.Context, name string, rf int32, storage string) (DatabaseInfo, error) // disk or memory
func (c *Client) CreateDatabaseWithDurability(ctx context.Context, name string, rf int32, durability string) (DatabaseInfo, error) // durable or buffered
func (c *Client) ShowDatabases(ctx context.Context, page PageRequest) (DatabasePage, error)
func (c *Client) DescribeDatabase(ctx context.Context, database string, page PageRequest) (DatabaseDescription, error)
func (c *Client) DropDatabase(ctx context.Context, name, confirm string) (DropDatabaseResult, error)

func (c *Client) CreateBucket(ctx context.Context, database, name string, fields []FieldDecl) (BucketInfo, error)
func (c *Client) CreateBucketExpiring(ctx context.Context, database, name, expireField string, fields []FieldDecl) (BucketInfo, error)
func (c *Client) CreateBucketDeclared(ctx context.Context, database, name string, declaration BucketDeclaration) (BucketInfo, error)
func (c *Client) AlterBucket(ctx context.Context, database, name string, change AlterChange) (BucketInfo, error)
func (c *Client) DropBucket(ctx context.Context, database, name, confirm string) error
func (c *Client) DescribeBucket(ctx context.Context, database, name string) (BucketInfo, error)
func (c *Client) ShowBuckets(ctx context.Context, database string, page PageRequest) (BucketPage, error)
func (c *Client) DescribeNode(ctx context.Context) (NodeDescription, error)
func (c *Client) Bucket(database, name string) *Bucket
func (b *Bucket) Info(ctx context.Context) (BucketInfo, error)

type FieldDecl struct {
    Name, Type string      // Type: a scalar word (string, int, datetime, ...) or a store word (fifoStore, ...)
    Index      string      // "indexed" or "unique" for a scalar field with an equality index
    ExpirePath string      // a fifoStore or lifoStore field that expires its elements, by this datetime path
    Of         string      // "<Bucket>" or "<Database>.<Bucket>" when the field holds that bucket's ids
    Aggregates []AggregateDecl
}
```

```go
_, err = client.CreateDatabase(ctx, "app", 0)
_, err = client.CreateBucket(ctx, "app", "User", []ringclient.FieldDecl{
    {Name: "Name", Type: "string"},
    {Name: "Purchases", Type: "fifoStore"},
    {Name: "Friends", Type: "hashStore"},
})
```

- A type word is exact (`operations.md` section 2); a synonym is refused.
- `CreateDatabase` of an existing name is `CONFLICT`; `CreateBucket` of an identical declaration answers
  the existing bucket.
- `storage` takes `disk` or `memory`; a memory database keeps one copy (replication factor 1), lives
  only in the node's memory (a restart empties it, though its buckets stay), shares
  `storage.memory_cap_mb`, and its storage cannot be altered. `durability` takes `durable` (the
  default, empty) or `buffered`; a buffered database keeps one copy and answers a write before its log
  entry is fsynced, and the published driver ends it with `SyncDatabase` or `AlterDatabaseDurable`.
- `DropBucket(ctx, database, name, confirm)` and `DropBucketExpecting(ctx, database, name, confirm, expect)` take the bucket's name again as `confirm`; the client never fills it in, and the server refuses a drop whose `confirm` is not the name (`INVALID_ARGUMENT`, nothing dropped).
  `AlterDatabase(ctx, database, rf)` raises or lowers a database's replication factor and returns the factor in force before
  it and how many of the slot copies the new factor asks for are seeded (`CopiesReady` of `CopiesTotal`);
  the server owns every rule, and a lowering answers with `WasRF` above `RF`. `DescribeDatabase` carries the same pair.
- `DropDatabase(ctx, name, confirm)` removes a database with every bucket, document and store in it. `confirm` is the
  name again, under the rule `DropBucket` has. There is no undo; the name is free as soon as the call returns, and the
  documents are deleted in the background. `GrantsKept` and `LoginsKept` count the grants that still name the database
  and the users that hold them: a database created later under the name takes them on. `DropDatabase` is sent once.
  After an unknown outcome (`ring.IsUnknownOutcome`), read `ShowDatabases` before you call it again, because a repeat
  could drop a new database of that name.
- `ShowBuckets` and `ShowDatabases` return one page; loop while `More` is true, passing `Cursor` back.
  There is no bucket count per database.
- `BucketInfo` is the declaration in force: `ID`, `State`, `DeclVersion`, `SchemaVersionSeen`, and
  `Fields` (id, name and type, `_id_` first, and `Index` with its build state).
- `CreateBucketDeclared` also takes ordered indexes. `AlterChange.AddIndex` indexes a field that holds data: the
  build runs in the background, and `FieldInfo.IndexState` is empty once lists use it. `DropIndexes` removes an index.

## 4. Documents

```go
type Doc map[string]any            // scalar fields by declared name; store fields are written with the store methods

func (b *Bucket) Insert(ctx context.Context, id string, doc Doc, options ...CallOption) (WriteResult, error)
func (b *Bucket) Upsert(ctx context.Context, id string, doc Doc, options ...CallOption) (WriteResult, error)
func (b *Bucket) Update(ctx context.Context, id string, change Update, options ...CallOption) (WriteResult, error)
func (b *Bucket) Delete(ctx context.Context, id string, options ...CallOption) (WriteResult, error)
func (b *Bucket) Get(ctx context.Context, id string) (bson.Raw, error)                          // ErrNotFound on a miss
func (b *Bucket) GetFields(ctx context.Context, id string, fields []string) (bson.Raw, error)
func (b *Bucket) List(ctx context.Context, filter any, page PageRequest) (EntryPage, error)      // reads every document: O(documents)
func (b *Bucket) Count(ctx context.Context, filter any) (int64, error)                           // the whole bucket through any member; refuses naming a silent owner
```

`Insert` refuses an `_id_` the bucket holds (`DOCUMENT_EXISTS`). `Upsert` replaces the scalar fields and
keeps the stores. `Update` takes an `Update{Set, Unset, Inc, Mul, Min, Max, Push, AddToSet, Rename}`;
the modifiers of `Push` and `AddToSet` (such as `$each`) are refused by name. A document is raw BSON (`bson.Raw`), decoded only on request.

```go
type WriteResult struct {
    Outcome    string  // applied, applied_degraded, unknown (not_applied with NotApplied set)
    Copies     int     // copies that confirmed
    Position   string  // epoch:seq of the applied record
    Deduped    bool    // answered from the dedupe window
    NotApplied bool    // a guard did not hold; nothing was written
    Reason, GuardField string
    Document   bson.Raw
}
func (w WriteResult) Applied() bool
```

**Call options** (`CallOption`): `If(guard)` makes an update or delete apply only when the stored
document still holds every equality (`Guard` is a `bson.D`); `Return(ReturnAfter | ReturnBefore)` asks
for the document back; `WithRequestID(id)` sends under a given request ID, which is how a retry of a
write whose outcome is unknown is made safe (section 7); `WithWriteDeadline(ms)` bounds the owner's wait
for copies. Insert and upsert refuse `If` and `Return`.

## 5. Stores

Every store verb takes the document id and the field name.

```go
// fifoStore, lifoStore
func (b *Bucket) Push(ctx context.Context, id, field string, element any, options ...CallOption) (WriteResult, error)
func (b *Bucket) Pop(ctx context.Context, id, field string, options ...CallOption) (bson.Raw, error)               // ErrNotFound when empty
func (b *Bucket) PopN(ctx context.Context, id, field string, n int, options ...CallOption) ([]bson.Raw, error)
func (b *Bucket) Peek(ctx context.Context, id, field string, count int) ([]bson.Raw, error)                        // 1 to 100; nothing removed
func (b *Bucket) Claim(ctx context.Context, id, field string, count int, options ...CallOption) (Lease, error)
func (b *Bucket) Ack(ctx context.Context, id, field string, lease [16]byte, options ...CallOption) (LeaseChange, error)
func (b *Bucket) Release(ctx context.Context, id, field string, lease [16]byte, options ...CallOption) (LeaseChange, error)
func (b *Bucket) Extend(ctx context.Context, id, field string, lease [16]byte, leaseMs int64, options ...CallOption) (LeaseChange, error)
func (b *Bucket) LeaseGet(ctx context.Context, id, field string, lease [16]byte) (LeaseRead, error)

// hashStore, btreeStore
func (b *Bucket) Put(ctx context.Context, id, field, key string, element any, options ...CallOption) (WriteResult, error)
func (b *Bucket) Take(ctx context.Context, id, field, key string, options ...CallOption) (bson.Raw, error)
func (b *Bucket) StoreGet(ctx context.Context, id, field, key string) (bson.Raw, error)
func (b *Bucket) Inc(ctx context.Context, id, field, key string, increments map[string]any, options ...CallOption) (WriteResult, error)
func (b *Bucket) IncAfter(ctx context.Context, id, field, key string, increments map[string]any, options ...CallOption) (bson.Raw, WriteResult, error)

// heapStore
func (b *Bucket) PushHeap(ctx context.Context, id, field, entryID string, priority int64, element any, options ...CallOption) (WriteResult, error)

// every store
func (b *Bucket) StoreList(ctx context.Context, id, field string, limit int, after []byte) (ElementPage, error)   // limit 0 means 100; 1 to 1000
func (b *Bucket) StoreCount(ctx context.Context, id, field string) (int64, error)
func (b *Bucket) PeekKeyed(ctx context.Context, id, field string, count int) (ElementPage, error)
```

The published driver adds `PushMany` (1 to 1,000 elements to a `fifoStore` or `lifoStore`),
`PushHeapMany` (to a `heapStore`) and `PutMany` (to a `hashStore` or `btreeStore`): each call is all or
none, a list longer than 1,000 is sent as several calls, and a key or `(priority, entry id)` pair named
twice is refused.

A single-value read that finds nothing (`Get`, `Pop`, `Take`, `StoreGet`) is `ErrNotFound`; a list-shaped
read (`Peek`, `StoreList`, `List`) answers an empty result. `Claim` of an empty store answers an
all-zero lease ID and no elements. `Claim` asks for 1 to 65535 messages and the server leases at most 100,
for 30 seconds; `Extend` names a new length, 1000 to 3600000 milliseconds from now. For a release or an extend, `LeaseChange.Live` is false for an expired or
unknown lease: an answer, not an error. An ack leaves it false. `Sum`, `SumBy`, `CountBy`, `Aggregate`, `DescribeStore` and `Nearest` read
maintained sums and nearest elements of a store field. `Bucket.NearestAll` searches a `vector` field across the documents of
the bucket and returns whole documents with their scores.

A `blobStore` answers `StoreCount` only.

## 6. Many documents

```go
func (c *Client) NewBatch() *Batch
func (b *Bucket) In(batch *Batch) *Bucket                       // write methods of the returned handle queue on the batch
func (batch *Batch) Send(ctx context.Context, options ...CallOption) (BatchResult, error)

func (c *Client) GetMany(ctx context.Context, keys []Key, options ...CallOption) ([]GetAnswer, error)
func (b *Bucket) GetMany(ctx context.Context, ids []string, fields []string, options ...CallOption) ([]GetAnswer, error)
```

One `RING_BATCH` frame carries at most **255** writes, to any buckets. The in-tree `ringclient` queues
up to 255 operations in one `Batch` and refuses a 256th before sending; the published driver cuts a
larger batch into frames of 255 and sends them together. A batch is **not a transaction**: each
operation is applied or refused on its own, a refused one does not stop the others, and operations on one
document apply in the order queued. `Send` returns one answer per operation in queue order. To retry
after a lost answer, call `Send` again on the same `Batch`: it resends under the same request ID (or
each frame's own ID), the applied operations answer `Deduped`, and the rest run. A subset retry is not offered. `WithRequestID` and
`WithWriteDeadline` go to `Send`, not to the queued methods. `GetMany` returns one `GetAnswer` per key in
order (`Found` false for a miss, `Err` for a key the server refused); more than 255 keys are sent as
concurrent frames and rejoined in order, and the keys are not one snapshot.

## 7. Errors and retries

```go
var ErrNotFound error
type Error struct { Code cluster.Code; Message string; Detail *cluster.Detail }
func IsExpired(err error) bool                  // NOT_FOUND of an expired document (detail.expired)
func ExpiresIn(d time.Duration) time.Time       // the client's clock plus d, for an expire field
```

`*Error` carries the ring code, the server's message (which names the fix; pass it through) and the
structured `Detail` for the codes that define one (`NOT_OWNER`, `STALE_EPOCH`, `OWNER_DOWN`,
`NO_QUORUM`, `LEASE_LAPSED`, `RF_UNSUPPORTED`, and `NOT_FOUND` of an expired document). `errors.Is(err,
ErrNotFound)` is true for `NOT_FOUND`, an expired one included. The codes and what to retry are
`errors.md`.

From the release after `hoarddb-go` v0.7.0, a request the driver refuses before it sends anything is an `*Error` too,
with the code the server gives for the same mistake: `FIELD_TYPE` for a field the bucket does not declare or declares
as another type, `INVALID_ARGUMENT` for an argument no server takes. `errors.Unwrap` gives the cause when there is one.
A dial that failed and a connection that ended are not refusals: match those with `ring.IsUnknownOutcome` and the
errors `ring` exports.

An `UNAVAILABLE` that answers a write carries `write_outcome` on the wire (`wire.md` section 10.5,
`errors.md` section 4). In the published driver, `ring.WriteOutcomeOf(err)` returns that word and whether the
outcome is stated, the `Outcome` field of `*ring.Error` holds it, and the driver resends a write answered
`not_applied` or refused `STOPPING` by itself, under the same request ID, until the deadline
(`Options.NoResend` stops it). `ring.IsUnknownOutcome(err)` reports whether a failed write may have been applied: true means resend
only under the same request ID or read the state back first, false means it was refused or never left
the process. The in-tree `ringclient`'s `*Error` keeps the code, message and detail only: treat an `UNAVAILABLE` of a write or any lost answer as an
unknown outcome and resend under the same request ID (`WithRequestID`); the error message says so.

**To retry a write whose outcome you do not know** (a timeout, a dropped connection, `UNAVAILABLE`), take
a request ID once and send every attempt under it:

```go
id := client.NextRequestID()
res, err := users.Push(ctx, "ada", "Purchases", item, ringclient.WithRequestID(id))
// on a timeout: the same call again with the same id. res.Deduped is true when the first attempt landed.
```

A write sent again under a new request ID is a new write. The server remembers an ID only inside its
dedupe window (`operations.md` section 7).

## 8. Users and cluster commands

`CreateUser`, `AlterUser`, `DropUser`, `GrantRole`, `RevokeRole`, `ShowUsers` and `DescribeUser` are the
user commands (`auth.md` sections 6 and 7). In the in-tree `ringclient`, `JoinToken`, `Promote`,
`ReplaceNodeByToken`, `SeedingStatus`, `SeedingRetry` and `SeedingForget` are the cluster commands, with
`AlterDatabase` and `DescribeNode` above. The published driver has `JoinToken` too, and its `ReplaceNode` is
`ReplaceNodeByToken`: both answer the line that starts a node, which holds a secret, so do not log it. It adds
`Leave`, `RemoveNode`, `UpgradeStatus`, `Finalize`
(`status upgrade` and `finalize to <n>`), `SyncDatabase`, `AlterDatabaseDurable` and
`CreateDatabaseBuffered`; `RemoveNode` takes a down or dead member out of the cluster. `AlterCluster` sets
`stale_reads`. `OpenDumpSnapshot`, `KeepDumpSnapshot` and `CloseDumpSnapshot` hold a dump snapshot, and
`Bucket.Through(snapshot.ID)` reads a bucket through it.
