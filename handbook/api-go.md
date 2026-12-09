# The Go driver's API

Binds the Go driver only. Every name here comes from a hoardDB concept (the bucket, the document, its
store fields) or from a Go standard-library convention, never from another database's driver.

**Where it is today.** The Go ring client is the package `ring` of the module
`github.com/hoarddb/hoarddb-go`, version v0.1.0, pre-release: the API can still change. It speaks the ring
opcodes of `wire.md` section 11 through the codec module `github.com/hoarddb/hoarddb-wire`, imports
nothing from the server, and is Apache-2.0.

    go get github.com/hoarddb/hoarddb-go@v0.1.0

    import "github.com/hoarddb/hoarddb-go/ring"

The root package of the same module (`hoarddb.Connect`) is a different client: it sends the earlier
engine's opcodes (`wire.md` section 4) and is described in the module's README, not here.

## 1. Shape

```
Client                one authenticated connection; safe for many goroutines
 ├─ admin             CreateDatabase, CreateBucket, DescribeBucket, ShowBuckets, ...
 └─ Bucket            a name; no I/O, no resources; every verb of every store field
     └─ Entity        one document id of the bucket; Store(field) is that document's own store
```

A **bucket holds documents (entities); a document carries its own stores.** `Bucket` methods take the
document id, then the field, then the arguments: `users.Push(ctx, "ada", "Purchases", item)` pushes onto
`ada`'s own `Purchases` queue. The bucket has no store type; each field has one.
`users.Entity("ada")` and `users.Field("ada", "Purchases")` are handles that fix the id, or the id and
the field, so the same verbs read `ada.Store("Purchases").Push(ctx, item)`; they send what the `Bucket`
methods send.

**A handle costs nothing.** `client.Bucket("app", "User")` allocates one small struct, does no I/O, and
holds no connection, goroutine, timer or metric of its own. The bucket's id, field ids and declaration
versions are fetched on the first call that needs them and cached per bucket in the client; a
`SCHEMA_NOT_CURRENT` refusal refreshes them and sends the request once more under the same request ID.

## 2. Connecting

```go
func Dial(ctx context.Context, opts Options) (*Client, error)
func (c *Client) Close() error                       // waits for the reader goroutine
func (c *Client) NextRequestID() [16]byte

type Options struct {
    Addr           string        // host:port of the node's TCP listener
    User, Password string        // AUTH
    Fingerprint    string        // pins the server certificate: the value the server prints when it starts
    Fingerprints   []string      // more pins: the server may present any of Fingerprint and these (one per cluster member)
    KnownServers   string        // path of a known-servers file, used when Fingerprint and Fingerprints are empty
    Insecure       bool          // local development only: skips certificate checks
    DialTimeout    time.Duration // connect and AUTH; 0 means 10 seconds
    RequestTimeout time.Duration // when the call's context has no deadline; 0 means 30 seconds
    NoResend       bool          // never resend after a stale-header refusal; for benchmarks
    OnRetry        func(RetryNotice) // called while a call waits out NO_QUORUM, LEASE_LAPSED, DECL_UNAVAILABLE or UNAVAILABLE
}
```

`Dial` refuses options that set none of `Fingerprint`, `Fingerprints`, `KnownServers` and `Insecure`, and the
error says how to get the fingerprint (the server prints it when it starts). The strictest one that is set
decides: `Fingerprint` and `Fingerprints` together, else `KnownServers`, else `Insecure`. With pins the
certificate must equal one of them, or `Dial` refuses it before the password is sent and the error names the
fingerprint the server presented, every pin and the fix; a wrong pin is never a way into no check at all, so an
`Insecure` beside pins loosens nothing. An empty entry in `Fingerprints` is skipped, a malformed one is refused.
An `Insecure` dial writes a `WARN` record through `log/slog` ("TLS certificate verification disabled by an
explicit insecure trust policy") once per `Client`, at its first handshake, redials included. With `KnownServers` (the file the `hoarddb` command
line writes at `~/.hoarddb/known_servers`), `Dial` connects only when the file records `Addr` with the key
the server presents; it never asks and never adds a line. There is no option that turns TLS off. A
`Client` keeps **one connection** and pipelines requests on it: each carries a 16-byte request ID and
its reply is matched by that ID, so replies may arrive in any order. A URI and a connection
pool are not part of this client yet (`trust.md`). It logs in with one `Login` made once per process, which derives
once and wipes the password (`auth.md` section 3).

## 3. Databases and buckets

```go
func (c *Client) CreateDatabase(ctx context.Context, name string, rf int32) (DatabaseInfo, error)   // rf 0 means the default of 1
func (c *Client) CreateDatabaseWithStorage(ctx context.Context, name string, rf int32, storage string) (DatabaseInfo, error)
func (c *Client) ShowDatabases(ctx context.Context, page PageRequest) (DatabasePage, error)
func (c *Client) DescribeDatabase(ctx context.Context, database string, page PageRequest) (DatabaseDescription, error)

func (c *Client) CreateBucket(ctx context.Context, database, name string, fields []FieldDecl) (BucketInfo, error)
func (c *Client) CreateBucketExpiring(ctx context.Context, database, name, expireField string, fields []FieldDecl) (BucketInfo, error)
func (c *Client) AlterBucket(ctx context.Context, database, name string, change AlterChange) (BucketInfo, error)
func (c *Client) DropBucket(ctx context.Context, database, name, confirm string) error
func (c *Client) DropBucketExpecting(ctx context.Context, database, name, confirm string, expect uint64) error
func (c *Client) DescribeBucket(ctx context.Context, database, name string) (BucketInfo, error)
func (c *Client) ShowBuckets(ctx context.Context, database string, page PageRequest) (BucketPage, error)
func (c *Client) DescribeNode(ctx context.Context) (NodeDescription, error)
func (c *Client) Bucket(database, name string) *Bucket
func (b *Bucket) Info(ctx context.Context) (BucketInfo, error)

type FieldDecl struct {
    Name, Type string      // Type: a scalar word (string, int, datetime, ...) or a store word (fifoStore, ...)
    ExpirePath string      // a fifoStore or lifoStore field that expires its elements, by this datetime path
    Of         string      // "<Bucket>" or "<Database>.<Bucket>" when the field holds that bucket's ids
    Aggregates []AggregateDecl
}
```

```go
_, err = client.CreateDatabase(ctx, "app", 0)
_, err = client.CreateBucket(ctx, "app", "User", []ring.FieldDecl{
    {Name: "Name", Type: "string"},
    {Name: "Purchases", Type: "fifoStore"},
    {Name: "Friends", Type: "hashStore"},
})
```

- A type word is exact (`operations.md` section 2); a synonym is refused.
- `CreateDatabase` of an existing name is `CONFLICT`. A `CreateDatabase` refused `NO_QUORUM` may still have committed, so when the repeat answers `CONFLICT` after a wait the database may be your own create: run `describe database` to check. `CreateBucket` of an identical declaration answers
  the existing bucket, and the same name with other fields is `BUCKET_EXISTS`.
- `DropBucket(ctx, database, name, confirm)` and `DropBucketExpecting(ctx, database, name, confirm, expect)` take the bucket's name again as `confirm`; the client never fills it in, and a `confirm` that is empty or is not the name is refused before anything is sent (`INVALID_ARGUMENT`, nothing dropped). There is no `DropDatabase`: the server has no `drop_database` yet.
  `AlterDatabase(ctx, database, rf)` raises a database's replication factor and returns the factor in force before
  it and how many of the slot copies the new factor asks for are already seeded (`CopiesReady` of `CopiesTotal`);
  a lower factor, and the other rules, are the server's refusals, passed through. `DescribeDatabase` carries the
  same pair on a cluster node.
- **User administration** (`auth.md` sections 6 and 7): `CreateUser`, `AlterUser`, `DropUser`, `GrantRole`,
  `RevokeRole`, `ShowUsers` and `DescribeUser`. The password is turned into a salt and the two SCRAM keys in
  your process and never sent; `PasswordMinLength` reports the shortest password the server accepts.
- `DescribeNode` answers the node the connection is on. `Serving` "ok" does not mean it has caught up: after a
  restart a node serves while its copies are still behind. `CatchUp` (`PairsBehind`, `Held`, `Seeding`,
  `Checked`; `operations.md` section 2, `describe_node`) says how far, and `CatchUp.CaughtUp()` is true only
  when the node has checked its copies and all three counts are 0. Until then, stopping another node can lose
  a write acknowledged `applied_degraded`. `CatchUp` is nil when the server sends none (a server older than
  the member), which means "not said", never "caught up".
- `ShowBuckets` and `ShowDatabases` return one page; loop while `More` is true, passing `Cursor` back.
  There is no bucket count per database.
- `BucketInfo` is the declaration in force: `ID`, `State`, `DeclVersion`, `SchemaVersionSeen`, and
  `Fields` (id, name and type, `_id_` first).

## 4. Documents

```go
type Doc map[string]any            // scalar fields by declared name; store fields are written with the store methods

func (b *Bucket) Insert(ctx context.Context, id string, doc Doc, options ...CallOption) (WriteResult, error)
func (b *Bucket) Upsert(ctx context.Context, id string, doc Doc, options ...CallOption) (WriteResult, error)
func (b *Bucket) Update(ctx context.Context, id string, change Update, options ...CallOption) (WriteResult, error)
func (b *Bucket) Delete(ctx context.Context, id string, options ...CallOption) (WriteResult, error)
func (b *Bucket) Get(ctx context.Context, id string) (bson.Raw, error)                          // ErrNotFound on a miss
func (b *Bucket) GetFields(ctx context.Context, id string, fields []string) (bson.Raw, error)
func (b *Bucket) GetExpanded(ctx context.Context, id string, fields []string, expand []ExpandRequest, local bool) (document, expanded bson.Raw, err error)
func (b *Bucket) List(ctx context.Context, filter any, page PageRequest) (EntryPage, error)      // reads every document: O(documents)
func (b *Bucket) Count(ctx context.Context, filter any) (int64, error)                           // the whole bucket through any member; refuses naming a silent owner
```

`Insert` refuses an `_id_` the bucket holds (`DOCUMENT_EXISTS`). `Upsert` replaces the scalar fields and
keeps the stores. `Update` takes an `Update{Set, Unset, Inc, Mul, Min, Max, Push, AddToSet, Rename}`;
the modifiers of `Push` and `AddToSet` (such as `$each`) are refused by name. A document is raw BSON
(`bson.Raw` of `github.com/hoarddb/hoarddb-bson/bson`), decoded only on request. A `Doc` member the
bucket does not declare is refused (`FIELD_TYPE`), and the message lists the declared fields.

```go
type WriteResult struct {
    Outcome    string  // applied, applied_degraded, unknown (not_applied with NotApplied set)
    Copies     int     // copies that confirmed
    Position   string  // epoch:seq of the applied record
    Deduped    bool    // answered from the dedupe window
    NotApplied bool    // a guard did not hold; nothing was written
    Reason, GuardField string
    Document   bson.Raw
    DocumentTruncated bool  // a deduped retry's document was too large to repeat; read it with Get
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

// heapStore
func (b *Bucket) PushHeap(ctx context.Context, id, field, entryID string, priority int64, element any, options ...CallOption) (WriteResult, error)

// many elements of one store field, all or none (server v1.2 and later)
func (b *Bucket) PushMany(ctx context.Context, id, field string, elements []any, options ...CallOption) (WriteResult, error)           // fifoStore, lifoStore
func (b *Bucket) PushHeapMany(ctx context.Context, id, field string, entries []HeapEntry, options ...CallOption) (WriteResult, error)  // heapStore
func (b *Bucket) PutMany(ctx context.Context, id, field string, elements []KeyedEntry, options ...CallOption) (WriteResult, error)   // hashStore, btreeStore

// hashStore, btreeStore
func (b *Bucket) Put(ctx context.Context, id, field, key string, element any, options ...CallOption) (WriteResult, error)
func (b *Bucket) Take(ctx context.Context, id, field, key string, options ...CallOption) (bson.Raw, error)
func (b *Bucket) StoreGet(ctx context.Context, id, field, key string) (bson.Raw, error)
func (b *Bucket) Inc(ctx context.Context, id, field, key string, increments map[string]any, options ...CallOption) (WriteResult, error)
func (b *Bucket) IncAfter(ctx context.Context, id, field, key string, increments map[string]any, options ...CallOption) (bson.Raw, WriteResult, error)

// every store
func (b *Bucket) StoreList(ctx context.Context, id, field string, limit int, after []byte) (ElementPage, error)   // limit 0 means 100; 1 to 1000
func (b *Bucket) StoreCount(ctx context.Context, id, field string) (int64, error)
func (b *Bucket) PeekKeyed(ctx context.Context, id, field string, count int) (ElementPage, error)
func (b *Bucket) StoreListExpanded(ctx context.Context, id, field string, limit int, after []byte, expand *ExpandRequest, local bool) (ElementPage, error)
```

A single-value read that finds nothing (`Get`, `Pop`, `Take`, `StoreGet`) is `ErrNotFound`; a list-shaped
read (`Peek`, `PopN`, `StoreList`, `List`) answers an empty result. `PopN` takes 1 to 100 elements in one
write. `Claim` of an empty store answers an
all-zero lease ID and no elements. `Claim` asks for 1 to 65535 messages and the server leases at most 100,
for 30 seconds; `Extend` names a new length, 1000 to 3600000 milliseconds from now. For a release or an extend, `LeaseChange.Live` is false for an expired or
unknown lease: an answer, not an error. An ack leaves it false. `Sum`, `SumBy`, `CountBy`, `Aggregate`, `DescribeStore` and `Nearest` read
maintained sums and nearest elements of a store field.

A `blobStore` answers `StoreCount` only; a chunked blob upload is not available yet. This client has
`PushHeap` adds to a `heapStore` field: the entry id (1 to 1024 bytes) names the element for later reads and
takes, the priority is any `int64` except `math.MinInt64`, and the heap hands out the highest priority first.
The same entry id and priority overwrite; the same entry id at another priority adds a second element. `Push` on
a `heapStore` field and `PushHeap` on any other store are refused by the client, with the fix in the message
(`PushHeap adds to a heapStore field; use Push for a fifoStore or lifoStore field`), before anything is sent;
`PushHeap` also queues on a `Batch`. A heap field can also be read (`Peek`, `PeekKeyed`, `StoreGet`,
`StoreList`, `StoreCount`) and popped.

`PushMany`, `PushHeapMany` and `PutMany` write 1 to 1,000 elements of one store field of one document in one call
(an argument of at most 1 MiB), all of them or none: the owner checks every element before it writes the first,
and a refused call names the first failing element by its index (counted from 0) and has written nothing, so
the call is sent again whole after the fix. The answer is the one `Push` or `Put` gives, with no count. Elements
are written in list order, so a `lifoStore` pops the last element of the list first. A list of more than 1,000
elements, an empty list and an argument over 1 MiB are refused by the client before anything is sent, in the
words the server's edge uses (`push many takes 1 to 1000 elements and an arg of at most 1048576 bytes in one call,
and this one has 1001 elements in ...`); `ringwire.ElementsArgSize`, `HeapElementsArgSize` and
`KeyedElementsArgSize` give the exact size of a list so a loader can cut it at 1 MiB without encoding it twice. A key
(or a heap priority and entry id) named twice in one list is refused by the owner, naming both indexes, and not
resolved by last-wins: give each key once. Each call is refused by the client, naming the method that fits, on a
field of another store type (`PushMany` on a `heapStore` names `PushHeapMany`). The three queue on a `Batch` like
`Push` and `Put`, and a `Store` handle has the same three without the id and field (and `PushHeap`). A retry under
the same request id is answered `Deduped` with the first answer's position while the server remembers the id, and the
same id with another list is refused. After that a resend is a new write: `PushMany` appends the elements again
(a store of 3 goes to 6), `PushHeapMany` overwrites the same (priority, entry id) pairs and the count does not grow
(a resend brings back entries that were popped or taken in between), and `PutMany` writes the same keys again, which
is harmless only if no other writer changed those keys in between, as for `Put`. Read the store before resending
an old call. A server before v1.2 does not
know the two verbs and refuses them (`INVALID_ARGUMENT`, naming the store verb). The rows
`ring store: push many to a fifoStore`, `push many to a heapStore`, `put many to a hashStore`, `a deduped retry of a
put many` and the two refusals of `testdata/driver-vectors/v1.json` pin the bytes; the live table calls all six
methods and `TestManyVerbsAllOrNothingAndBoundsAgainstAServer` shows a refused call leaving the store unchanged.

## 6. Many documents

```go
func (c *Client) NewBatch() *Batch
func (b *Bucket) In(batch *Batch) *Bucket                       // write methods of the returned handle queue on the batch
func (batch *Batch) Send(ctx context.Context, options ...CallOption) (BatchResult, error)

func (c *Client) GetMany(ctx context.Context, keys []Key, options ...CallOption) ([]GetAnswer, error)
func (b *Bucket) GetMany(ctx context.Context, ids []string, fields []string, options ...CallOption) ([]GetAnswer, error)
```

A batch sends up to **255** writes, to any buckets, in one request. It is **not a transaction**: each
operation is applied or refused on its own, a refused one does not stop the others, and operations on one
document apply in the order queued. `Send` returns one answer per operation in queue order. To retry
after a lost answer, call `Send` again on the same `Batch`: it reuses the request ID, the applied
operations answer `Deduped`, and the rest run. A subset retry is not offered. `WithRequestID` and
`WithWriteDeadline` go to `Send`, not to the queued methods. `GetMany` returns one `GetAnswer` per key in
order (`Found` false for a miss, `Err` for a key the server refused); more than 255 keys are sent as
concurrent frames and rejoined in order, and the keys are not one snapshot.

## 7. Errors and retries

```go
var ErrNotFound error
type Error struct { Code ringwire.Code; Message string; Detail *ringwire.Detail }   // ringwire is hoarddb-wire
func IsExpired(err error) bool                  // NOT_FOUND of an expired document (detail.expired)
func ExpiresIn(d time.Duration) time.Time       // the client's clock plus d, for an expire field
```

`*Error` carries the ring code, the server's message (which names the fix; pass it through) and the
structured `Detail` for the codes that define one (`NOT_OWNER`, `STALE_EPOCH`, `OWNER_DOWN`,
`NO_QUORUM`, `LEASE_LAPSED`, `RF_UNSUPPORTED`, and `NOT_FOUND` of an expired document). `errors.Is(err,
ErrNotFound)` is true for `NOT_FOUND`, an expired one included. The codes and what to retry are
`errors.md`.

**To retry a write whose outcome you do not know** (a timeout, a dropped connection, `UNAVAILABLE`), take
a request ID once and send every attempt under it:

```go
id := client.NextRequestID()
res, err := users.Push(ctx, "ada", "Purchases", item, ring.WithRequestID(id))
// on a timeout: the same call again with the same id. res.Deduped is true when the first attempt landed.
```

`RetryNotice{Code ringwire.Code; Attempt int; Elapsed, Limit time.Duration}` is what `Options.OnRetry` is told:
the refusal being waited out, how many sends it refused, the time since the first send and the time the call
will keep trying in all. It is called once after the first refusal and then at most every five seconds, in the
calling goroutine.

A write sent again under a new request ID is a new write. The server remembers an ID only inside its
dedupe window (`operations.md` section 7).

`UNAVAILABLE` is the answer that needs this most: the ring error frame carries no outcome, and the server sends it
for a write that is already applied, one whose apply failed, and one that was not attempted. The driver resends it
on its own only for a write the owner dedupes under the request ID (an insert, upsert, delete, ack, release,
extend, store put, an update of set/unset/rename, `create_database`, `create_bucket`), never for a push, pop, take,
claim or increment, and never for a batch. A write that ends on it is reported unknown: `ring.IsUnknownOutcome(err)`
is true, `errors.As` still finds the server's `*Error`, and the message names the ID to retry with or says to read
the state back.

## 8. Cluster calls

```go
func (c *Client) Topology(ctx context.Context, have *Topology) (*Topology, error)
func (t *Topology) Owner(database string, slot uint16) (Member, bool)
func (c *Client) SeedingStatus(ctx context.Context, query SeedingQuery) (SeedingPage, error)
func (c *Client) SeedingRetry(ctx context.Context, database string, slot int) error
func (c *Client) SeedingForget(ctx context.Context, database string, slot int, anyway bool) error
func (c *Client) Join(ctx context.Context, id, addr string, witness bool) (MembershipResult, error)
func (c *Client) JoinWithKey(ctx context.Context, id, addr, keyID string, witness bool) (MembershipResult, error)
func (c *Client) Promote(ctx context.Context, id string) (MembershipResult, error)
func (c *Client) ReplaceNode(ctx context.Context, id, addr string) (MembershipResult, error)
func (c *Client) ReplaceNodeWithKey(ctx context.Context, id, addr, keyID string, acceptLoss bool) (MembershipResult, error)
func (c *Client) Leave(ctx context.Context, id string) (MembershipResult, error)
func (c *Client) RemoveNode(ctx context.Context, id string, acceptLoss bool) (MembershipResult, error)
func (c *Client) UpgradeStatus(ctx context.Context) (UpgradeReport, error)
func (c *Client) Finalize(ctx context.Context, to int) (MembershipResult, error)
```

`Topology` returns the members, the slot table and the databases the session may see (`wire.md`
section 11.6); pass the view you hold to learn whether it changed. The membership calls are the
operator's and need a node in cluster mode: a node that is not answers `INVALID_ARGUMENT`. A v1.2 server's
leader refuses `Join` and `ReplaceNode`, which send no key id, and names `--key-id`: use `JoinWithKey` and
`ReplaceNodeWithKey` with the key id the joining node printed at start-up (`DescribeNode` returns a running
node's as `KeyID`). With an empty key id they send what `Join` and `ReplaceNode` send, byte for byte.
`ReplaceNodeWithKey` with `acceptLoss` replaces a member that held the only copy of some pairs, whose
documents are then lost; `RemoveNode` with `acceptLoss` does the same for a member that is down or dead. `UpgradeStatus` asks what every member can run (the cluster-manager role) and `Finalize(ctx, to)` moves the cluster to a version every member can run (the root role; it cannot be undone and is sent once, never repeated by the driver). A v1.1.0
server refuses `Leave` and `RemoveNode` as not available yet.

## 9. Not in this client yet

- **Routing by the ring.** The client keeps one connection to the node it dialled, which forwards.
  `Topology` and `Owner` give a caller the table; the client does not route with it.
- A connection pool and a connection URI. `Dial` takes an address, a user and a password.
- Dropping a database, indexes, and the blob verbs listed under "not available yet" in
  `operations.md` are not available on the server.
