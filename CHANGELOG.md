# Changelog

## Unreleased

## v0.9.0 (2026-12-30, needs hoarddb-wire v0.10.0)

### Added

- **`Client.JoinToken` makes the token a new node joins with**, lists the cluster's tokens (`List`) or cancels an unused
  one (`Revoke`). The last line of `Result` is the command that starts the node. It holds the token's secret, so do not
  log it. The server takes it at cluster version 11.
- **`Client.CreateGlobalIndex` declares an index over 1 to 8 buckets** and indexes the documents they hold. An index
  that needs more than the server's 20 seconds is an `UNAVAILABLE` that says how far it is: call it again with the
  same arguments. Reading by the index, and showing, checking and dropping one, are not in the driver yet.
- `skills/hoarddb-go/SKILL.md` teaches a coding agent the driver:
  which store type to pick, the common mistakes, the traps, and what to do about each error code.
- **List and count by an ordered index.** `PageRequest` gains `By`, the name of the index, `Range` and `Reverse`:
  `List` then returns the whole bucket in the index's order and reads only the entries the page holds.
  `Range` bounds the first field of the index the filter leaves open, with `From` and `To` or with `Prefix`.
  `Bucket.CountByIndex` counts what such a list returns. `EntryPage.FilteredAfterIndex` names the fields of the
  filter the index does not hold, and `IndexInfo.Built` says how many of the 8,192 slots of a building index are
  done. The server takes it at cluster version 9.

### Changed

- **`Client.ReplaceNode` takes a node id and `acceptLoss`, and answers a join token** bound to the member that is down or
  dead. Start the node again under its own id and at its own address, with an empty ring directory and the last line of
  `Result`. The call no longer takes an address, which a server at cluster version 11 refuses.

### Removed

- **`Client.Join`, `Client.JoinWithKey` and `Client.ReplaceNodeWithKey` are gone.** A server at cluster version 11 refuses
  every one of them. Use `JoinToken` and `ReplaceNode`.

## v0.8.0 (2026-12-28, needs hoarddb-wire v0.9.0)

### Changed

- **Every request the driver refuses by itself is an `*Error` with a code.** A field the bucket does not declare, or
  declares as another type, is `FIELD_TYPE`; an argument no server takes (an id that is too long, a field named twice
  in an update or a guard, a count out of range, a wrong `Options` member) is `INVALID_ARGUMENT`. Most were plain
  errors. `errors.As` with a `*ring.Error` finds the code, which is the one the server gives for the same mistake.
  `Error` gains `Unwrap`, so `errors.Is` still finds the error behind a refusal. The texts start with the code and no
  longer with `ring: `.
- **An answer to a list, a count, a get-many, an aggregate, a nearest or a describe that cannot be read is an unknown
  outcome** for `IsUnknownOutcome`, as the unreadable answer of every other call was.
- **`Join`, `JoinWithKey`, `ReplaceNode` and `ReplaceNodeWithKey` are refused by a server at cluster version 11.** A
  node joins with a token there. The refusal is `INVALID_ARGUMENT`, names `join-token`, and nothing is changed. The
  driver has no call for a token yet: run `join-token`, or `replace-node <node>`, in the `hoarddb` CLI and start the
  node with the line it prints. The calls work as before on an older server.

### Fixed

- **The driver describes a bucket again before it refuses a call for what the bucket declares.** After another client
  dropped the bucket and created it again, or added a field, a `Push` on a store of another type and an `Update` that
  named the new field failed until `DescribeBucket` ran.
- **A bucket with an index can be used.** `DescribeBucket`, `Get`, every write and every other call that reads
  the declaration first failed with `decoding the describe_bucket reply` on a bucket that has an index, whoever
  declared it. `FieldInfo` gains `Index`, `IndexState`, `IndexBuilt` and `IndexFailure`, and `BucketInfo` gains
  `Indexes` and `GlobalIndexes`.

- **A read whose connection ended is sent once more, on a new connection.** `ShowDatabases` and the other
  shows and describes, `List` and `Count` returned "the connection ended" to the caller, so a server restart
  made up to one such call fail for each connection of the pool. `Get` and `GetMany` already did this. A
  write is sent as before, and `Options.NoResend` still means one frame for each request.

### Added

- **Indexes are declared from the driver.** `FieldDecl.Index` is `"indexed"` for an equality index or `"unique"`
  for one that also refuses a second document with the same value. `CreateBucketDeclared` takes a
  `BucketDeclaration` with ordered indexes, and `AlterChange` gains `AddIndex` (index a declared field, built in
  the background), `AddIndexes` and `DropIndexes`. The server takes them at cluster version 9.

### Removed

- **`testing/compose/` is gone.** Its cluster file set two settings the server now refuses at start
  (`HOARDDB_REPLICATION_FACTOR` and `HOARDDB_SEED_FINGERPRINTS`), and no test or workflow used it.

## v0.7.0 (2026-12-26, needs hoarddb-wire v0.8.0)

This driver is in beta: a release may change or remove API. The calls marked "cluster version 9" need a server
that no release has yet.

**With hoardDB server v1.4.0:** `AlterCluster` with `StaleReads` changes the setting but returns an error (use driver v0.6.0 for that call, or read the setting back with `DescribeNode`); the other cluster settings, `ShowClusterSettings`, `ShowMembers`, `CancelLeave`, a sorted `List`, `SumAll`, `SumByAll`, `CountByAll`, `AggregateAll`, `vector` fields, `NearestAll`, `DropDatabase` and `CreateDatabaseWithEncryption` are refused and change nothing; every other call works as before.

### Fixed

- **A connection that delivers nothing between a request and its deadline is not used for the next call.** It
  gets no new request while the pool has another link, and it is closed as soon as no request waits on it, so
  the next call dials again. A network path that drops packets without closing made every call meet its
  deadline until the operating system gave the socket up, often minutes. A deadline on a connection that has
  delivered a frame since the request was written keeps the connection, as before, and one caller's deadline
  still ends no other caller's request.

- **A reply that says found without exactly one element is an error, not `ErrNotFound`.** `Get`,
  `GetExpanded`, `StoreGet`, `Pop` and `Take` reported "not found" for such a reply, so a program was told a
  document did not exist, or that a pop removed nothing, when the server had said the opposite. The error now
  says what the server sent, and for `Pop` and `Take` it counts as an unknown outcome.

- **`AlterBucket` refuses an added field with `Aggregates` or an `ExpirePath`.** An alter carries a field's
  name, type and `Of` only, so the aggregates and the expiry path were left out and the call returned the
  altered bucket as if they were declared. It now returns an error before anything is sent, naming the field.
  Declare them when the bucket is created, or add the field without them.

- **A call cancelled during the first topology request no longer turns routing off.** The request runs under
  the context of whichever call asks first, and when that caller cancelled, every call for the next 5 seconds
  went through the dialled node. The next call now asks again. A request that fails or meets a deadline still
  waits 5 seconds, as before.

### Added

- **`Bucket.NearestAll` finds the documents of a bucket closest to a query vector.**
  `articles.NearestAll(ctx, "Embedding", ring.NearestQuery{Vector: ring.Vector(query), K: 5})` returns the 5
  documents whose `Embedding` is closest, best first, as whole documents with one score each. The field is
  declared `vector` or `vector(n)`. `NearestQuery` gains `Filter`, the equality document `List` takes
  (`bson.D{{Key: "Lang", Value: "en"}}`), which keeps only the documents it matches; `Nearest` of one document's
  store refuses it and names `NearestAll`, and `NearestAll` refuses `Field`. The search is exact and nothing is
  kept for it: the server scores every document the filter keeps on each call. `NearestResult.Scanned` is how
  many documents were scored and `Skipped` how many held no vector in the field, or one of another length in a
  bare `vector` field. A node refuses a search that scores more than its `query.nearest_max_documents` (100,000
  unless set). The driver refuses a store field or a field of another type before sending, naming the vector
  fields the bucket declares. It needs a server at cluster version 9; an older one refuses it, INVALID_ARGUMENT.
- **The `vector` field type: `ring.Vector` and `ring.VectorValues`.** `CreateBucket` and `AlterBucket` take a
  field of type `vector` or `vector(n)`, `n` from 1 to 4096; a misspelled or out-of-range word is refused before
  anything is sent, naming the word to send. `ring.Vector` writes `[]float32` as the little-endian bytes a vector
  field, a store element's vector and `NearestQuery.Vector` hold, and `ring.VectorValues` reads them back. The
  server checks each write against the declaration and answers `FIELD_TYPE`. It needs a server at cluster
  version 9; an older server refuses the word as "not a type word".
- **Sorted lists, cluster settings, members and cancelled leaves.** `PageRequest.Sort` takes 1 to 4 `SortKey`s
  (each a field or `_id_` with `SortAscending` or `SortDescending`), and `EntryPage.Scanned` reports how many
  documents a sorted page read. `ClusterChange` sets any of the eight cluster settings or resets them;
  `ShowClusterSettings` reads them back, `ShowMembers` lists the committed members with a down member's
  `DownMS`/`DownMSMinimum` and `MemberList.NodeID` names the answering node, and `CancelLeave` cancels a
  departure already started.
- **`Bucket.SumAll`, `SumByAll`, `CountByAll` and `AggregateAll` sum or count a store field across a bucket.**
  `users.SumAll(ctx, "Purchases", "cents", nil)` adds up `cents` over the `Purchases` of every user, and a filter
  (`bson.D{{Key: "City", Value: "Oslo"}}`, the equality document `List` takes) narrows it to the documents it
  matches. `SumByAll` and `CountByAll` answer one value per `by`, at most 1,000 a page, and page with
  `AggregatePage.More` and `Cursor`. Nothing is declared for these reads and nothing is kept current: the server
  reads every element of the field in every matching document on each call and on each page, an element a `Claim`
  holds is counted, and the new `AggregatePage.Scanned` says how many elements it read. For a number read often,
  declare an aggregate and read it per document with `Sum`. `AggregateQuery` gains `Filter`; `Aggregate` of one
  document refuses it and names `AggregateAll`. The server takes these reads at cluster version 9; an older one
  refuses them, INVALID_ARGUMENT, and nothing is read.
- **`ring.Client.DropDatabase` drops a database with every bucket, document and store in it.**
  `client.DropDatabase(ctx, "staging", "staging")` takes the name twice: the second is `confirm`, typed by the
  caller, and a confirm that is empty or is not the name byte for byte is refused before anything is sent. It
  returns `DropDatabaseResult{DatabaseID, GrantsKept, LoginsKept}` once the drop is committed; the name is free at
  once and the servers delete the documents in the background. No grant is removed, and the two counts say how
  many still name the database. The driver sends the command once and never repeats it: after an error that
  `IsUnknownOutcome` reports, read `ShowDatabases` before dropping again, because a repeat could drop a new
  database of that name. The server takes it at cluster version 9; an older one answers that `drop_database` is
  not an admin command and drops nothing.
- **`ring.Client.CreateDatabaseWithEncryption` creates a database with a storage choice that seals what it
  stores with a key of its own.** `client.CreateDatabaseWithEncryption(ctx, "vault", 0, "")` takes the name,
  the replication factor and the storage word `disk` or `memory` (`""` means disk), as
  `CreateDatabaseWithStorage` does. Encryption is chosen at create and never changes; reads and writes of the
  database are the calls any database takes. `DatabaseInfo`, `DatabaseDescription` and each `DatabaseSummary` of
  `ShowDatabases` gain `Encrypted`, which is the server's answer. The other creates send what they sent before.
  A cluster that cannot hold an encrypted database refuses, says why and creates nothing. The server takes the
  option at cluster version 9 and refuses it until the feature is turned on.
- **`ENCRYPTION_KEY_LOST` (`ringwire.CodeEncryptionKeyLost`) and `VALUE_UNREADABLE`
  (`ringwire.CodeValueUnreadable`) are never sent again.** The first means no node of the cluster holds the
  database's key, and its message names the restore that loads a dump into a database of a new name. The second
  means a stored value did not open on the node that answered: it is not `ErrNotFound`, and the message names
  the node. Both come back at once as the server's `*Error`, and neither is an unknown outcome. A node that
  does not hold the key yet answers `UNAVAILABLE` with nothing written, which the driver sends again as before.

### Changed

- **`ClusterSetting.Value`, `Was` and `Default` are `any`, no longer `bool`.** They hold a `bool` for
  `stale_reads`, an `int32` for `probe_failures` and an `int64` for the other settings. `AlterCluster` answers
  all eight settings, not only `stale_reads`.

### Removed

- **The root package `github.com/hoarddb/hoarddb-go` is gone; package `ring` is the driver.** The root
  package was the client of the server's earlier single-store engine, and every current server refuses its
  requests. `hoarddb.Connect`, the `hoarddb://` connection string, `Client`, `Database`, `Bucket`,
  `FieldStore`, `Document`, `Map`, `GetAs`, the `With...` options and the `Err...` values of that package no
  longer exist, and nothing replaces them under the old names. Import `github.com/hoarddb/hoarddb-go/ring`
  and connect with `ring.Dial(ctx, ring.Options{Addr: "localhost:7433", User: "admin", Password: password,
  Fingerprint: fingerprint})`; the README quickstart is a whole program. The module path and
  `go get github.com/hoarddb/hoarddb-go` are unchanged, and `go doc github.com/hoarddb/hoarddb-go` now names
  package `ring`.

### Tests

- Conformance legs 4 to 7 (workload, errors, limits, lifecycle) and the public-verb half of leg 3 are
  deleted with the root package they drove; all were already skipped. Leg 3 replays the `auth` and `session`
  vectors on the wire, and legs 2 and 8 connect with `ring.Dial`. Leg 8 creates and drops its second user
  through the driver, so `HOARDDB_CLI_BIN` is no longer read.
- The live tests take `HOARDDB_SERVER_BEFORE_LEVEL9=1` for a server before cluster version 9, such as v1.4.0,
  and then assert what that server refuses.

## v0.6.0 (2026-12-22, needs hoarddb-wire v0.7.0)

### Added

- **`DescribeNode` says what a node waits for.** `NodeDescription.Waiting` is how many pairs the node owns wait
  for a member that is down, `WaitingFor` names that member and `WaitingLeftMS` is how long the wait has left;
  `WaitingMembers` lists every waited member when there is more than one. `CatchUp.Held` includes those pairs, so
  `CatchUp.CaughtUp()` is false while the node waits. A server that sends none leaves them zero.
- **`Client.AlterCluster` sets the cluster setting `stale_reads`.** `AlterCluster(ctx, ring.ClusterChange{StaleReads:
  &on})` turns it on or off for every member and returns the row the server answered: the value after the commit,
  what it was, its default and whether it is set. While it is on, a ready copy answers every read by id, as `Local`
  does for one read. It needs the cluster-manager role on every database, and it is sent once, never repeated.
  `NodeDescription.StaleReads` says whether it is on. Needs the hoarddb-wire release that carries `alter_cluster`.
- **Read whole databases through one snapshot per node.** `Client.OpenDumpSnapshot(ctx, databases)` opens a dump
  session, `Bucket.Through(snapshot.ID)` gives the bucket as it was then, with `List`, `Get`, `GetFields`,
  `StoreList` and `StoreCount`, and `Client.KeepDumpSnapshot` and `Client.CloseDumpSnapshot` keep the session
  alive and end it. Each node's snapshot is of its own moment. A read whose snapshot ended is refused with
  `SNAPSHOT_ENDED` (`ringwire.CodeSnapshotEnded`), is never sent again and is never answered from the current data.
  It needs a server at cluster version 8 and the hoarddb-wire release that carries `dump_open`.

### Changed

- **The driver retries `STOPPING`.** A node in a clean stop refuses a write with `STOPPING` before it orders it, so
  nothing was written. The driver sends the request again, a push, pop, take, claim or increment included, under the
  call's one request ID and with the backoff of `UNAVAILABLE`, until the deadline. A call that ends on it returns the
  refusal, not an unknown outcome, unless an earlier attempt left the outcome unknown. `create_database` and
  `create_bucket` repeat on it; an alter or a drop is sent once. Needs the hoarddb-wire release that carries
  `CodeStopping`, and `describe_node` of a stopping node needs the same release for the serving word `stopping`.
- **The driver reads `write_outcome` on the ring error frame.** A node writes it on an `UNAVAILABLE` that answers a
  keyed write or an operation of a batch, and says what it knows: `not_applied` (nothing was written), `applied`
  (the write took its position) or `unknown`. `ring.Error` has a new field `Outcome` (a `ringwire.WriteOutcome`),
  and the new `ring.WriteOutcomeOf(err)` returns the word and whether the outcome is stated: stated for a refusal
  that carries the member and for a write the driver declared unknown, not stated for an older server, a read, an
  admin command or a refusal whose code is its own contract. Not stated is never `not_applied`.
  - **`not_applied` is resent for any write.** A push, pop, take, claim or increment answered `UNAVAILABLE` with
    `not_applied` is sent again, under the call's one request ID and with the same backoff, until the caller's
    deadline (`Options.NoResend` still stops it). Before this release those writes were declared unknown at once.
  - **`applied` is never resent for a write that would apply twice.** The call returns the `*Error` with
    `Outcome` `applied`, and `IsUnknownOutcome` is false for it. A write the owner dedupes is resent as before.
  - **`unknown` and no member are unchanged**: only a write the owner dedupes is resent, and any other write is
    declared unknown with the request ID to retry with. `IsUnknownOutcome`'s fifth case, a write whose sends ended
    on an answered `UNAVAILABLE`, now holds only for those two.
  - **The word describes one frame, not the request.** A retry whose first attempt applied can meet a hold and
    answer `not_applied`. The driver keeps the least certain word across all the attempts of one request ID
    (`unknown` over `applied` over `not_applied`), counts an absent member as `unknown`, and resends only under
    that ID. A write that ends on `UNAVAILABLE` after only `not_applied` answers comes back as the refusal, not as
    unknown.
  - **A batch frame is resent whole when every `UNAVAILABLE` answer in it is `not_applied`**, under the frame's
    request ID, with backoff, until the deadline. The operations that applied the first time answer `Deduped` with
    the result the owner stored, and an operation whose stored result was too large answers `DocumentTruncated`.
    A frame with any `UNAVAILABLE` answer that says `applied`, `unknown` or nothing is not resent, and each
    refused `BatchAnswer.Err` carries its `Outcome`. **This resend depends on the owner's dedupe window**, the last
    8,192 applied records per slot and database: a busy pair can outrun it, and an operation that applied is then
    applied again. Set `Options.NoResend` to send each frame once.
  - A read, a list, a get-many and an admin command are never read for the member: a read's refusal has no
    `Outcome`, and an admin write that ends on `UNAVAILABLE` is declared unknown as before.
  - An error frame whose `write_outcome` is malformed (a word outside the three, an empty string, not a string, or
    not the last member) is not a ring error. For a keyed write or a batch it is an answer the client could not use,
    so `IsUnknownOutcome` is true, and the message names `write_outcome`.
  - Drivers before v0.1.2 pin a wire module that cannot read the new frame; use v0.1.2 or later.

### Fixed

- **A claim refused `NOT_OWNER` by an old view is sent once more to the owner.** A node that does not own the slot
  refuses a claim instead of forwarding it, so the first claim on a database the client's view did not list yet (the
  usual create-the-database-then-claim flow) failed with `NOT_OWNER`. On `NOT_OWNER` or `STALE_EPOCH` for a claim the
  driver now fetches the view at once and sends the claim once more, under the same request ID, to the owner the
  view names. A second refusal is returned. Not with `Options.NoResend`. Every other keyed call is unchanged.

## v0.5.0 (2026-12-09, needs hoarddb-wire v0.5.0)

### Changed

- **A `ring.Batch` takes more than 255 operations.** Queuing no longer stops at the 256th. `Send` cuts each node's
  operations, in the order queued, into frames of at most 255 and sends them together over the pool, each frame
  under its own request id kept on the `Batch`, so `Send` again after a lost answer resends the same frames and the
  server's de-duplication holds. The only bound is memory, since the `Batch` keeps every queued operation until it
  is dropped. A frame of 255 never grows: operations queued after a `Send` join the owner's last frame while it has
  room, else they get a frame under a fresh id. Operations on one document keep their order: a frame that holds a
  document an earlier frame holds is sent after that one is answered, and frames that share no document are in flight
  together. A frame the node refuses whole is sent again, byte for byte, to the same node. **`WithRequestID` on a
  `Send` that needs more than one frame is refused** before anything is sent, as for a batch split by owner; a batch
  of at most 255 operations with one owner is one frame and takes it as before. `BatchAnswer.Err` and
  `IsUnknownOutcome` report a failed frame as they do for a split by owner. A frame is not sent when an earlier
  frame that holds one of its documents failed: its operations answer a not-sent failure (not an unknown outcome)
  and a `Send` again sends the frames in order under their own ids, so a document's writes are never inverted.
  A `Send` with a different `WithRequestID` on a `Batch` already sent is refused, since the resend must keep the
  first id. `WithWriteDeadline` bounds each frame's wait for its writes to reach their copies; frames that wait
  for one another can take up to that many times it.

- **`ring.Batch.Send` sends one frame per owner node, in parallel.** With a view of the cluster, the driver groups
  a batch's operations by the node that owns their slot and sends each group as its own frame, so the server no
  longer forwards most operations to their owners; a frame of 64 operations or more over three nodes was measured
  1.7 to 3 times faster. Answers still come back in the order the operations were queued. A batch whose operations
  have one owner is one frame, sent to that owner, and with no view the one frame still goes to the dialled node.
  Each frame has its own request id, kept on the `Batch` so `Send` again resends the same frames; operations queued after a `Send` join the frame of their owner at the next place, or get a frame under a fresh id, and never change an existing frame's id or places. A frame
  the node refuses whole is sent once more, byte for byte, to the same node, which forwards; operations are never regrouped, so the server's de-duplication holds.
  When some frames fail and others do not, `Send` returns every answer together with an error: the operations of a
  failed frame carry its failure in `BatchAnswer.Err`, and `IsUnknownOutcome` says whether they may have been
  applied. **`WithRequestID` on a `Send` that would split is now refused before anything is sent**, with the fix
  in the message: send one owner's operations per `Batch`, or drop the id. A one-frame batch accepts it as before.

## v0.4.0 (2026-12-09, needs hoarddb-wire v0.5.0)

### Added

- **Buffered databases: `ring.Client.CreateDatabaseBuffered`, `SyncDatabase` and `AlterDatabaseDurable`.**
  `CreateDatabaseBuffered(ctx, name, rf, storage)` creates a database that answers a write before its log entry
  is fsynced. `SyncDatabase(ctx, database)` makes every write acknowledged so far durable on every member and
  answers a `DatabaseSync` with the members that confirmed; it is safe to run again. `AlterDatabaseDurable` turns
  buffered off, syncing every member first, and is sent once. `DatabaseInfo.Durability` and
  `DatabaseDescription.Durability` say `"buffered"` or `""` (durable); `DatabaseAlter.SyncedNodes` is set when an
  alter made a database durable. A silent, behind or failed member is an UNAVAILABLE `*Error` that names it.
  Needs `hoarddb-wire` with `AdminSyncDatabase` and `RingAdminRequest.Durability`.
  `AlterDatabaseDurable` passes the server's UNAVAILABLE through as written (it is idempotent, so it is never
  declared an unknown outcome), and `SyncDatabase` asks again on a silent member but returns at once when a member's
  log failed an fsync.

## v0.3.0 (released 2026-12-09, needs hoarddb-wire v0.4.0)

### Added

- **`ring.Client.UpgradeStatus` and `ring.Client.Finalize`.** `UpgradeStatus(ctx)` asks the node what every member can
  run (an `UpgradeReport`: the cluster version, the next and the common version, and a row per member with its
  build, its lowest and highest version and why it is not ready; the cluster-manager role). `Finalize(ctx, to)`
  moves the cluster to a version every member can run (the root role). It cannot be undone, it is sent once and
  never repeated by the driver, and a finalize that did commit answers "the cluster already runs version <to>" when
  it is run again. Needs `hoarddb-wire` with `AdminUpgradeStatus`, `AdminFinalize` and `RingAdminReply.Upgrade`.
- **`ring.Client.RemoveNode(ctx, id, acceptLoss)`** sends the optional `accept_loss` member: remove a member that is
  down or dead even though it held the only copy of some pairs, whose documents are then lost. Without it the leader
  refuses that removal and names the pairs. Needs `hoarddb-wire` with `RingAdminRequest.AcceptLoss` on `remove_node`.

### Changed

- **`DropBucket` and `DropBucketExpecting` take the bucket's name again as `confirm`.** The signatures are
  `DropBucket(ctx, database, name, confirm)` and `DropBucketExpecting(ctx, database, name, confirm, expect)`. The
  caller passes the name and nothing fills it in; a confirm that is empty or is not the name byte for byte is
  refused before a frame is sent, and nothing is dropped. A server older than the confirm member refuses the new
  request as a layout it does not know. Needs `hoarddb-wire` with `RingAdminRequest.Confirm`.
- `RemoveNode` gains the `acceptLoss` argument (see Added).

### Fixed

- **Every program under `examples/` connects with package `ring`, so all of them work against a server again.** The
  ten that used the root package's `hoarddb.Connect`, and `hash`, `heap` and `lifo`, spoke the deleted single-engine
  server's opcodes, which a ring node refuses; `examples/gin` and its test did too. Each example now dials with
  `ring.Dial` from the `HOARDDB_ADDR`, `HOARDDB_ROOT_USER`, `HOARDDB_ROOT_PASSWORD` and `HOARDDB_FINGERPRINT`
  variables, creates the `examples` database (a second run's `CONFLICT` is not an error) and uses the ring's calls:
  a store is a field of a document, so the queue, stack, heap, tree and blob examples insert the document that owns
  it, and a database's replication factor replaces a bucket's. Where the ring package has no equivalent the example
  says so and shows what it has: `blob` declares a `blobStore` field and counts it (the ring client has no blob read
  or write yet), `consume` writes the claim/ack loop itself and `errors` branches on `DOCUMENT_EXISTS`, because the
  ring declares no unique index. `examples_test.go` now runs every example twice against a real server instead of
  skipping them, and fails while any example imports the root package.

## v0.2.2

### Added

- **`ring.Client.DescribeNode` returns the node's catch-up state.** `NodeDescription.CatchUp` carries the
  server's `catch_up` (`PairsBehind`, `Held`, `Seeding`, `Checked`), and `CatchUp.CaughtUp()` is true only when
  the node has looked at its copies since it started and all three counts are 0. A node that was restarted
  answers `Serving` "ok" while its copies are still behind, and stopping another node then can lose a write
  acknowledged `applied_degraded`; until now the driver dropped the member, so a caller had only the node's log
  to go by. `CatchUp` is nil when the server sends none (a server older than the member): nil means the server
  did not say, never that the node has caught up. Needs `hoarddb-wire` with `RingAdminNode.CatchUp`.

## v0.2.1

### Added

- **`ring.IsUnknownOutcome(err)` reports whether a request was written or possibly written and not answered.** It
  is true for exactly five failures: a lone keyed write whose outcome the driver declared unknown (the error that
  names the request id to retry with), a request nobody answered before its deadline (`ring: no answer to ...
  before the deadline, so the server may or may not have applied it`), a connection that ended after the request
  was written or possibly written (`ring: the connection to ... ended: ...`), which a batch, a read, a list or an
  admin call returns as it came (a request that raced its connection's own death included, although no byte of it
  left the process), a frame that arrived whose answer this client could not use (a reply that did not decode,
  a reply that names another command, a frame that is not a reply, or a batch reply that names another number of
  answers than the frame carried), and a write whose sends ended on the server's answered `UNAVAILABLE`, which a
  lone keyed call, a batch and an admin command return declared unknown. It is false for `nil`, for every other
  refusal a server sent, for a read that ended on `UNAVAILABLE` (a read has no effect to be unsure of), for a
  client that was closed, and for a request that never left the process (a dial that failed, a deadline or cancel
  that came before the write, a frame over the size limit). It matches through wrapping. Until now a caller had to
  match the driver's text, and a lost batch frame matched nothing.

### Changed

- **An answered `UNAVAILABLE` is resent only for a write the owner dedupes by request id, and a write that ends on
  it is reported unknown.** On the ring surface the server answers `UNAVAILABLE` for a write that is already
  applied (`notSyncedAnswer`), one whose apply failed, and one that was not attempted, and the ring error frame
  carries no outcome -- so an answered `UNAVAILABLE` does not say that nothing was written. The driver resends it,
  under the same request id and with the usual backoff, only for a read and a write that applies to the same
  effect (a keyed insert, upsert, delete, ack, release, extend, store put, an update of set/unset/rename;
  `create_database`; `create_bucket`). A push, pop, take, claim,
  increment and every batch are not resent after it -- those keep resending only after `NO_QUORUM`,
  `LEASE_LAPSED` and `DECL_UNAVAILABLE`, which are decided at admission. The resend is safe only inside the
  owner's dedupe window (the last 8,192 applied records per slot and database), which a busy pair can use up
  inside the wait, which is the second reason a write that may apply twice is never resent. When a write ends on
  an answered `UNAVAILABLE` -- resends exhausted, deadline reached, or no resend at all -- `ring.IsUnknownOutcome`
  is true, the server's `*Error` is still reachable with `errors.As`, and the error names the request id to retry
  with, or says to read the cluster's state back. A read that ends on it stays the node's plain refusal. A batch
  reply that names another number of answers than the frame carried is an unknown outcome too, like the other
  arrived-but-unusable replies.
- **Package `ring` logs in with the scram-argon2id challenge-response exchange, and no password reaches the
  server.** A `Login` (`ring.NewLogin(user, password)`, passed as the new `Options.Login`) derives the account's
  keys with Argon2id once per process, wipes its copy of the password, and checks each node's proof before it
  uses a connection. A `Client` given `User` and `Password` makes a `Login` of its own and keeps no password;
  setting `Login` and `Password` together is refused. A `Login` ends when a server refuses its credentials,
  when a node cannot prove it holds the account's credential (`ErrServerProofFailed`), or when the password
  changed (`ErrPasswordChanged`: two nodes, or one node for longer than 5 s, challenged with another salt);
  every later dial then fails at once without a round trip. Create a new `Login` with the new password.
- **A request refused NOT_AUTHENTICATED is sent once more on a new connection.** The node revoked the
  connection's login (the account was dropped, disabled or given a new password); the driver discards the
  connection, logs in again from the kept keys and resends the request under its own id.
- **User administration sends StoredKey and ServerKey, never the Argon2id output.** `CreateUser` and a
  password change through `AlterUser` send the credential as `{algo: "scram-argon2id", salt, stored_key,
  server_key, memory, iterations, parallelism}`. `UserInfo.Epoch` is now `UserInfo.LoginGeneration`, read from
  the user row's `login_generation`; there is no alias.
- **An `authToken` in a connection URI is refused by name.** Login tokens no longer exist; the refusal does not
  echo the value.
- **The reasons 2 to 4 of an AUTH_FAIL read as `UNKNOWN(n)`.** They were the token refusals.

- **The README describes v0.1.3 and no longer names a version in its status line.** The support table
  names the driver v0.1.3 and the servers hoardDB v1.1.1 and v1.2.0; the dependency paragraph names
  `golang.org/x/crypto` (BSD-3-Clause), which package `ring` uses for Argon2id; and the list of what
  package `ring` has includes the heap push, the many-element store calls, user administration and a
  `GetMany` of any number of keys.
- **The list of what package `ring` does not have yet is down to a connection URI, tokens, and routing
  of batches and lists by the ring.** User administration and a push to a `heapStore` field shipped
  in v0.1.2.

- **Package `ring`'s newer calls carry runnable godoc examples.** `Options.PoolSize` and `Options.OnRetry`, `Client.Topology`, `Store.PushMany`, `Store.PutMany`, `Store.IncAfter`, `Client.NewBatch`, `Client.AlterDatabase`, `WithRequestID` and `ErrTooManyConnections` now show in godoc, and every example logs in as `admin`, the ring's administrator.

### Fixed

- **A refused admin request names its command once.** The codec's refusal already names it, so a refusal to encode a create_bucket with a 256-byte field name reads `ring: encoding: create_bucket: field 0 has a name of 256 bytes and a field name is 1 to 255. Send a name in that range` instead of naming `create_bucket` twice.
- **The `GetMany` documentation gives the split point as 2 keys.** It said 16 in two comments while the
  driver splits from 2 (`getManySplitMin`, v0.1.3).

## v0.1.3

Package `ring` stops being one connection to one node: a `Client` keeps a small pool of connections per member
and sends a keyed request to the node that owns the document.

### Changed

- **A `ring.Client` keeps up to 8 connections per member instead of one.** It still opens one at `Dial`; it opens
  another only while every open one has a request waiting. A program that relied on all its requests travelling
  on one connection, in the order they were sent, sets `Options.PoolSize: 1`.
- **A server admits 64 connections per source address by default, so eight Clients at the default on one host can
  fill it.** Lower `Options.PoolSize`, share one `Client`, or raise `HOARDDB_TCP_MAX_CONNS_PER_IP`.
- At that limit a `Client` keeps serving on the connections it has: the connection it could not add is not asked
  for again for 30 seconds, and one warning per `Client` names the limit and the fix. A call fails with
  `ErrTooManyConnections` only when the `Client` has no connection to that node, and then at once instead of
  waiting out its deadline.
- A connection that ended before the server answered any request on it is redialled after a wait (10 ms doubling
  to 1 s). An accepted login no longer resets that wait; only an answered request does. Before, a node that
  accepted logins and dropped the connection was dialled in a loop without a pause.
- A caller's deadline no longer ends a connection. The socket write is given the later of the caller's deadline
  and one second, so one caller giving up does not fail every other request on that connection. A call can return
  up to one second after its deadline when the server has stopped reading.
- A dial made by a call, not by `Dial`, gives up after 5 seconds (or `Options.DialTimeout` when that is shorter).
- **A `GetMany` of 2 keys or more is split by owner**: one frame per owning node, in parallel, on a connection to
  that node, answers in request order. Keys sent with `Key.Local` are grouped by copy holder. A smaller call is
  one frame to the dialled node, as before.
- **A lone keyed call goes to the node that owns the document** instead of the dialled node. Admin calls,
  describes, `List`, `Count` and batches still go to the dialled node.
- A node the `Client` cannot reach is routed around: the next node of the copy set, then the dialled node. Before,
  only the dialled node was ever used.
- The first routed call fetches the topology and starts one background goroutine per `Client`: a topology request
  every 2 minutes (at once after `NOT_OWNER` or `STALE_EPOCH`) and a dial every 5 seconds per unreachable node.
- **To be routed to, each member's fingerprint must be in `Options.Fingerprints`** (or the known-servers file). A
  `Client` that pins only the dialled node keeps working through that node and logs one warning.
- **`NO_QUORUM`, `LEASE_LAPSED` and `DECL_UNAVAILABLE` are sent again by the driver** on lone keyed calls, under the
  same request ID: a read and a write that repeats to the same effect until the deadline, a push, pop, take, claim
  or increment once. They used to be returned at once. `Options.NoResend` keeps the old behaviour.
- **Admin reads, `CreateDatabase`, `CreateBucket`, `List` and `Count` also wait out `NO_QUORUM`, `LEASE_LAPSED` and
  `DECL_UNAVAILABLE`**, under the same request ID until the deadline. Every other admin call is still sent once.
  `Options.NoResend` keeps the old behaviour. A `CreateDatabase` refused `NO_QUORUM` may still have committed, so when the repeat answers `CONFLICT` after a wait the database may be your own create: run `describe database` to check.
- **New: `Options.OnRetry` and `RetryNotice`.** `OnRetry` is called once after the first refusal of a call that is
  being sent again, then at most every five seconds, so a program can say what it is waiting for.
- `Options.RequestTimeout` now bounds the whole of a lone keyed call, an admin read or create, a `List` and a
  `Count` whose context has no deadline, the driver's
  waits and resends included, instead of each send.
- A lone read, and a get-many frame, whose connection ended is sent once more to another node. A lone keyed write whose
  connection ended after it was sent is sent once more at once, to the same node, under the same request ID,
  while the call's deadline has not passed: the owner remembers the last 8,192 request IDs per slot and database,
  so it is applied at most once. When that resend is lost too, the error names the request ID and
  `WithRequestID`. A batch whose connection ended is never sent again. `Options.NoResend` turns the resend off.

### Added

- `ring.Options.PoolSize`: the most connections the `Client` keeps to one member; 0 means 8.

## v0.1.2

Package `ring` gains what the `hoarddb` command line tool needs to drop its private ring client: users and
roles, `alter_database`, the key id of `join` and `replace_node`, a heap push, a list of pinned fingerprints, the
reply members of a newer server, and push many and put many (many elements of one store field in one call, all or
none). Nothing published changes signature, so this is a patch release.
v0.1.1 carried no changelog section of its own (its CHANGELOG was v0.1.0's); the entries below are everything
since v0.1.0 that v0.1.1 did not already have.

### Which server each call needs

v0.1.2 is built while the released server is v1.1.1 and the next one (v1.2) is not out. The v1.1.x column is
tested: the live table runs against a server built from the v1.1.1 tag with `HOARDDB_SERVER_RELEASE=1`.

| Call (new or changed in v0.1.2) | v1.1.x server | v1.2 server |
| --- | --- | --- |
| `CreateUser`, `AlterUser`, `DropUser`, `GrantRole`, `RevokeRole`, `ShowUsers`, `DescribeUser`, `PasswordMinLength` | yes | yes |
| `DescribeNode` (decodes `password_key`, `key_id`, `cluster_identity`) | yes: `key_id` and `cluster_identity` come back empty | yes |
| `AlterDatabase`; `DatabaseDescription.CopiesReady` and `CopiesTotal` | no: refused as an unknown command; a describe carries no pair, so both stay 0 | yes: a node in a cluster carries the pair on every describe, a node that is not in one carries neither |
| `JoinWithKey`, `ReplaceNodeWithKey` with an empty key id | yes (no `key_id` is sent) | refused by the leader, which names `--key-id` |
| `JoinWithKey`, `ReplaceNodeWithKey` with a key id | no: refused as an unknown member | yes |
| `ReplaceNodeWithKey` with `acceptLoss` | yes | yes, with a key id (without one the leader refuses it and names `--key-id`) |
| `Join`, `ReplaceNode` (unchanged) | yes | refused by the leader, which names `--key-id` |
| `Bucket.PushHeap` | yes | yes |
| `Bucket.PushMany`, `PushHeapMany`, `PutMany` (and the same on `Store`) | no: a v1.1.x server does not know store verbs 6 and 7 and refuses them, `INVALID_ARGUMENT` naming the verb number | yes |
| `Store.PushHeap` | yes | yes |
| `Options.Fingerprints` | yes (client side only) | yes |
| A reply with a top-level member this driver does not know | ignored | ignored |

The published v0.1.1 decodes strictly, so against a v1.2 server it refuses `DescribeNode` of any keyed node
(`key_id`, `cluster_identity`; on v1.1.1 already for a cluster member), `DescribeDatabase` while the database
copies (`copies_total`), and a leader refuses its `Join` and `ReplaceNode` for want of a key id. v0.1.2 fixes the
first two and adds the methods for the third.

### Added

- `ring.Bucket.PushMany(ctx, id, field, elements []any)` appends to a `fifoStore` or `lifoStore` field,
  `PushHeapMany(ctx, id, field, entries []ring.HeapEntry)` adds to a `heapStore` field and `PutMany(ctx, id, field,
  elements []ring.KeyedEntry)` stores into a `hashStore` or `btreeStore` field, with the same three on `ring.Store`,
  which also gains `PushHeap`. `HeapEntry` is `{EntryID, Priority, Element}`, the order `PushHeap` takes. A call
  carries 1 to 1,000 elements in an argument of at most 1 MiB; the owner writes every element or none, and a refusal
  names the first failing element by its index. They queue on a `Batch`. A call on a field of another store type is
  refused by the client, naming the method that fits, and so are an empty list, more than 1,000 elements and an
  argument over 1 MiB, in the server's words. A resend under a fresh request id is a new write: `PushMany` appends
  again, `PushHeapMany` overwrites the same (priority, entry id) pairs, `PutMany` writes the same keys again.
- `hoarddb-wire`: `VerbPushMany` (6), `VerbPutMany` (7), `ElementsArg`, `HeapElementsArg`, `KeyedElementsArg` with
  the size functions `ElementsArgSize`, `HeapElementsArgSize` and `KeyedElementsArgSize`, the types `HeapElement` and
  `KeyedElement`, and `MaxManyElements` (1000), which `server-limits.json` pins to the server's constant. A decoder
  refuses a verb 6 or 7 argument of no element or more than 1,000, as the server's edge does.
- The corpus has 544 rows (six for the two verbs: three exchanges, a deduped retry and two refusals, a key named twice
  and 1,001 elements).
- `ring.Client.JoinWithKey(ctx, id, addr, keyID, witness)` and `ReplaceNodeWithKey(ctx, id, addr, keyID,
  acceptLoss)`: `Join` and `ReplaceNode` holding the operation to the key id the joining node printed at start-up
  (`DescribeNode` returns a running node's as `KeyID`), and, for a replace, the `accept_loss` member that replaces a
  member which held the only copy of some pairs. An empty key id sends no `key_id`. `Join` and `ReplaceNode` keep
  their signatures and their frames, byte for byte, and now call the new methods with an empty key id; a v1.2
  server's leader refuses what they send and says to use `--key-id`, which these two methods carry.
- `ring.Bucket.PushHeap(ctx, id, field, entryID, priority, element)` adds to a `heapStore` field (the driver could
  write five of the six store types). It queues on a `Batch` like `Push`. The entry id is 1 to 1024 bytes and
  the priority any `int64` but the lowest.
- `ring.Options.Fingerprints`: more pins beside `Fingerprint`; the server may present any of them. `trust.Policy`
  gains `Pins`, and a mismatch names the presented fingerprint, every pin and the fix. Nothing falls back to
  no check: a pin that matches nothing is refused before the password is sent, whatever else is set.
- `ring.Client.AlterDatabase` raises a database's replication factor (`alter database <db> { replication_factor: N }`,
  server with alter_database). It returns the factor in force before the change and how many of the slot copies
  the new factor asks for are already seeded; the server owns every rule and names the one a request breaks.
  `DescribeDatabase` returns the same progress in `CopiesReady` and `CopiesTotal`.

- Users and roles: `ring.Client.CreateUser`, `AlterUser`, `DropUser`, `GrantRole`, `RevokeRole`, `ShowUsers`
  and `DescribeUser`, with the types `UserGrant`, `UserChange`, `UserResult`, `UserInfo`, `UserList` and
  `UserDescription`. A password is turned into an Argon2id credential (64 MiB, 3 passes, 4 lanes, a fresh
  16-byte salt) inside your process and only the salt and the derived key are sent, never the password; the
  derived key and salt are zeroed in the credential and in the encoded request once the call returns (copies the connection layer and Argon2 make internally are not zeroed). A call takes `WithRequestID`, so a retried
  create is answered from the server's memory of the id. A retry derives the credential again with a fresh
  salt, so it has three outcomes: the server answers it from its memory of the request id; it refuses it by the
  drop fence (`CONFLICT`) when an account was dropped since; or, once the id has left the server's list of its
  last 256 request ids and nothing was dropped, it refuses it `USER_EXISTS` although the first attempt created the
  account, so a caller that sees `USER_EXISTS` after a timeout reads the user with `DescribeUser` before deciding. `PasswordMinLength` returns the shortest new
  password the server accepts, as it reported at login (0 when it reported none); the server cannot measure a
  password it never receives, so a caller checks the length itself. Works on a v1.1.x server and a v1.2 one.
- A create of a name that exists is refused with the new code `USER_EXISTS` (0x2B), which `ring.Error`
  carries like any other. The driver's code table, its text and the conventions table know it.
- New dependency: `golang.org/x/crypto` v0.59.0 (BSD-3-Clause; the newest release at least two weeks old), which
  takes `golang.org/x/sys` to v0.50.0. **The Go floor is now Go 1.26** (the module's `go` line was 1.23.0): v0.59.0
  requires it, and the older x/crypto releases the driver could have kept carry advisories in `ssh`, `ssh/agent` and
  `openpgp`, which the driver does not call but scanners list. `govulncheck ./...` reports nothing on Go 1.26.11;
  on 1.26.0 it lists standard-library findings fixed by a later 1.26 patch release, so build with the newest patch.
  `hoarddb-wire` keeps its own `go 1.23` line.

### Changed

- `Bucket.Push` on a `heapStore` field is now refused by the client, with `use PushHeap` in the message, before
  anything is sent; the server refused it with its own text before. `PushHeap` on any other store is refused the same way.
- An `Options.Insecure` dial now writes one `WARN` record (`TLS certificate verification disabled by an explicit
  insecure trust policy`) through `log/slog` per `Client`, at its first handshake; the redials of that Client write
  no more, so a server that accepts and drops cannot flood a log. v0.1.1 said nothing.
- `Options.Fingerprint` and `KnownServers` behave as in v0.1.1. A blank (not empty) `Fingerprint` is refused as
  malformed, as before; it is never skipped.

### Tests

- The shared vector corpus (`testdata/driver-vectors/v1.json`, 538 rows, written only by the server's
  generator) gains three rows for the new calls (a join with `key_id`, a replace with `accept_loss` and
  `key_id`, a push to a `heapStore`) and gains `ring admin: create_user of a name that exists`, the one ring refusal code that no row
  answered with (`USER_EXISTS`). The 23 user rows are replayed against the driver's own codec, and
  `testdata/driver-vectors/server-limits.json` holds the user limits (users, grants, salt, hash and the
  Argon2id window) the server wrote, so a changed server limit fails this module's tests.

### Fixed

- An error frame with a code the driver does not register now comes back as a `*ring.Error` with the numeric code
  and the server's own message, instead of "an error frame of N bytes that is not a ring error" (the text of
  `USER_EXISTS` was lost that way in the published wire v0.1.0). A malformed error frame is still refused. The
  Node.js and Python have no ring decoder and are unchanged.
- An error frame is never refused for its message text. The server builds messages from names and joined errors and
  does not check their bytes, so one can hold a newline, a tab, a name cut inside a character or a control character.
  The driver keeps the code and the detail (so `errors.Is(err, ring.ErrNotFound)` and `IsExpired` keep working, and one
  such answer no longer makes a whole RING_BATCH reply fail) and escapes the text
  for display: control characters other than newline and tab as `\xNN`, invalid UTF-8 bytes as `\xNN`, and format
  characters (Unicode category Cf, such as the right-to-left override U+202E, zero-width characters and the byte
  order mark) and U+2028 and U+2029 as `\uNNNN` (`\UNNNNNNNN` above U+FFFF), so a name in a message cannot reorder
  or hide the text around it; a newline and a tab stay, so a multi-line message stays readable. A frame with no message, a code outside
  0 to 65535, a widened or misordered member or a cut frame is still refused. A top-level `message` or `code`
  alone on a RING_REPLY is skipped like any unknown member; both together mark an error payload and are refused.
- A `RING_REPLY` that carries a top-level `cmd` (an admin reply handed to the reply decoder) is refused instead
  of its `cmd` being skipped as an unknown member, and a reply of nothing but one member from a newer server
  decodes as the empty reply, as `{}` does.
- `ring.Client.DescribeNode` works against a v1.1.1 and a newer server again: the reply's `password_key`,
  `key_id` and `cluster_identity` members are decoded and returned in `NodeDescription.PasswordKey`, `KeyID`
  and `ClusterIdentity` (v0.1.1 refused the whole reply as non-canonical).
- Replies from a newer server no longer fail: a top-level reply member this driver does not know is ignored
  when every member it does know is in its canonical layout. Members it knows are still checked strictly,
  and members inside nested documents are not yet covered. A reply with no member the driver knows is
  still refused.

- A `ring.Client` whose connection ended (idle timeout, node restart, network cut) is replaced: the next
  call dials again with the same options and login, with a jittered 10 ms to 1 s backoff between failed
  redials, and never sends the failed call again. A login the server rejects on a redial is final, and
  `Close` stops a redial in flight.
- A `ring.Client` call whose deadline passed while it waited to write no longer closes the connection.
- `Dial` past the server's per-source connection limit returns an error that wraps
  `ring.ErrTooManyConnections` and names `HOARDDB_TCP_MAX_CONNS_PER_IP` and the fix (share one `Client`,
  or raise the cap), instead of an unreadable error frame.

## v0.1.0

The first tagged version, pre-release. Package `ring` speaks the ring protocol of a hoardDB v1.1
server. The root package speaks the opcodes of the server's earlier single-store engine: a v1.1.0
server still answers them, from a separate store on one node (see the README, "Two packages"). The
entries below that mention a cluster, copies of a bucket or a replication factor in the root package
describe that earlier engine's replicated mode, which a v1.1.0 server refuses to start in.

### Tests

- Conformance leg 8 now runs the dropped-user case against a real server
  (`TestDroppedUserLosesItsConnections`). The harness creates the second user with the
  `hoarddb` CLI (`HOARDDB_CLI_BIN`), drops
  it, and checks that the server closed its pooled connections and that the next call reports the refusal. The
  driver is unchanged.

### Changed

- Error messages of package `ring` begin `ring: ` instead of `ringclient: `, the name of the server-side package
  this client was copied from. Code that strips the prefix before printing a message has to strip the new one;
  `errors.Is`, the error codes and every request and reply payload are unchanged.
- `ring.Options.KnownServers` compares `Options.Addr` in the canonical form the hoardDB command line tool
  writes, so a line recorded for `db.internal:7433` is found when the program spells the same server
  `DB.internal:7433` or `db.internal.:7433` (and a hand-written line in another case is found too), and a
  line for `[2001:DB8:0:0:1:0:0:1]:7433` is found for `[2001:db8::1:0:0:1]:7433`. The lookup lowercases a
  host name and removes one trailing dot, writes an IPv4 address in dotted decimal, compresses an IPv6
  address in brackets, and writes the port (7433 when the address has none) without leading zeros. It never
  resolves a name and never treats a name as equal to an IP address, so a line for one server cannot vouch
  for another. The store's own writer records the canonical form as well, and a form the tool refuses is
  skipped or misses the lookup rather than being recorded under another server.
- The AUTH login of package `ring` names the client `hoarddb-go` instead of `ringclient`, so a server log
  tells a request from this driver apart from one the server's own ring client sent. No request or reply payload
  changes.
- A string document id sent by package `ring` must be valid UTF-8 and take at most 1024 bytes encoded (each zero
  byte takes two). An id that is not is refused before anything is sent, with the fix in the message. The client
  this package was copied from sent any bytes and left the refusal to the server. Two more differences from that
  client: a request over the 32 MiB frame limit is refused before it is sent and the connection stays open, and
  `ring.Options.Fingerprint` takes one `SHA256:<64 hex characters>` value (the `host=fingerprint` form is refused).
- `hoarddbwire.OpRingList` to `OpRingBatch` take their numbers from `github.com/hoarddb/hoarddb-wire`, the module
  the server reads them from too. The numbers are unchanged. `hoarddbwire.OpRingGetMany` (`0xE1`,
  `RING_GET_MANY`) is new.
- The module now requires `github.com/hoarddb/hoarddb-wire` (Apache-2.0), the ring request and reply codecs, and
  `github.com/hoarddb/hoarddb-bson` v0.7.4. `scripts/compliance-check.sh --only deps` allows both and nothing else.
- A ring refusal with code `0x12` to `0x2C` is no longer folded into `ErrInternal`: it keeps its own class, so
  `errors.Is(err, ErrNotOwner)` and the other ring sentinels tell the refusals apart. Codes `0x19` and `0x1A`
  (node-to-node only), `0x0B` and any code above `0x2C` still fold into `ErrInternal`.
- The driver's BSON codec is now `github.com/hoarddb/hoarddb-bson` v0.7.0 (Apache-2.0), imported only in
  `internal/codec`; the previous third-party BSON module is no longer in the module graph. No exported function,
  wire payload or driver vector changes; `hoarddbwire.Document` and `hoarddbwire.Value` remain aliases, now of
  hoarddb-bson's `bson.Raw` and `bson.RawValue` instead of the previous module's, and the `go` line stays 1.23. The module requires the public
  `hoarddb-bson`; no token is needed.
- `ErrClaimEntryTooLarge` no longer has a code of its own: the error's `Code` is the wire's `CodeInvalidArgument`
  and `errors.Is(err, ErrClaimEntryTooLarge)` still tells the hard-cap refusal apart. `CodeClaimEntryTooLarge` is
  removed.
- Connection-string parse errors no longer repeat the connection string. They say what is wrong (for example
  "the port in the connection string is not a number") without quoting the text, and a connection string with an
  `@` after its first `/` or `?` is refused with the fix: percent-encode `/` and `?` in the user name and password.
  Query names and values, host text, ports and the scheme are not repeated either (a name from the accepted or
  refused parameter sets is still named), and a string with more than one `@` before its query is refused the same
  way. `Client`, `uri.URI`, `auth.Session` and `auth.Config` hide their credentials under every `fmt` verb.

### Removed

- `hoarddbwire` no longer holds a second copy of the ring codecs. `github.com/hoarddb/hoarddb-wire` reads and
  writes every ring request and reply but the topology, and package `ring` uses it. Removed from `hoarddbwire`,
  with no replacement there:
  - the keyed request: `RingKeyedRequest`, `DecodeRingKeyedBody`, `RingHeader`, `RingClass` and its classes
    (`RingInsert`, `RingUpsert`, `RingUpdate`, `RingDelete`, `RingStoreVerb`, `RingClaim`, `RingAck`, `RingRelease`,
    `RingExtend`, `RingGet`, `RingGetFields`, `RingStoreGet`, `RingStoreList`, `RingStoreCount`, `RingPeek`,
    `RingLeaseGet`), `RingField`, `RingFieldUpdate`, `RingUpdateCode` and the `RingUpdate...` codes, `RingGuardTerm`,
    `MaxRingGuardTerms`, `RingReturn` and its three values, `RingVerb` and its four values, `EncodeRingEnvelope`,
    `RingPushArg`, `RingHeapPushArg`, `RingPopArg`, `RingPutArg`, `RingTakeArg`, `RingHeapTakeArg`;
  - the reply: `RingReply`, `DecodeRingReply`, `RingPosition`, `ParseRingPosition`, `WriteAppliedDegraded`;
  - the batch: `RingBatchRequest`, `MaxRingBatchOperations`, `RingBatchReply`, `RingBatchAnswer`,
    `RingBatchAnswerBytes`, `RingBatchAnswers`, `DecodeRingBatchReply`;
  - the list and the count: `RingListRequest`, `RingCountRequest`, `RingEntry`, `DecodeRingEntries`;
  - the prologue and the redirect: `RingPrologue`, `RingPrologueLen`, `DecodeRingPrologue`, `RingRedirect`,
    `RingRedirectKind` and its three values, `RedirectFor`, `ErrorDetail.Usable`.

  `hoarddbwire.RequestFor` and `ResponseFor` no longer know `OpRingList`, `OpRingCount`, `OpRingKeyed` and
  `OpRingBatch`; the opcode numbers stay. What stays for the ring: `EncodeStringID` and `DecodeStringID`,
  `RingSlot`, the topology request and reply (`RingTopologyRequest`, `DecodeRingTopology`, `RingTopology`,
  `RingMember`, `RingSlotTable`), `ErrRingRequest` and `ErrRingReply`.
- The root package's ring router is removed. It was unexported and no exported function reached it, so no call
  changes: `Client.PoolStats` counted the router's per-member pools, which were always empty. Use package `ring`
  to send ring requests.

### Added

- Package `ring` has handles that keep data with what it describes. `Bucket.Entity(id)` is one document and
  `Entity.Store(field)` is one of that document's own stores; `Bucket.Field(id, field)` is both in one call.
  `client.Bucket("app", "User").Entity("ada").Store("Purchases").Push(ctx, purchase)` sends the request
  `Bucket.Push(ctx, "ada", "Purchases", purchase)` sends, and so on for every method: an `Entity` has `Get`,
  `GetFields`, `GetExpanded`, `Insert`, `Upsert`, `Update` and `Delete`; a `Store` has `Push`, `Put`, `Inc`,
  `IncAfter`, `Pop`, `PopN`, `Take`, `Peek`, `PeekKeyed`, `Nearest`, `Claim`, `Ack`, `Release`, `Extend`,
  `LeaseGet`, `Aggregate`, `Sum`, `SumBy` and `CountBy`, and `Get`, `List`, `ListExpanded`, `Count` and
  `Describe` for `Bucket.StoreGet`, `StoreList`, `StoreListExpanded`, `StoreCount` and `DescribeStore`. A handle
  sends nothing until a method is called. The flat `Bucket` methods are unchanged.

- `ring.Options.KnownServers` and `ring.Options.NoResend`. `KnownServers` is the path of a known-servers file
  (the one the hoardDB command line tool writes at `~/.hoarddb/known_servers`): `ring.Dial` connects only when the
  file records the address with the key the server presents, never asks and never adds a line; a server that is
  not recorded, or is recorded with another key, is refused before the password is sent and the error says how to
  fix it. `Fingerprint` decides when both are set, and `KnownServers` is used rather than `Insecure`. `NoResend`
  turns off the three stale-header resends: a keyed request, a batch or the moved keys of a get-many refused
  because the cached bucket header is stale (the schema moved, or the bucket was dropped and created again) are
  each sent at most once. A call can still send the DESCRIBE that learns a header, and a keyed call whose header
  predates an alter relearns it once before its one keyed frame. The refusal is returned as it came and the next
  call on that bucket describes it again. It is for benchmarks; the default is unchanged.
- The header cache of a `ring.Client` is split over 16 locks, and its key no longer allocates on a lookup. A cached
  bucket costs heap memory only: no descriptor, goroutine or timer (`TestCachedDescribesCostBytesPerBucket`).
- `ring.Client.Leave`, `RemoveNode` and `ReplaceNode`: the three membership commands the package did not have.
  `Leave(ctx, id)` starts the orderly departure of a member, `RemoveNode(ctx, id)` removes a member that is down or
  dead, and `ReplaceNode(ctx, id, addr)` puts the machine at `addr` in that member's place. Each returns the
  `MembershipResult` that `Join` and `Promote` return. The bytes sent are those of the driver vectors
  `ring admin: leave`, `ring admin: remove_node` and `ring admin: replace_node`.
- Package `ring` (`github.com/hoarddb/hoarddb-go/ring`), the client for a ring cluster: `ring.Dial` returns a
  `Client` that pipelines requests on one connection, and a `Bucket` has the document calls (`Insert`, `Upsert`,
  `Update`, `Delete`, `Get`, `GetFields`, `GetMany`, `List`, `Count`), the store calls of a document's own
  stores (`Push`, `Put`, `Inc`, `Pop`, `Take`, `Peek`, `StoreGet`, `StoreList`, `StoreCount`, `Nearest`), leases
  (`Claim`, `Ack`, `Release`, `Extend`), aggregates, batches of up to 255 writes, the topology and the admin
  calls. Its documents and values are hoarddb-bson types and its error codes are hoarddb-wire's.
- One constant, one name and one sentinel for each ring error code `0x12` to `0x2C`: `CodeNotOwner` and
  `ErrNotOwner`, `CodeStaleEpoch` and `ErrStaleEpoch`, through `CodeClaimPending` and `ErrClaimPending`. A ring
  refusal that names the node owning the slot sets `Error.Owner` and `Error.OwnerAddr`; both are empty when the
  server named none.
- `Database.AlterBucket(ctx, name, AlterBucketOptions{ReplicationFactor: n})` changes how many copies
  of a bucket a cluster keeps (`ALTER_BUCKET`, `0x8E`), and returns an `AlterBucketResult` with the
  server's `Message`, the new and previous factor, and the members `Pending` a copy or `Releasing` one.
  It needs the `bucket_rf` capability (`ErrUnsupportedByServer`, nothing sent, without it) and a factor
  of at least 1. A refusal an operator must act on is `ErrInvalidArgument` with the server's sentence
  and is sent once; a refusal a retry clears is `ErrUnavailable` with `OutcomeNotApplied`, and the
  driver backs off and resends it until the caller's deadline. The vectors carry the eight `alter bucket`
  rows; `examples/alter` is the runnable example.
- `ListBuckets`, `Bucket.Info` and `Bucket.Stats` report the bucket owner's view of its copies in an embedded
  `BucketCopies`: `InSync`, `State`, `NotInSync` and `PendingCopies` (`PendingCopy{Node, Since}`), zero from a
  server that sends none. The wire layer decodes `nodes`, `previous_owner` and `pending_copy` of a stats answer too.
- `ErrBatchTooLarge` and `CodeBatchTooLarge` cover wire code `0x11` (`BATCH_TOO_LARGE`), a
  batch put over the largest batch the store commits atomically. The server's sentence is passed
  through verbatim and `Error.Outcome` carries the stamp it gave (`OutcomeNotApplied` on a
  standalone node, `OutcomeUnknown` from a cluster owner). A batch put still halves a
  `not_applied` refusal and resends the halves itself, as it did on the old in-band refusal; an
  `unknown` one is never split or resent and reaches the caller, who reads it back first. The
  connection is kept.

- `Database.Open(ctx, name)` returns the `*Bucket` after confirming it exists (one `Stats` round trip),
  with its store type available as `Bucket.Type()`; a missing bucket or database is `ErrNotFound`.
  `Database.CreateBucket` handles carry their type too, and a handle from `Database.Bucket` has an empty
  `Type()` because it does no I/O. Matches the Node driver's `database.open(name)`.
- `Bucket.Drop(ctx)` drops the bucket, the same as `Database.DropBucket(ctx, name)`; a missing bucket is
  `ErrNotFound`. Matches the Node driver's `bucket.drop()`.
- `Bucket.FindOne(ctx, filter, opts ...FindOption) (Document, error)` returns the first document that
  matches, for parity with the Node driver's `findOne`. It sends one SCAN with limit 1 and takes the
  options of `Find` (`Limit` and `PageSize` are overridden). A miss, or a bucket that is not there,
  is an error matching `ErrNotFound`; a document whose field holds null is found.

### Breaking

- A verb that returns a list answers an empty list and a nil error when nothing is there, and no
  longer returns `ErrEmpty`: `Bucket.Pop`, `Bucket.Peek`, `FieldStore.Pop` and `FieldStore.Peek`
  return a zero-length `[]Document`, and `Bucket.Claim` returns a `Claimed` with no `Items`
  (`Returned` above 0 still means expired leases went back and the caller claims again at once).
  This matches `DeadList` and the other hoardDB drivers.
- A one-value read that finds nothing returns an error matching `ErrNotFound`: `Get` of a missing
  key, a field `Get` of a missing element, and `Bucket.First` and `Bucket.Last` of an empty btree
  (these two were `ErrEmpty`).
- `ErrEmpty` and `CodeEmpty` are removed. No verb distinguishes "empty" from "not found" any more.
  `Consume` still backs off on an empty queue; it reads the empty `Claimed` instead of an error.

Migration:

```go
// before
docs, err := bucket.Pop(ctx)
if errors.Is(err, hoarddb.ErrEmpty) { /* drained */ }

// after
docs, err := bucket.Pop(ctx)
if err != nil { /* a real failure */ }
if len(docs) == 0 { /* drained */ }
```

`if errors.Is(err, hoarddb.ErrEmpty)` around `First` or `Last` becomes
`errors.Is(err, hoarddb.ErrNotFound)`.
