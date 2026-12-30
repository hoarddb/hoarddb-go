# Operations

<!-- handbook-sync: this file exists in two trees, the server tree's `clients/handbook` and the Go driver tree's. What it says about the corpus, the codec and the server's refusal texts is the same in both and is changed in both. What it says about a client names the Go client of its own tree (the server tree's `hoardDB/ringclient`, the Go client of this repository); that wording differs on purpose. -->

What you can ask a hoardDB server, and what comes back. Language-neutral; binds every driver. The
bytes of each request and reply are in `wire.md` section 10, and the vectors win where they disagree.
This page says what each operation means.

## 1. The model

- A **database** is a namespace of buckets. A **bucket** declares fields. A field is a **scalar** (a
  string, an int, a datetime and so on) or a **store** of one of the six types: `fifoStore`,
  `lifoStore`, `hashStore`, `btreeStore`, `heapStore` or `blobStore`.
- A bucket holds **documents**, one per `_id_`. Every document carries its own copy of each store field:
  if bucket `User` declares `Purchases fifoStore`, every user has a queue of purchases of their own.
  The developer picks the store type of each field; the server never chooses it.
- A bucket has **no store type of its own**. `insert` and `upsert` set a document's scalar fields and
  nothing else. A store is written and read through its document and its field name.
- A request names a bucket by **id**, not by name. A driver learns the id, the field ids and the
  declaration versions from `describe_bucket` or `create_bucket` and sends them in the keyed header
  (`wire.md` section 10.3). When the declaration has changed, the server refuses with
  `SCHEMA_NOT_CURRENT`; the driver re-reads the declaration and sends the request again under the same
  request ID.
- A bucket has **no index**: `RING_LIST` with a `filter` reads every document of the bucket.

## 2. Databases and buckets (`RING_ADMIN`)

One BSON command document `{cmd, ...}`; not a read. Per-command bytes: `wire.md` section 10.1 and the
vector rows `ring admin: ...`.

| `cmd` | What it does |
|---|---|
| `create_database` | `name`, `rf?` (replication factor, absent means 1), `storage?` (`disk` or `memory`; any other value is refused), `durability?` (`durable` or `buffered`; absent means durable). A database that exists is `CONFLICT`. `rf` above 1 is `RF_UNSUPPORTED` while the cluster cannot hold that many copies. `storage: memory` and `durability: buffered` each keep one copy and are refused with `rf` above 1; together they are refused |
| `create_bucket` | `database`, `name`, `fields[{name, type}]`. Repeating the same create answers with the existing bucket and creates nothing; the same name with other fields is `BUCKET_EXISTS`; a name beginning with `_` is `RESERVED_NAME`. The answer carries the bucket id and the field table the keyed header needs. A field may carry `index`, `"indexed"` or `"unique"`, and `indexes` declares ordered indexes, `{name, components[{field, desc}]}` (row `ring admin: create a bucket with indexes`) |
| `describe_bucket` | the declaration in force: bucket id, state, declaration version, field table |
| `show_buckets` | one page of a database's buckets (`limit?`, `cursor?`); `more` and `cursor` say whether and where to continue |
| `show_databases` | one page of the databases the session may see; there is no bucket count per database |
| `describe_database` | name, id, replication factor, storage, `copies_ready` of `copies_total` slot copies holding their committed seed bit (equal once nothing is being copied, with `copies_ready` left out while it is 0), `copies_retiring` (dropped slot copies that are not deleted yet, not part of `copies_total`; left out when there are none), and one page of buckets |
| `alter_bucket` | adds or drops fields; a store's type never changes. `add_index[{field, unique}]` indexes a declared field, built in the background, `indexes` adds an ordered index, and `drop_indexes` names what stops being indexed (row `ring admin: alter the indexes of a bucket`). To change a store's type, add a new field, copy, and drop the old one |
| `drop_bucket` | the bucket is `dropping` at once and its documents are removed in the background; `BUCKET_DROPPING` until the name is free again. It asks for no prompt, but the request must carry `confirm`, the bucket's name typed again: the server refuses a drop whose `confirm` is missing or is not the name byte for byte (`INVALID_ARGUMENT`, nothing dropped). A node older than the build that added `confirm` answers its generic layout refusal and drops nothing |
| `drop_database` | removes the database and every bucket in it (`database`, `confirm`). `confirm` is the database's name typed again, under the rule `drop_bucket` has. It answers once the drop is committed: the name is free at once, and the documents are deleted in the background. No user, grant or login changes: `grants_kept` and `logins_kept` count the grants that still name the database and the users that hold them, and a new database of that name takes them on. A database that is not there is `NOT_FOUND`; a bucket altered or dropped while the drop was being committed is `CONFLICT`, nothing dropped. Never repeat it without looking: after an unknown outcome run `show_databases`, because a repeat could drop a new database of that name. Needs the db-manager role on the database |
| `create_global_index` | `database`, `name`, `kinds[{bucket, fields, desc?}]`: declares a global index over 1 to 8 buckets. See "Global indexes" below |
| `describe_global_index` | `database`, `name`: the index's state (`building`, `ready` or `dropping`), its buckets with their components, and for the node that answered, how many index operations it still has to deliver |
| `show_indexes` | one page of a database's global indexes (`limit?`, `cursor?`): each index's name, state and buckets |
| `check_global_index` | `database`, `name`, `cursor?`: reads the documents of the index's buckets and writes the entries that are missing; `documents` and `recreated` count this call, and `more` with a `cursor` asks for another. See "Global indexes" below |
| `drop_global_index` | `database`, `name`, `confirm` (the index's name again): removes the index and its entries; the documents are not touched. A drop that stops partway leaves the index in state `dropping`, which only the same `drop_global_index` again ends |
| `alter_database` | raises or lowers a database's replication factor (`database`, `rf`) and answers at once, or, with `durability: durable` in place of `rf`, makes a buffered database durable and answers (`durability`, `synced_nodes`) only after every member's log is on disk, needing the db-manager role on the database (a writer is refused), not the cluster administrator role; the new copies of a raise are made in the background, and `describe_database` reports `copies_ready` of `copies_total`. A lowering needs cluster version 9 and answers `was_rf` above `rf`; the copies it drops are deleted in the background once the remaining copies hold everything they held. It is also refused while a copy of the database is still being made or deleted, or while a dead member still holds copies of it. Either change is refused while a member is down or leaving, while a joining member holds pairs of a database at replication factor 2 or more (a joiner that holds none does not block it), and while an earlier raise is still being copied. Sent to any member: a follower relays it to the leader, whose state machine checks it again against the state it holds. Needs the cluster administrator role |
| `sync_database` | makes every write acknowledged to the database before the request durable on every member (`database`), and answers `database_id` and `synced_nodes`. One fsync per member, however many databases it holds. Accepted on a durable database. Refused UNAVAILABLE when a member does not confirm (the node you asked waits up to 30 s for each one) or its log failed an fsync; nothing was lost by asking, so ask again unless the text says the log failed, which lasts until that member restarts. Needs write access to the database (the writer role), so a loader can run it |
| `describe_node` | the node that answers: id, version, uptime, member state, cluster size, voters, epoch, leader, default replication factor, serving, state range, refused peers, then (each left out when the node has none) `key_id` (the key id the node prints at start-up), `cluster_identity`, `cluster_version`, `password_key` (`held`, `fetching`, `none_yet` or `witness`), `catch_up` (a document `{pairs_behind, held, seeding, checked}`: how many pairs this node copies are not yet proven current with their owners, how many pairs it owns are held until it has caught up to their copies, how many are still being copied to it, and whether it has looked at its copies since it started; while any count is above 0 or `checked` is false, stopping another node can lose a write acknowledged `applied_degraded`), `at_rest` (`sealed` or `off`: whether the node that answers encrypts its store, log and cluster state on disk; absent means the server did not say), while pairs this node owns wait for a member that is down (members beside `catch_up`, not inside it; `catch_up.held` counts these pairs too) `waiting` (how many), `waiting_for` (that member's id), `waiting_left_ms` (how long until they open without it) and, when they wait for more than one member, `waiting_members` (an array of `{member, pairs, left_ms}`; `waiting_for` and `waiting_left_ms` then describe the one whose time runs out first), and the host's CPU, load and memory |
| `alter_cluster` | sets the cluster setting `stale_reads` (`set: {stale_reads: <bool>}`) for every member: while it is on, a ready copy answers every read by id. Needs the cluster-manager role on every database |
| `dump_open`, `dump_keepalive`, `dump_close` | hold one snapshot per node, so a client can read whole databases as they were at one moment of each node (`wire.md` section 10.1). A read whose snapshot ended is `SNAPSHOT_ENDED`. Needs cluster version 8 |
| `seeding_status`, `seeding_retry`, `seeding_forget` | the slots a node is copying, and the operator commands on them |
| `upgrade_status`, `finalize` | what every member can run, and moving the cluster to a version every member can run (`finalize` takes `to`, 1 to 255; it cannot be undone and needs the root role) |
| `join_token`, `promote`, `leave`, `remove_node`, `replace_node` | cluster membership; they need the cluster administrator role. `join_token` makes, lists or revokes the token a new node is started with. `join`, and a `replace_node` with an address or a key id, are refused from cluster version 11: a node joins with a token. `remove_node` takes out a member that is down or dead; `remove_node` and `replace_node` take `accept_loss`, which accepts the loss of the pairs only that member held |
| `create_user`, `alter_user`, `drop_user`, `grant_role`, `revoke_role`, `show_users`, `describe_user` | user administration (`auth.md` sections 6 and 7) |

- A **type word** is exact: the scalar words `string int32 int double decimal number bool datetime
  bsontimestamp binary vector uuid objectid object array regex null any`, or one of the six store words. A
  synonym is refused and the refusal names the word that works.
- **`vector` takes a dimension:** `vector(n)`, `n` from 1 to 4096 in decimal with no sign, no leading zero
  and no space, or the bare word for any length. A `vector` field takes a binary of subtype `0x00` holding
  little-endian float32 values: exactly `n` of them when the field declares it, 1 to 4096 otherwise, every
  value finite. Anything else is `FIELD_TYPE`, and `inc`, `mul`, `push` and `addToSet` are refused on the
  field. The word needs cluster version 9. The rows a driver holds its own check to are
  `testdata/driver-vectors/vector-type.json`.
- A database name or a bucket name is 1 to 255 bytes of valid UTF-8, and is not `.` or `..` and holds no
  `/`, `\` or NUL byte; a longer one is refused before anything is written. A field name is 1 to 255
  bytes of UTF-8 with no control character.
- **Memory and buffered databases.** `storage: memory` keeps one copy in the node's volatile store: its
  documents and store elements are lost on restart (the database and its buckets stay, empty), every
  memory database on a node shares `storage.memory_cap_mb` (`HOARDDB_MEMORY_CAP_MB`), and a growing
  write over the cap is refused `UNAVAILABLE` naming the setting. Storage is fixed at create and
  cannot be altered. `durability: buffered` answers a write before its log entry is fsynced; a power
  loss or kernel crash can lose the most recent acknowledged writes (a suffix, never one in the
  middle), and `alter database <db> { durability: durable }` or `sync_database` ends it.
- A scalar's declared type is **checked on write**: an insert, an upsert, or the `set`, `min` and
  `max` of an update whose value does not fit the declared type is refused, and nothing is written.
  The code is `FIELD_TYPE`, or `INVALID_ARGUMENT` for a value written to the bucket's expire field by
  an insert, an upsert or a `set`. `null` and a missing field are accepted. A whole number fits `int`,
  `int32` (within 32 bits), `double` (up to 2^53) and `number`; a double never fits an integer field.
  `decimal` takes a decimal only and `uuid` a 16-byte subtype-4 binary. `array` and `object` check the
  kind only. The server also refuses a field name the bucket does not declare.
- **`inc`, `mul`, `push` and `addToSet` are checked too**, whether or not the document holds the field
  yet. `inc` and `mul` need a field declared `int`, `int32`, `double`, `number` or `any`, and an amount
  the declared type takes: a double on an `int` field is refused. `push` and `addToSet` need a field
  declared `array` or `any`. Anything else is `FIELD_TYPE`, and nothing is written. One case is not
  checked: when the amount fits but the sum or product is too large for the type, the larger number is
  stored, so an `inc` that takes an `int32` field past 2147483647 leaves a 64-bit integer.

## 3. Documents (`RING_KEYED`)

| Verb | Class | What it does |
|---|---|---|
| insert | `0x01` | writes a new document's scalar fields. An `_id_` the bucket holds is `DOCUMENT_EXISTS`, and the held document is left as it was. The server mints an `_id_` when the caller sends none, and the reply carries it as `id` |
| upsert | `0x03` | replaces the scalar fields of the document under its `_id_`, or creates it. It keeps the document's stores. Safe to repeat |
| update | `0x02` | changes scalar fields of one existing document by operator, all or nothing |
| delete | `0x04` | removes the document and its stores |
| get | `0x81` | the document's scalar fields. A miss is `found: false` |
| get fields | `0x89` | the same with only the named scalar fields (1 to 64 names) |

- **An insert whose answer was lost** may have been stored. Resend it under the same request ID (section
  7), or send it as `upsert`; a new insert would answer `DOCUMENT_EXISTS` if the first landed.
- **update operators:** `set`, `unset` (a list of names), `inc`, `mul`, `min`, `max`, `push`, `addToSet`
  and `rename`. The modifiers of `push` and `addToSet` (such as `$each`) are refused by name. A field is
  named by at most one operator. An update of a missing document is `NOT_FOUND`.
- **Guard and return.** An `update` or `delete` may carry a guard, a list of field equalities (1 to 16
  terms, declared scalar fields only). When one differs, nothing is written; the reply is a success with
  `write_outcome: not_applied`, `reason: guard` and the current document. A return mode (`after` or
  `before`) asks for the document back in `document`; `after` on a delete is `INVALID_ARGUMENT`. Insert
  and upsert refuse both.
- **Expiry.** A bucket created with `expire at <Field>` hides a document whose datetime field is at or
  before now: a `get` of it is `NOT_FOUND` with `detail.expired: true` (`errors.md` section 5). Only
  `fifoStore` and `lifoStore` elements expire. The expiry instant is the caller's; the server never
  computes it.
- **Document limit:** a document may hold at most 16 MiB less 64 KiB (16,711,680 bytes). A write that
  carries more values, or an update or upsert that would leave a document over that bound, is refused
  `INVALID_ARGUMENT` and nothing is changed; a write that does not grow a document is not refused
  (`wire.md` section 9). Keep content larger than that outside the document.

### Many documents

| Operation | Opcode | What it does |
|---|---|---|
| batch | `RING_BATCH` | 1 to 255 writes, to any buckets, in one request. The nine write classes only |
| get many | `RING_GET_MANY` | 1 to 255 `get` or `get fields` reads in one request; a miss is `found: false`; no snapshot, no atomicity |
| list | `RING_LIST` | one page of a bucket's documents, optionally filtered by scalar-field equality and projected with `fields`. It reads **every** document of the bucket: O(documents). Page with `cursor` while `more` is true (100 documents by default, at most 10,000, and at most 16 MiB). A cursor is not a snapshot. With `sort` it is a sorted list, below |
| count | `RING_COUNT` | how many documents a bucket holds, or how many match a `filter`: the whole bucket's count, through any member |

**A sorted list.** `sort` orders a list by 1 to 4 declared scalar fields or `_id_`, each ascending or
descending; documents equal on all of them follow their ids, ascending.

- **Whole bucket.** The asked member reads from every owner, so the page is the same through any member.
  An owner that does not answer fails the call and is named; no partial page is returned.
- **Cost.** Every page reads every document of the bucket, on every owner: the cost of a `count`, once per
  page. No index is used. `scanned` in the reply is the number of documents read. Use it for the first pages
  of an ordered question, not to read a large bucket to the end.
- **Limit.** 100 documents by default and at most 1,000, because each owner holds that many candidates.
- **Order.** Numbers compare by value across int32, int64 and double; strings compare as UTF-8 bytes, with no
  case folding. Only the first 1,024 bytes of a value's encoded sort key are compared. A null or missing value
  comes before every value ascending and after every value descending, and is never left out. A value with no
  order (a decimal, NaN, an infinity) refuses the list and names the document.
- **Cursor.** It continues the sort it was issued for: send the same `sort`, `filter` and `fields` with it. A
  cursor of another sort, or of a list with no sort, is refused. It is a position, not a snapshot: a document
  whose sort value changes between two pages can appear on both or on neither.
- **Not taken with it:** `expand` and `snapshot`. It needs cluster version 9.

**Global indexes.** A global index finds documents by a field that is not the id, across every node and
across up to 8 buckets. `create_global_index` names the buckets and, for each, 1 to 4 scalar fields in
order (the components). Every bucket names the same number of components, with the same type and the same
direction at each position.

- The first component is the value a read asks for: a read by the index gives it as an equality in
  `filter`. The components after it give the order of the page; `desc` lists the ones that sort descending.
- The buckets may hold documents when the index is created: `create_global_index` indexes them before it
  answers. Over a large database it may answer `UNAVAILABLE` with "is still building" and how far it is;
  send the same command again to the same node and it goes on from there. No read uses the index until
  the command has answered without an error.
- The database must be on disk and durable. A bucket can be in at most 16 global indexes.
- A write to a bucket in a global index answers with `index`: `applied` when its index entries were
  written before the answer, `pending` when they are still being delivered. A `pending` write is stored;
  a read by the index may not return it yet, and the entries follow without a resend.
- **list by an index:** `RING_LIST` with `by: <index name>` and `filter: {<first component>: <value>}`.
  The filter may also give equalities on the next components, in order, and `range` bounds the component
  after the last equality (`from`, `to`, each inclusive, or `prefix` on a string). `reverse: true` reads the page backwards.
  `bucket` names one bucket of the index; an empty `bucket` reads all of them, and the reply's `kinds`
  names the bucket of each document. Not taken with it: `sort`, `local`, `expand` and `snapshot`. A bucket's
  own ordered index is read with the same `by`; the two kinds of index never share a name.
- **count by an index:** `RING_COUNT` with the same `by`, `filter` and `range`. The count is exact. A
  count that would read more than `query.global_index_count_max_entries` entries (100,000 by default) is
  `RESULT_TOO_LARGE`: narrow the filter with the next component.
- A cursor continues the read it was issued for: send the same `by`, `filter`, `range` and `reverse`
  with it.
- An index in state `building` is refused for reads; `describe_global_index` shows the state.
- An index in state `dropping` had a drop that did not finish. Reads by it and `create_global_index` under its
  name answer `BUCKET_DROPPING`; send the same `drop_global_index` again, then create the index again if it is
  still wanted.
- **check and repair:** `check_global_index` is for an index that misses documents it should hold, which can
  happen after a disk was lost or damaged; a restart or a failover never needs it. The index stays in use
  while it runs. One call works for about 20 seconds: while the reply says `more`, send the command again with
  its `cursor`, to any node, and add up `documents` and `recreated`. An entry of a recent write that was still
  being delivered counts as recreated, so a small number under writes is not damage. It writes one entry per
  document, as the build did, and needs the role that creates an index. Sending a call again is safe; the second
  answer does not count what the first already recreated. An index in state `building` is `UNAVAILABLE`: run its
  `create_global_index` again. A cursor of another index, or of one dropped and created again, is `INVALID_ARGUMENT`.
- All of it needs cluster version 9.

A batch is **not a transaction**: each write is applied or refused on its own, a refused write does not
stop the others, and writes to one document apply in the order sent. Retry is the whole frame under the
same request ID: the writes that were applied answer `deduped`, for as long as they are inside the
server's dedupe window (`replication.dedupe_window`). A driver refuses a 256th operation before sending or cuts a larger batch
into frames of 255 (`wire.md` section 10.8).

## 4. Stores

A store verb names the document and the field. Which verbs each store answers:

| Store | Verbs |
|---|---|
| `fifoStore`, `lifoStore` | `push`, `pop`, `peek`, `list`, `count`, `claim`, `ack`, `release`, `extend`, `lease_get` |
| `hashStore`, `btreeStore` | `put`, `get`, `take`, `inc`, `list`, `count` |
| `heapStore` | `push`, `pop`, `take` (by entry id), `peek`, `list`, `count`, `get` |
| `blobStore` | `count` |

The verbs that change a store are class `0x05` `STORE_VERB` with `verb` 1 push, 2 pop, 3 take, 4 put,
5 inc, 6 push many and 7 put many (`wire.md` section 10.3); the reads are classes `0x82` peek, `0x83`
store list, `0x84` store count and `0x88` store get. Verbs 6 and 7 write 1 to 1,000 elements of one
store field of one document, all or none, with one position and one write acknowledgement: `push many`
names a `fifoStore`, `lifoStore` or `heapStore`, and `put many` a `hashStore` or `btreeStore`; a key or
pair named twice in one list is refused. A verb a store does not answer is `INVALID_ARGUMENT`, and the
message says what the store takes. A document that does not exist, or an undeclared field, is
`NOT_FOUND`.

A read that merges the newest elements of many documents' stores does not exist: it is one request per
store.

- **peek** takes a count of 1 to 100 and answers the elements a run of pops would return, removing
  nothing. **list** pages a store in engine order, 1 to 1000 elements a page (default 100); `more` and
  `cursor` continue it. **count** answers `count`.
- **pop** removes the next elements and returns them in the answer, and the answer is the only copy. If
  the connection drops before the answer arrives, `peek` to see what is left, and do not pop again to
  look for them: a pop takes the next elements. For a `fifoStore` or `lifoStore`, use `claim` and `ack`.
- **take** removes one element of a hash or btree store by key and returns it; a key that is not there is
  `found: false`.
- **inc** adds to the numbers of the element under a key, creating it when absent, in one step at the
  owner. A retry with the same request ID is safe only while the server still remembers that ID; after
  that it adds again, so read the element first.
- **store get** reads one element of a hash, btree or heap store by key (1 to 1024 bytes). A fifo, lifo
  or blob field is `INVALID_ARGUMENT`.

### Leases

`claim` leases up to 100 messages (a count above 100 is clamped to 100; the Go client accepts 1 to 65535) of a `fifoStore` or `lifoStore` without
removing them. The reply carries `lease`, a 16-byte lease ID, and the `elements`. A claim of an empty
store answers an all-zero lease and no elements.

- `ack` removes the leased messages for good. `release` puts them back at once. `extend` moves the
  deadline. A lease lasts 30 seconds: a claim carries no lease length. `extend` names the new length,
  1 second to 1 hour from now.
- When a lease ends without an `ack`, the next `claim` on the queue can take its messages again. Until
  then `count`, `list`, `peek` and `pop` do not see them, so look for work with `claim`. An `ack`,
  `release` or `extend` of any lease on the queue also puts them back. A message delivered 5 times
  without an `ack` leaves the queue, and nothing lists or requeues it.
- **A lost claim reply:** send the claim again with the same request ID (the owner answers the lease ID
  with no elements and `deduped: true`), then `lease_get` on that lease. `found: false` means the lease
  ran out: claim again with a new request ID, which can take the messages.
- `lease_get` of an all-zero lease ID is refused.
- A lost `ack` costs a redelivery, never a loss.

### Sums and nearest

A store can keep sums and counts of its elements current (`sum`, `sum by`, `count by`, declared when the
bucket is created) and read them without paging (`aggregate`, class `0x8B`). The same class sums and counts
a store field over every document of a bucket (kinds 4 to 6, from cluster version 9): nothing is declared and
nothing is maintained for it, so the server reads every element of every matching document on each call and
on each page, and the reply's `scanned` says how many. Narrow it with `filter`, or declare an aggregate and
read it per document when the call is frequent. `nearest` (class `0x8A`)
returns the elements of one store field closest to a query vector. Their forms are in the vector rows
`ring keyed: ...`; a driver that offers them sends the class and passes the refusal through.

The same class searches a `vector` field across the documents of a bucket (the `0x00` marker in place of the
document id, from cluster version 9; vector rows `ring bucket: nearest ...`):

- **What comes back:** up to `k` whole documents, best first, with one score each and no `keys`. An empty
  bucket answers no documents, not an error.
- **The counts:** `scanned` is the documents scored. `skipped` is the documents with no vector in the field,
  or one of another length in a field declared bare `vector`. A document the filter leaves out is in neither.
- **The cost:** the search is exact and nothing is kept for it, so each call scores every document the
  filter keeps. A node refuses past `query.nearest_max_documents` scored documents (100,000 unless set).
- **A driver checks the field before sending:** it must be declared `vector` or `vector(n)`. The dimension
  is the server's to check; its refusal names the bytes to send.
- **A driver offers no element field name here and no filter on the store form;** the codec refuses both.

## 5. The reply and the write outcome

A write's success reply says what happened in `write_outcome` (`wire.md` section 10.4):

| `write_outcome` | Means | A caller may |
|---|---|---|
| `applied` | the write is stored and the write concern was met | go on; a network cut can still lose it in one case, described below |
| `applied_degraded` | the write is stored, but fewer copies confirmed than asked (`copies_confirmed` says how many) | treat it as stored, but read the note below the table: on one copy it can still be lost |
| `not_applied` | nothing was written: a guard did not hold | retry, or change the guard |
| `unknown` | the write is stored on this node, which can no longer tell whether enough copies have it | read it back before resending anything that is not idempotent, or resend under the same request ID |

An `ERROR` frame carries no `write_outcome`, except an `UNAVAILABLE` that answers a keyed write, an
operation of a batch or a state-changing admin command: it carries `write_outcome` with `not_applied`,
`applied` or `unknown` (`errors.md` section 4). A refusal decided before anything was applied
(permission, an undeclared field, a missing bucket) wrote nothing. An `UNAVAILABLE` of a forwarded write
carries the same member: `not_applied` when the owner did not order the write, and `unknown` when the owner
could not be reached or did not answer.

### When an `applied_degraded` write can be lost

An `applied_degraded` write is on fewer copies than the write concern asked for. Until another copy has
caught up, the node that holds it may be the only one: one copy at a replication factor of 2 or 3 is fewer
than a majority. If that holder goes down in this time, the other copies decide what happens:

- **They were down, or had not caught up since they came back.** The write is not lost yet. The slots it may
  be in wait for the holder: reads and writes there are refused with `UNAVAILABLE`, and the message names the
  holder and the time left. Start the holder again. The slots open once it has answered, with the write.
- **One of them was up the whole time**, but was too slow to confirm the write or could not be reached. The
  slots can open on that copy without a wait once the holder is declared down. If the write had not reached
  that copy, it is lost.

The wait ends without the holder, and the write is lost, when the holder stays down for 10 minutes
(`dead_ms`), or when `replace_node` gives up its copy. A holder that comes back without its data has lost
the write too.

A rolling restart is how the wait happens. Writes acknowledged while one member is stopped are held by one
copy. If the next member stops before the returning one has caught up, the slots it took writes for alone are
refused until it is back. A read refused in that time does not say whether the write survived: read it again
once the slots are open. To avoid the wait, stop the next member only when `catch_up` of the returning one
(`describe_node`, section 2) has every count at 0 and `checked` true.

### When an `applied` write can be lost

An `applied` write is lost when the owner node and every copy that confirmed it are cut off from the rest of
the cluster, or fail, together, and the write has not reached the copy that takes over. A copy that was up the
whole time can take over without it, and once the network is whole again the write reads `NOT_FOUND`. A copy that
was down, or had not caught up since it came back, does not take over at once: its slots wait for the members
that are down, as described above.

- **After a network cut**, the cut-off owner goes on answering `applied` for up to about half a second at the
  default timing. Then it refuses reads and writes with `NO_QUORUM`.
- **It takes a cut-off side that holds a majority of the copies but not of the voters.** On five nodes with a
  replication factor of 3, the owner and one copy are enough. On a cluster of three nodes, all of them voters,
  the default write concern at a factor of 2 or 3 needs two nodes to confirm, and one cut-off node cannot give
  that; a write there is answered `applied_degraded`, which can be lost as described above.
- **At a replication factor of 1** the owner is the only copy, so an `applied` write can be lost with it.

The write concern is a majority of the database's copies. No request and no setting changes it.

### Making sure a write survived

If a write of yours must not be lost, send it again until the answer is `applied`, and after a network cut or
the loss of several nodes read it back once the cluster is whole. A read refused with `UNAVAILABLE` says
nothing about the write: read again later. A retry under the same request ID is answered `deduped` from the
dedupe window and copies nothing, so raising a write's copies means a new request ID, and a write that is safe
to apply twice: an upsert, or a put of the same key and value.

## 6. On a cluster

- A driver may connect to any node; a node that is not the document's owner forwards the request. A
  driver that routes holds the topology (`wire.md` section 10.6) and sends to the owner itself.
- The **owner node** of a bucket is the ring node that holds it. A request that reaches the wrong node
  because the driver's table is stale is answered `NOT_OWNER` or `STALE_EPOCH`, never wrongly (`wire.md`
  section 10.7).
- `copies_confirmed` counts the copies that confirmed the write. A database whose replication factor is
  above 1 needs a cluster that can hold that many copies; `describe_database` reports `copies_ready` of
  `copies_total` while the copies are being made.
- Dump and restore are the command line's (`hoarddb dump`, `hoarddb restore`). A driver has no verb that writes or
  reads a dump file; `dump_open` gives it the snapshot to read through.

## 7. Request IDs, retry and dedupe

Every request carries a 16-byte request ID the client makes. A write sent again **under the same request
ID** is answered from the owner's dedupe window (`deduped: true`) instead of being applied twice. That
is how a driver retries a write whose answer it did not get: a timeout, or a connection that dropped. A
retry under a new request ID is a new write. The window holds the last `replication.dedupe_window`
writes (8192 by default) of each slot of a database.

The admin commands do not use the dedupe window: they are idempotent where the catalog allows it
(section 2).
