# Errors, the write outcome, and what to retry

<!-- handbook-sync: this file exists in two trees, the server tree's `clients/handbook` and the Go driver tree's. What it says about the corpus, the codec and the server's refusal texts is the same in both and is changed in both. What it says about a client names the Go client of its own tree (the `ring` package of `github.com/hoarddb/hoarddb-go`, the Go driver); that wording differs on purpose. -->

How a hoardDB server says no, and what a driver does about it. Language-neutral; binds every driver.

**Pass the server's message through verbatim.** The server writes its refusals as sentences that name
the fix ("... Run 'show buckets in app' to list what exists ..."). A driver that replaces one with
"server error" has destroyed the fix. **Act on `code` and `detail`, never on the text.**

## 1. The error frame

An error is an `ERROR` frame (`0xA2`) in place of the success opcode, echoing the request ID, with this
BSON payload (`wire.md` section 11.5):

| Field | Type | Present |
|---|---|---|
| `code` | integer | always; decode any integer width |
| `message` | string | always |
| `detail` | document | only for the codes that define one (section 2) |

An older server and a future bug look the same to a driver, so a driver:

- reads a `code` of `0`, or no `code`, as `INTERNAL`. **Never success.**
- keeps an unknown code `n` as `UNKNOWN(n)` with the message, and treats it like `INTERNAL`.
- **never refuses an `ERROR` frame for its message.** The server builds the message from names and
  joined errors and does not check its bytes, so it can hold a newline, a tab, a name cut inside a
  multi-byte character, or a control character. Keep the `code` and the `detail` and show the message
  with the unsafe bytes escaped: every control character other than newline and tab as `\xNN`, every
  byte that is not valid UTF-8 as `\xNN`, and every format character (Unicode category Cf:
  bidirectional controls such as U+202E, zero-width characters, the byte order mark, the soft hyphen)
  and the line and paragraph separators U+2028 and U+2029 as `\uNNNN` (`\UNNNNNNNN` above U+FFFF),
  because those reorder, hide or break what is printed. A newline and a tab stay as they are, so a
  message of several lines stays readable. A frame with no message, a code outside 0 to 65535, a
  widened or misordered member or a cut frame is still refused.
- reuses a connection after an `ERROR` frame only for a refusal it knows leaves the connection open
  (section 6); otherwise it discards the connection, or proves it with a `PING`. The server may close
  the connection right after the frame.

A refusal is never a `RING_REPLY`: the opcode tells a success from a refusal.

The connection-level refusals of `wire.md` section 8 (`OVERLOADED`, `UNSUPPORTED_VERSION`) and
`NOT_AUTHENTICATED` use the same `{code, message}` shape, with the codes `0x0D`, `0x0A` and `0x0C`, which
are not in the ring's table. A client that reads only the ring's table reports such a frame as a plain
error with no code and no server message.

## 2. The codes

The codes the ring sends are the table in `wire.md` section 11.5, with the exit status each gives and
whether to retry. The ones a developer meets first:

| Code | Name | The server sends it for |
|---|---|---|
| `0x01` | `NOT_FOUND` | a missing bucket or database; a document a store verb or `peek` needs and does not find; a `get` of an expired document (with `detail.expired: true`, section 5); an undeclared field; a missing user on an alter, drop, grant or revoke |
| `0x03` | `PERMISSION_DENIED` | the user's grants do not cover the request (`auth.md` section 5). It never says whether the bucket exists |
| `0x04` | `INVALID_ARGUMENT` | a malformed request; a verb the store does not answer (the message names what the store takes); a document over its limit; an update operator refused; an unknown type word; a frame over 32 MiB; a node-to-node opcode on the driver port |
| `0x06` | `UNAVAILABLE` | the cluster cannot answer here and now and nothing about the request is wrong; a write that is already applied, one whose apply failed, one that was not attempted, and a node that is not ready all answer it. For a keyed write and an operation of a batch the frame carries `write_outcome`, which says which of those it is (section 4); without it the write's outcome is **unknown** |
| `0x0E` | `RESULT_TOO_LARGE` | a result over the node's ceiling, or any response over 32 MiB |
| `0x10` | `FIELD_TYPE` | a name the bucket does not declare, a guard on a store field, or a field the request cannot use that way; nothing was stored |
| `0x12` | `DOCUMENT_EXISTS` | an insert of an `_id_` the bucket already holds; the held document is left as it was |
| `0x13` to `0x2D` | the ring's own | `NOT_OWNER`, `STALE_EPOCH`, `OWNER_DOWN`, `NO_QUORUM`, `LEASE_LAPSED`, `SCHEMA_NOT_CURRENT`, `BUCKET_DROPPING`, `BUCKET_EXISTS`, `RESERVED_NAME`, `USER_EXISTS`, `STOPPING`, `SNAPSHOT_ENDED` and the rest, in `wire.md` section 11.5 |

`detail` has one shape per code: `NOT_OWNER` `{owner, owner_addr, epoch, slot}`, `STALE_EPOCH` `{epoch,
owner, owner_addr}`, `OWNER_DOWN` `{owner, missing_slots}`, `NO_QUORUM` `{voters, answered}`,
`LEASE_LAPSED` `{node, lapsed_ms}`, `RF_UNSUPPORTED` `{rf, voters, data_members}`, and `NOT_FOUND`
`{expired}`. A driver that gets a `detail` shape it does not know for a code refuses the frame.

`DOCUMENT_EXISTS` fix: `upsert` replaces, `update` changes fields. **An insert whose answer was lost may
have been stored**: resend it under the same request ID, or as `upsert`, never as a new `insert`.

## 3. Outcomes that are not errors

A refusal reaches a driver as an `ERROR` frame. These are successful answers a driver must not mistake
for refusals:

- **`found: false`** on `get`, `get fields`, `store_get`, `take`, `pop` and `lease_get`: the server
  looked and the document, key or lease is not there. A miss is an answer, never an empty frame. (A
  document that does not exist is `NOT_FOUND` for a `peek` or a field verb.)
- **`write_outcome: not_applied`** with `reason: guard`: an `update` or `delete` whose guard did not hold
  changed nothing. The reply carries `guard_field` and the current `document`.
- **`deduped: true`**: the answer came from the dedupe window; a retry did not apply the write again.
- **`create_bucket` of an identical bucket** answers the existing bucket and creates nothing.

## 4. The write outcome

A success reply to a write carries `write_outcome` (`operations.md` section 5): `applied`,
`applied_degraded` (stored, but fewer copies confirmed than asked), `not_applied` (a guard held it back)
or `unknown`. An `ERROR` frame carries none, except an `UNAVAILABLE` that answers a keyed write, an operation
of a batch or a state-changing admin command: it carries `write_outcome` with `not_applied`, `applied` or `unknown` (`wire.md` section 11.5). A member
that is absent means `unknown`: an older node does not write it, and a read never carries one.
The word describes the frame it came on, one attempt, not the request: a retry of a request whose first attempt
applied can meet a hold and answer `not_applied` for that frame. Keep the least certain word across all attempts of
one request ID (`unknown` over `applied` over `not_applied`) and resend only under that same ID. So:

| The answer | The write | A caller may |
|---|---|---|
| a success with `applied` | stored | go on |
| a success with `applied_degraded` | stored on `copies_confirmed` copies | treat it as stored; on one copy it can still be lost, and `operations.md` section 5 says when |
| a success with `not_applied` | not written | retry, or change the guard |
| a success with `unknown` | probably durable; the reply carries its `position` | read it back, or resend under the same request ID |
| an `ERROR` that is a refusal of the request (`PERMISSION_DENIED`, `INVALID_ARGUMENT`, `FIELD_TYPE`, `NOT_FOUND`, `DOCUMENT_EXISTS`) | not written | fix the request |
| `UNAVAILABLE` with `write_outcome: not_applied` | not written | resend, under the same request ID or a new one |
| `UNAVAILABLE` with `write_outcome: applied` | stored; the result was not returned | resend only under the same request ID, which the owner answers from its dedupe entry; a new ID applies it twice |
| `UNAVAILABLE` of `create_bucket` or `create_database` with `write_outcome: not_applied` on every attempt | not written (a create is several writes, and only a refusal before the first says so) | the driver repeats a create after any `UNAVAILABLE`, under its one request ID, until the deadline; the word decides only how the call ends: the refusal itself when every attempt said `not_applied`, an unknown outcome otherwise |
| `UNAVAILABLE` of `alter_bucket`, `drop_bucket` or any other multi-step admin command | **unknown** (an earlier step may be stored); the server's frame carries the word, and the Go driver does not read it because it never sends these again | read the state (`describe bucket`) before running it again; do not repeat a drop or an alter blindly |
| `UNAVAILABLE` with `write_outcome: unknown`, or with none | **unknown** | read first, or resend an idempotent write under the same request ID (an insert, upsert, delete, ack, release, extend, store put, an update of set/unset/rename) |
| no answer at all (a timeout, a dropped connection) | **unknown** | resend under the same request ID |

In Go, `ring.WriteOutcomeOf(err)` returns the word and whether the outcome is stated: it is stated for a
refusal that carries `write_outcome` (`*ring.Error`, field `Outcome`) and for a write the driver declared unknown,
and not stated for an older server, a read, an admin command other than a create and every refusal whose code is its own contract. A
missing statement is never `not_applied`. `ring.IsUnknownOutcome(err)` answers the other question for every one of
these paths: it is true for a request that was written or possibly written and not answered, for a frame that
arrived whose answer the client could not use (a reply that did not decode, a reply that names another command, a
frame that is not a reply, or a batch reply that names another number of answers than the frame carried), and for
a **write** whose sends ended on an answered `UNAVAILABLE` that said `unknown` or said nothing -- true of a lone
keyed write, a batch frame the server refused whole and an admin command, and the error still carries the server's
`*Error` for `errors.As`. It is false for a request that never left the client, for every other refusal, for a
write that ended on `UNAVAILABLE` with `applied` or `not_applied`, which the driver hands back as the refusal with
its `Outcome`, and for a **read** that ended on `UNAVAILABLE`: a read has no effect to be unsure of, so the driver
keeps sending it and hands back the node's refusal. Match both rather than the message text.

`IsUnknownOutcome` false does **not** mean the write was not applied. A refusal that states no
outcome (other than an `UNAVAILABLE`, which is declared unknown) is not declared unknown, and a refusal that says
`applied` is not unknown either. Only
`WriteOutcomeOf` returning `not_applied` says nothing was written; when it states nothing, read the state back
before sending a write that would apply twice.

The dedupe window bounds the resend rules that name a request ID above: the owner remembers the last 8,192 applied
records per slot and database (`operations.md` section 7), so a busy document pair can use that window up inside
the driver's wait. A frame that says `not_applied` needs no window: nothing was written on that attempt. That is
why a push, pop, take, claim or increment is resent only after `not_applied`: after `applied`, `unknown` or no word
the answer may already have applied it, and a second send could apply it twice.

**A pop's answer is the only copy of what it removed.** If it is lost, `peek` to see what is left and do
not pop again to look for the elements. For a `fifoStore` or `lifoStore`, `claim` and `ack` turn a lost
answer into a redelivery instead of a loss (`operations.md` section 4).

## 5. `NOT_FOUND` of an expired document

A bucket that declares `expire at <Field>` hides a document whose field is at or before now. A `get` of
one is an `ERROR` with code `NOT_FOUND` whose `detail` is `{expired: true}`; a plain miss has no detail.
A driver acts on `detail.expired`, never on the text, and still treats it as a not-found. It refuses
`{expired: false}`. `NOT_FOUND` is never retried. The vector is `ring keyed: get of an expired document`.

In Go, `ring.IsExpired(err)` reads the flag and `ring.ExpiresIn(d)` returns now plus `d` as a
time, from the client's clock, for filling an expire field.

## 6. The retry table

| Answer | Retry? |
|---|---|
| `NOT_OWNER` | once, to the owner `detail` names, under the **same request ID**; a second redirect is surfaced, never chased |
| `STALE_EPOCH` | one `RING_TOPOLOGY` refresh, then one re-send under the same request ID |
| `SCHEMA_NOT_CURRENT` | re-read the bucket's declaration, then send once more under the same request ID |
| `UNAVAILABLE` on a read | yes, with backoff, bounded by the caller's deadline; the last `UNAVAILABLE` is the answer |
| `UNAVAILABLE` on a keyed write or a batch operation | by its `write_outcome`. `not_applied`: any write, a push, pop, take, claim or increment included, with backoff and **the same request ID**, until the deadline. `applied`: never for a write that would apply twice; a write the owner dedupes (a keyed insert, upsert, delete, ack, release, extend, store put, an update of set/unset/rename) is resent under the same ID. `unknown`, or no member: only a write the owner dedupes, under the same ID. A batch frame is resent whole, under its request ID, when every `UNAVAILABLE` answer in it is `not_applied` (section 8) |
| `UNAVAILABLE` on an admin command that writes | `create_database` and `create_bucket` under the request ID; no other. A write that ends on it is **unknown**: the error names the ID to retry with or says to read the state back, and `IsUnknownOutcome` is true |
| `NO_QUORUM`, `LEASE_LAPSED`, `DECL_UNAVAILABLE`, `BUCKET_ID_COLLISION`, `MINT_FAILED` | yes, later, bounded by the deadline |
| `STOPPING` | yes, for any request, a write included, under the same request ID and the same backoff as `UNAVAILABLE`, bounded by the deadline: the node refuses it before it orders the write, so that attempt wrote nothing. It counts as `not_applied` in the attempts' trail, so a call that ends on it is the plain refusal, unless an earlier attempt left the outcome unknown, which stays unknown. `create_database` and `create_bucket` repeat on it; an alter or a drop is sent once |
| `SNAPSHOT_ENDED` | no: the dump snapshot the read named has ended and nothing was read; a dump stops and is run again, which opens a new snapshot. A driver never retries it as `UNAVAILABLE` |
| `OWNER_DOWN` | not silently: a driver never answers from a copy; it reports the code and the message, which says to retry in a few seconds or replace the node |
| `BUCKET_DROPPING` | wait: the name is free when the sweep finishes |
| `STATE_MOVED` | a DDL statement built on an old state: the caller re-runs it; a driver never retries DDL |
| `OVERLOADED` | yes, that one dial, with backoff; the pool is fine. It is the all-zero-request-ID refusal of `wire.md` section 8 |
| `NOT_AUTHENTICATED` | re-authenticate that connection once; then resend the request once if it is a read |
| `RESULT_TOO_LARGE` | not as sent: ask for a smaller page, project fewer fields, or narrow the filter |
| `NOT_FOUND`, `PERMISSION_DENIED`, `INVALID_ARGUMENT`, `FIELD_TYPE`, `DOCUMENT_EXISTS`, `BUCKET_EXISTS`, `RESERVED_NAME`, `USER_EXISTS`, `RF_UNSUPPORTED`, `CLUSTER_MISMATCH`, `NOT_A_DATA_NODE` | **never**: the same request fails the same way |
| `CONFLICT`, `LOG_BELOW_HORIZON`, `SEED_HELD`, `REPLACE_TARGET_HAS_DATA` | not automatically: an operator acts (the message names the command). A `CONFLICT` of a user change is a fence: re-read and repeat it (`auth.md` section 7) |
| `INTERNAL`, `UNKNOWN(n)` | never automatically |
| the connection failed before a complete response arrived | a read: once, on a fresh connection. A write: resend under the same request ID; without one, the outcome is unknown and the error says so. A `pop` without a request ID: never |
| an `AUTH_FAIL` | see `auth.md` sections 1, 4 and 8; never in a loop. A changed password ends the session (`auth.md` section 3) |

The Go driver applies the `NO_QUORUM`, `LEASE_LAPSED`, `DECL_UNAVAILABLE` and `UNAVAILABLE` row to every request
that is safe to send twice, under the request's one ID, until the caller's deadline: a lone keyed call,
`create_database`, `create_bucket`, the `describe_*` and `show_*` reads, `seeding_status`, a list and a count. An
answered `UNAVAILABLE` is narrower than the other three: the server also answers it for a write that is already
applied, so the driver reads its `write_outcome` (section 4). After `not_applied` it sends any write again; after
`applied`, `unknown` or no word it sends the request again only when the owner dedupes the resend under that ID (a
read, or a write that applies to the same effect) -- never a push, pop, take, claim or increment. The word is the
least certain of all the sends of one request ID, and the resends keep that ID. An admin command that changes who
the cluster is, an account or a declaration is sent once, and its frame is never read for a `write_outcome`.
`Options.OnRetry` tells the caller what a wait is for. A **write** that ends on an answered `UNAVAILABLE` -- the
resends exhausted, the deadline reached, or no resend at all -- is returned **unknown** when the word is `unknown`
or absent, and as the server's refusal with `Outcome` `applied` or `not_applied` otherwise; the `*Error` stays
reachable by `errors.As` either way. A **read** that ends on it stays the node's own refusal, with no word.

A retry is invisible to the caller except in the driver's aggregate statistics. A driver never retries a
write it cannot prove `not_applied` unless it resends under the same request ID.

**Connections that survive an `ERROR` frame:** every refusal a ring handler sends (`RESULT_TOO_LARGE`,
`FIELD_TYPE`, `DOCUMENT_EXISTS` and the rest of the table of `wire.md` section 11.5), a response replaced
by `RESULT_TOO_LARGE` for being over 32 MiB, and an oversize request on an authenticated connection
(`wire.md` section 2). The server closes after a node-to-node opcode on the driver port, an AUTH the
failed-login limiter refuses (`auth.md` section 4), a bad frame header, a request over 64 KiB before
AUTH, a dropped or disabled user, and an `INTERNAL` it cannot answer. A driver that is unsure discards
the connection; that is always safe, and costs one dial.

## 7. Errors the driver makes itself

Some failures never reach a server. Each is a sentence with three parts: what happened, what it means,
what to do. Codes for these are the driver's own (outside the wire range), and each is matchable:

| Situation | The sentence says |
|---|---|
| Server key unknown, nothing pinned | the host, the fingerprint it presented, and the ways to trust it (pin it, or accept it on first sight for local development) |
| Pinned or recorded key changed | both fingerprints; if the keys were rotated, which line of `known_servers` to delete; if not, that the connection may be intercepted; that the driver will not retry |
| Credentials refused | the user; that the driver does not retry; where the root password comes from (`HOARDDB_ROOT_PASSWORD`, or the one the server asked for on its first start) |
| `RATE_LIMITED` | that it is not a credential failure; to wait; that the driver stopped retrying |
| Unreachable | the address, the network error, and (for `localhost`) that the server listens on loopback by default and the container image on every interface |
| A request over 32 MiB | the arithmetic (`1 + 16 + payload` against 33,554,432), and the remedy (fewer writes in a batch, or a smaller value) |
| A batch of more than 255 operations, in a driver that does not cut it into frames (the Go driver does) | `at most 255 ... Split it into batches of 255 or fewer` |
| The caller's deadline passed | the operation and target; for a write, that the outcome is unknown and that a resend must use the same request ID |
| A bad URI | the part that is wrong and the expected shape (`trust.md` section 6) |

No message or log line contains a password or a derived key.

## 8. `RING_BATCH` and `RING_GET_MANY` answers

Both answer one `RING_REPLY` `{outcome, answers[], epoch, state_seq}` (`wire.md` section 11.8). `outcome`
is `ok` when every operation was answered with a reply and `partial` when any was answered with an error.
Each answer is `{reply: bin}` (the bytes of a lone `RING_REPLY`) or `{error: bin}` (the bytes of an
`ERROR` payload), in request order, and a driver decodes each with section 1 and `wire.md` section 11.4.

- A batch frame that is malformed, or one whose count is 0, is one `ERROR` and **nothing was done**.
- A refused operation does not stop the others. Authorization and forwarding are per operation.
- An operation that was **not attempted** (the frame's deadline ran out, or a reply budget had no room
  for a pop) is `UNAVAILABLE` saying `not attempted` and `not applied`: it is never `unknown`, and its error
  carries `write_outcome: not_applied`. **Resend the whole frame under the same request ID**: the applied
  operations answer `deduped: true` and the rest run. A subset retry is not offered. The Go driver does this
  itself, with backoff and until the caller's deadline, when every `UNAVAILABLE` answer of the frame says
  `not_applied`; a frame with any `UNAVAILABLE` answer that says `applied`, `unknown` or nothing is not resent,
  and each refusal keeps its `Outcome`. **This resend depends on the dedupe window** (`operations.md` section 7):
  the owner re-presents every operation that applied the first time and answers each `deduped` from its entry,
  which holds the last 8,192 applied records per slot and database, so a busy pair can outrun it and apply an
  operation again; and an operation whose stored result was larger than the entry keeps (`MaxResult`) answers
  `deduped` with `document_truncated`, so read the document with a `get`. `Options.NoResend` turns the resend off.
- A reply that does not fit the budget keeps `write_outcome`, `position` and `deduped` and drops the
  elements; read them with `lease_get` or a lone read.
- A frame whose reply was lost leaves every write in it unknown: resend it under the same request ID.
