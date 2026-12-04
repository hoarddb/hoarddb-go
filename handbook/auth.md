# Authentication

<!-- handbook-sync: this file exists in two trees, the server tree's `clients/handbook` and the Go driver tree's. What it says about the corpus, the codec and the server's refusal texts is the same in both and is changed in both. What it says about a client names the Go client of its own tree (the `ring` package of `github.com/hoarddb/hoarddb-go`, the Go driver); that wording differs on purpose. -->

The first frame on every connection. Language-neutral; binds every driver.

## 1. The exchange

A login is a **challenge-response exchange** (mechanism `scram-argon2id`: the message grammar of RFC 5802
with Argon2id as the derivation). The password never crosses the wire, and the server stores nothing that
can log in. After TLS there are four frames, each answer echoing the request ID of the frame it answers:

| # | Frame | From | Payload (BSON) |
|---|---|---|---|
| 1 | `AUTH` (`0x01`) | client | `{mechanism: "scram-argon2id", message: <client-first>, protocol_version, capabilities, client}` |
| 2 | `AUTH_CHALLENGE` (`0x05`) | server | `{message: <server-first>}` |
| 3 | `AUTH_PROOF` (`0x06`) | client | `{message: <client-final>}` |
| 4 | `AUTH_OK` (`0x02`) or `AUTH_FAIL` (`0x03`) | server | see below |

The three messages are text:

```
client-first = "n,,n=" saslname ",r=" client-nonce
server-first = "r=" client-nonce server-nonce ",s=" base64(salt) ",i=" passes ",k=" memory-KiB ",l=" lanes
client-final = "c=biws,r=" client-nonce server-nonce ",p=" base64(ClientProof)
server-final = "v=" base64(ServerSignature)
```

`saslname` is the username with `,` written `=2C` and `=` written `=3D` (upper-case hex only). The client
nonce is 24 random bytes as standard base64; the server draws its own 24 bytes per connection. Base64 is
standard, padded and canonical. The `AUTH` frame's `username` and `password` members are **not used**: a
frame that carries a `password` or a `token` is refused `EXCHANGE`.

| `AUTH` member | Type | Meaning |
|---|---|---|
| `mechanism` | string | exactly `scram-argon2id` |
| `message` | string | client-first |
| `protocol_version` | integer | `1`, the protocol major (the ALPN `hoarddb/1`); `0` means the client did not say, and the Go ring client sends `0` |
| `capabilities` | array of strings | what the client supports; send `[]` today. **Never send `pipeline_window=<n>`**: it was never implemented. Unknown strings are ignored by the server |
| `client` | string | the driver's name and version, for the server's logs (the Go ring client sends `hoarddb-go`); a program may append its own name (the URI's `clientName`) |

**The derivation.** With the password's UTF-8 bytes as given (no normalisation), the salt `s` and the work
factor `t` passes, `m` KiB and `p` lanes from server-first:

```
SaltedPassword  = Argon2id(password, s, t, m, p, 32)     version 0x13
ClientKey       = HMAC-SHA256(SaltedPassword, "Client Key")
StoredKey       = SHA-256(ClientKey)
ServerKey       = HMAC-SHA256(SaltedPassword, "Server Key")
AuthMessage     = client-first-bare "," server-first "," "c=biws,r=" client-nonce server-nonce
ClientProof     = ClientKey XOR HMAC-SHA256(StoredKey, AuthMessage)
ServerSignature = HMAC-SHA256(ServerKey, AuthMessage)
```

`client-first-bare` is client-first without its `n,,`. The server holds `s`, the work factor, `StoredKey`
and `ServerKey` (the last two masked under a key of its own), so a copy of its store cannot produce a
`ClientProof`, and it runs no Argon2 at login. A proof is bound to the server nonce of one connection, and
the first proof consumes it.

**What a driver checks.**

1. **The challenge, before it derives.** The combined nonce starts with the client's own nonce and
   carries a server nonce of at least 24 characters; the attributes are exactly `r`, `s`, `i`, `k`, `l`
   in that order; and the work factor lies in the window below. Anything else ends the login, so a
   hostile node cannot make a client allocate gigabytes or spin for minutes.
2. **`server_final`, first.** The `AUTH_OK` carries `server_final` (`v=<ServerSignature>`). The driver
   verifies it before it adopts any other field of the reply (protocol version, capabilities,
   `password_min_length`, server version) and before it marks the connection usable. A reply that does
   not verify, or an `AUTH_OK` without `server_final`, ends the session: the peer holds no credential for
   this user, so it is not the node it claims to be, or its user store is damaged. Nothing is sent after
   the login. The exchange is not bound to the TLS session, so it does not tell the client that the TLS
   peer is that node; pin the server's key (`trust.md`).

| Credential window | Range |
|---|---|
| memory `m` | 65,536 to 131,072 KiB |
| passes `t` | 3 to 6 |
| lanes `p` | 1 to 16 |
| salt | 16 to 64 bytes |

**Success** is `AUTH_OK` (`0x02`):

| Field | Type | Meaning |
|---|---|---|
| `success` | bool | `true` |
| `server_final` | string | `v=<base64 ServerSignature>`; verified first (above) |
| `message` | string | human text |
| `protocol_version` | integer | the server's protocol major |
| `server_version` | string | the server's version |
| `capabilities` | array of strings | `wire.md` section 6 |
| `password_min_length` | integer | the server's shortest accepted new password, in characters (section 5) |

**Failure** is `AUTH_FAIL` (`0x03`) with `{reason (integer), message (string, optional)}`, at either server
step. An **empty** `AUTH_FAIL` payload is read as `CREDENTIALS`; zero is not a valid reason.

| `reason` | Name | What the driver does |
|---|---|---|
| 1 | `CREDENTIALS` | stop. Never retry the same password. The error says which user and that the driver does not retry |
| 2, 3, 4 | retired | named the login tokens that no longer exist (`TOKEN_EXPIRED`, `TOKEN_INVALID`, `TOKEN_UNSUPPORTED`). The server never sends them and they are never reassigned; a driver that receives one reports a refusal with its number, and never treats it as a credential failure or a prompt to retry |
| 5 | `PROTOCOL_MISMATCH` | stop; the message names both versions; the error names the upgrade to do |
| 6 | `RATE_LIMITED` | back off; **no credential was checked**; do not loop (section 4) |
| 7 | `ALREADY_AUTHED` | a second login on a connection that is logged in or already used its one exchange (section 2): a driver bug, or a retry on the same connection |
| 8 | `INTERNAL` | a server-side failure, or a node that cannot answer a login yet: it has not received its user configuration, it has no cluster password key, or it cannot reach the cluster's majority to confirm that its users are current. Not a credential failure: retryable on another node or after a short wait |
| 9 | `EXCHANGE` | the exchange broke its grammar or its order, or carried a `password` or a `token`. Ends the login: the same frames would break the same rule again |

The message is passed to the caller verbatim; the driver adds what happened and what to do, and never
a password.

## 2. One login per connection

The server claims a connection's single exchange **when it receives client-first**, before it checks
anything, so a failed login spends it, and a second `AUTH` on the same connection is refused
`ALREADY_AUTHED`, whether the connection is logged in (for its own name or another) or its exchange failed.
**After any failed login, a driver closes the connection and dials a new one** if it tries again at all. A
`RATE_LIMITED` refusal is a new dial after the hold (section 4). A connection is logged in as one user for
its whole life; there is no refresh and no second login on it.

## 3. One derivation per session

Derivation is the slow step (about 33 ms and 64 MiB at the defaults), and it happens in the **client**.
A driver:

1. copies the password into a byte slice it owns and keeps no string of it;
2. takes the session's **one derivation slot** when the first connection reads server-first: it derives
   once, keeps `{salt, work factor, ClientKey, ServerKey}`, and **wipes and drops the password bytes**.
   Connections that arrive meanwhile wait on the slot and then use the keys. A pool of any size, to any
   number of nodes, derives once (every node holds the same row);
3. answers every later connection's challenge from the keys, with no Argon2;
4. verifies `server_final` on every connection (section 1).

**When the keys no longer fit.** A server-first whose salt or work factor differs from the cached ones
means the account's password changed, or the account was dropped and made again. The driver sends **no
proof** (the password is gone, so it could not derive anyway). A node that has not yet applied a change a
moment old can also show an old salt, so the mismatch fails that one dial with a retryable error and
records the foreign salt; the session ends when the same foreign salt is seen again after 5 seconds or
from a second node, with the error `the password for user "<user>" changed; reconnect with the new
password (create a new Client with it)`. No Argon2 runs on either path. A driver discards a salt sighting
when a login on the current salt succeeds. **A node that answers a login has caught up with the cluster's
leader on users first**, so a first login right after a create or a password change succeeds at any node
(a login at a lagging node waits for it, and a node that cannot reach the majority refuses with `INTERNAL`).

**The session ends** on `CREDENTIALS` (fresh keys: a wrong password; cached keys: a re-created or
re-peppered account), `EXCHANGE`, `PROTOCOL_MISMATCH`, a `server_final` that does not verify, an `AUTH_OK`
without `server_final`, or the changed-password case above. After it ends, every later dial of the pool
returns the same error at once with no round trip: 64 sockets produce one error, not 64 exchanges.
`RATE_LIMITED` holds off as section 4 says. **A `NOT_AUTHENTICATED` answer on a pooled connection** (for
example after the user was disabled and enabled again) discards that connection, opens a new one with a
fresh exchange from the cached keys, and retries the call once under the retry rules of `errors.md`.

**There is no resume credential and no API key.** A driver offers none: a connection string with an
`authToken` parameter is refused naming the parameter (`trust.md`).

**Limit, stated plainly.** A driver cannot wipe the string the caller passed it, nor Argon2's own
buffers. It holds no copy of its own after the first derivation.

## 4. The failed-login limiter

The server counts consecutive authentication failures **per source address**:

- from the 5th failure, the next attempt is delayed 1 s, doubling per failure to a cap of 30 s;
- at 20 failures (operator-tunable; 0 disables the limiter) the address is refused outright for 60 s with
  `RATE_LIMITED`, and the connection is closed (the refusal's message says so: `The server is closing
  this connection; wait out the window, then reconnect and retry with the correct password.`);
- the count is forgotten after 15 minutes without a failure, and **a successful login does not clear it**,
  so guesses cannot be hidden between logins to an account of one's own. An IPv6 address is counted
  together with the others in its /64; an IPv4 address is counted alone. The count is per node, so a cluster
  of N nodes allows up to N times the limit before every node refuses the address;
- a failed proof (a wrong password, or an account that is unknown or disabled) counts; a `client-first`
  frame counts nothing, since it checks no credential, but a locked-out address is refused before it is
  given a salt; a `RATE_LIMITED` refusal does not count.

A driver's own hold after a `RATE_LIMITED` refusal is **5 seconds, with jitter**, before it tries again
(at all). That is the handbook's rule for every driver (owner ruling, 2026-10-19), so two of them behave
alike against one server. The server names no figure and will not: its refusal says only "a jittered
backoff".
The refusal already says which refusal it is: the ledger's text names the failure count and the 60 s
window, and the other, which closes the connection too, says that too many logins from the address were
being checked at once, that this one was not checked and that it counts toward no limit. A driver
reports that message and waits out the hold; it does not shorten the hold because its own deadline is
shorter — it reports the refusal when the deadline expires instead.

**A driver never retries a failed AUTH in a loop**, and never retries `CREDENTIALS`, `RATE_LIMITED` or
`PROTOCOL_MISMATCH` at all. A failed login in a loop is the credential-stuffing pattern the limiter
exists to stop, and it locks out every other process on the same machine. For the same reason, a test
suite that exercises failed logins runs them against **its own server**, never one shared with other
tests.

**What "never retries at all" is scoped to.** The rule is about **the credential and the host that
answered**, not about the client process. Nothing in a refusal ends the client, and a driver does not
tear its pool down because one AUTH was refused.

- **`CREDENTIALS` is never transient.** The server compares the supplied password against the stored
  credential and answers one sentence, `invalid username or password`, for a wrong password, an unknown
  user and a disabled user, and it answers the same way when the account's stored credential names key
  material this node no longer holds (the server-side reason stays in its log). A follower whose copy of
  the user configuration lags does **not** answer `CREDENTIALS` for a password the cluster already
  replaced: before it answers a login, a node confirms with the leader that its users are current and
  waits until it has applied them, so it either offers the current salt or, when it cannot reach the
  majority, answers `INTERNAL` (below). So a driver never re-sends a
  password it was told is wrong: not on this host, not on another, not after a wait. The one password
  this must not block is a **new** one: after the program changes a password, it makes a new client
  with the new password (section 3), which derives again on a fresh connection.
- **`PROTOCOL_MISMATCH` is per host and per attempt, not per client.** The server names both versions
  (`server speaks protocol N, client sent M`) before any credential work. A driver fails **that host**
  with an error naming the upgrade, and keeps serving the other hosts of the pool: during a rolling
  upgrade one old node must not take every connection down with it. Only a single-host client has
  nothing left to talk to, and then the error the caller sees is that host's. A driver never retries
  the same host with the same protocol major, because the answer cannot change until one side is
  upgraded.
- **`RATE_LIMITED` is a wait, not a failure.** It asserts that no credential was checked. Both of the
  per-address refusals (20 consecutive failures, tunable by `HOARDDB_TCP_AUTH_MAX_FAILS`) close the
  connection, so the retry is a new dial after the back-off above. Neither is a credential failure and
  neither is retried in a loop.
- **`INTERNAL` is the one retryable refusal**, and only on another node or after a wait: it covers a
  node that has not yet received its user configuration or its cluster password key, and a node that
  cannot reach the cluster's majority to confirm that its users are current, each with a message saying
  so. A driver may retry it, bounded by the caller's deadline, preferably on another host; it never
  retries it against the same host in a tight loop.
- **Reasons 2 to 4 are retired.** A driver that receives one reports it with its number; it is not a
  fallback and not a retry.
- **`EXCHANGE` and `ALREADY_AUTHED` are never retried on the same connection.** They mean the driver
  broke the exchange; a new connection with a fresh exchange is the only way on.

## 5. Users and roles

Every user holds grants of `{role, database}`. Roles: `reader`, `writer`, `db-manager`, `user-manager`,
`cluster-manager`, `backup-operator`, `restore-operator`, `root`. Every request is checked against the user's grants before
it runs; a refusal is `PERMISSION_DENIED` (`0x03`) with a message of the form `permission denied: user
"<user>" lacks "<action>" on "<resource>"`, followed by the user's roles and the `grant role …`
command an administrator would run. A driver's documentation says a refused call is a **role** problem,
never that every user is an administrator.

The root user exists from the first start: `admin` by default (`HOARDDB_ROOT_USER`), with the password
from `HOARDDB_ROOT_PASSWORD` (or the file named by `HOARDDB_ROOT_PASSWORD_FILE`); when neither is set on
a first start from a terminal the server asks for one, and a first start with no terminal refuses,
writes nothing and says to set one. Only a salted record that cannot log in by itself is stored; the password is never written to disk,
so a driver's tests supply `HOARDDB_ROOT_PASSWORD` rather than read it back.

When a user is dropped or disabled, the server closes that user's live connections (`wire.md`
section 8).

A driver that offers user administration derives the Argon2id credential itself and sends only that, so
the server never sees the new password and cannot measure it; section 6.2 gives the derivation, the
payloads and the policy the driver applies. (The credential of section 6.2 is the salt and the two keys
of section 1: the driver sends `StoredKey` and `ServerKey`, never `SaltedPassword` or `ClientKey`, and the
server masks the two keys under a key of its own and keeps those.)

## 6. User administration: the seven `RING_ADMIN` commands

A driver that offers user administration sends `RING_ADMIN` (`wire.md` section 11.1) with one of the
commands `create_user`, `alter_user`, `drop_user`, `grant_role`, `revoke_role`, `show_users` or
`describe_user`. Every member name below is exact, and a request carries **no plaintext password**: the
driver derives the credential itself (section 6.2) and sends only that. The vector rows `ring admin: ...`
in the `ring` group pin each command. Every command needs the **unscoped** `user-manager` or `root` grant
(`user-manager@*`): a grant on one database is not enough, for the reads as for the changes.

### 6.1 The requests

A **grant** is `{role, db}`: `role` is one of the role names of section 5 and `db` a database name or
`*`. An account holds at most 64 grants.

| `cmd` | Members, in this order | Does |
|---|---|---|
| `create_user` | `name`, `expect_drop_seq` (int64), `roles` (array of grants, may be empty), `credential` | creates the account, enabled. `expect_drop_seq` is the `user_drop_seq` of the last `show_users` or `describe_user` reply; a create is refused `CONFLICT` when a user was dropped since |
| `alter_user` | `name`, `expect_seq?` (int64), `credential?`, `enabled?`, `roles?` | at least one of `credential`, `enabled` and `roles`. `roles` replaces the whole list; an empty list removes every grant. A password reset is an alter with `credential` alone |
| `drop_user` | `name`, `expect_seq?` | removes the account |
| `grant_role` | `name`, `expect_seq?`, `role`, `db` | adds the grant; one already held succeeds and changes nothing |
| `revoke_role` | `name`, `expect_seq?`, `role`, `db` | removes the grant; one not held succeeds and changes nothing |
| `show_users` | none | every account, ordered by name |
| `describe_user` | `name` | one account |

A member a command does not take is `INVALID_ARGUMENT` naming it; a missing required member is
`INVALID_ARGUMENT` naming it (`create_user` without `expect_drop_seq` says to read it from `show_users`).
Both fences are `int64`. `expect_seq` is the `revision` the client read for that account; the change is
refused `CONFLICT` when the account's revision is another. Absent, the server takes the revision it holds.

**The request ID.** A change is sent under the `RING_ADMIN` frame's own 16-byte request ID, a fresh random
one for each change. A change under an **all-zero ID is refused** `INVALID_ARGUMENT`. Resend a change
whose answer was lost under the same ID, and the same command on the same account is answered success
and applied once (the server remembers an ID for ten minutes). The reads need no ID.

### 6.2 The credential the driver derives

`credential` is `{algo, salt, stored_key, server_key, memory, iterations, parallelism}`, members in that
order:

| Member | Type | Value |
|---|---|---|
| `algo` | string | exactly `scram-argon2id` |
| `salt` | binary | 16 to 64 bytes, fresh and random; a salt another account already stores is refused |
| `stored_key` | binary | exactly 32 bytes, `SHA-256(ClientKey)` |
| `server_key` | binary | exactly 32 bytes, `HMAC-SHA256(SaltedPassword, "Server Key")` |
| `memory` | int64 | KiB, 65,536 to 131,072 |
| `iterations` | int64 | 3 to 6 |
| `parallelism` | int32 | 1 to 16 |

Derive with **Argon2id version `0x13`** and the password, exactly as section 1 does, and send the salt
and the two keys the derivation leaves. A client derives at the floor of the window above — 64 MiB, 3
passes, 4 lanes, a 16-byte salt — which is what the Go ring client sends. **Only the two keys go on the
wire**: never the password, and never the Argon2id output (`SaltedPassword`), which logs in by itself; a
credential member named `hash` is refused by name for that reason. The window is fixed by the cluster,
not by a setting: a value outside it is refused `INVALID_ARGUMENT` with a message naming the permitted
range. The salt and the keys are binary, not base64.

A driver does not send the password, so **the server cannot measure it**: the driver applies the password
policy itself, before deriving. It refuses a password shorter than `AUTH_OK`'s `password_min_length`,
counted in Unicode characters, with an error naming the length, the minimum and
`HOARDDB_PASSWORD_MIN_LENGTH`, and never the password. It uses the number from the server it is connected
to, never a constant of its own; absent or zero means the server reported none, and the driver refuses
rather than guess.

### 6.3 The replies

| `cmd` | Members, in order |
|---|---|
| `create_user`, `alter_user`, `drop_user`, `grant_role`, `revoke_role` | `name`, `revision` (int64), `result` (one line of text) |
| `show_users` | `revision`, `user_drop_seq`, `users` |
| `describe_user` | `user_drop_seq`, `user` |

A `user` is `{name, roles, enabled, login_generation, created_ms, password_changed_ms, revision}`; the
times are Unix milliseconds. `login_generation` counts how often the account's login changed and nothing
else: a new password, or a disable, moves it, and it is not carried in any login frame. `revision` is what
a later change of that account sends as `expect_seq`. **No reply carries a salt, a key or anything else a
login proof could be built from.** `describe_user`, or a change, of a user that does not exist is
`NOT_FOUND`.

## 7. User-administration refusals

A refusal is an `ERROR` frame (`errors.md` section 1), never a `RING_REPLY`. The `code` names the cause, a
driver branches on it, and the message names the user or role and the fix and is passed through verbatim.

| Situation | Code |
|---|---|
| the caller lacks `user-manager@*` or `root@*` | `PERMISSION_DENIED` (one message for all seven commands; it tells the caller to ask an administrator to run `grant role user-manager@* to <user>`) |
| `create_user` of a name that exists | `USER_EXISTS` |
| `alter_user`, `drop_user`, `grant_role`, `revoke_role` or `describe_user` of a user that does not exist | `NOT_FOUND` |
| a user was dropped since the read (`expect_drop_seq`), or the account changed since the read (`expect_seq`) | `CONFLICT`: re-read with `describe_user` and repeat the change against what it shows |
| an unknown or retired role; an unacceptable credential; a salt another account uses; an empty or reserved name; more than 64 grants on one account; the user ceiling | `INVALID_ARGUMENT` |
| a change that would leave no enabled `user-manager`, `cluster-manager` or `root` | `INVALID_ARGUMENT`, `refusing to remove the last administrator ...`; grant the role to another enabled user first. Never retried |
| a node that does not serve them | `INVALID_ARGUMENT`: send the request to a node started by `hoarddb-server` |

The last administrator cannot be removed. The store always keeps at least one **enabled** account
holding `user-manager`, `cluster-manager` or `root`; `reader`, `writer`, `db-manager`, `backup-operator`
and `restore-operator` do not count. A `drop_user` of it, an `alter_user` that sets `enabled: false` on
it, and an `alter_user` or `revoke_role` that leaves it without those roles are refused.

**Retry.** Resend a change under the same request ID (section 6.1) after a lost answer or `UNAVAILABLE`:
a repeat of an applied change is answered success and is not applied twice. Every other code in the table
is `never` in `errors.md` section 6. In a cluster, users are the cluster's and `limitations.md` lists the
limits of this build (a member cut off from the majority refuses logins).

## 8. What a user change does to a live session

A user change reaches a live session at its next login, never in the middle of a request, and the refusal
a driver sees depends on which kind of change it was. This is the part a driver's session handling depends
on, so it is stated rather than left to the server's internals.

| The change | A connection logged in before it | A login after it |
|---|---|---|
| a **password** change (`alter_user` with `credential`) | the server closes that user's live connections | a new salt is challenged, so keys derived from the old password no longer fit (section 3); the old password is refused `CREDENTIALS` |
| the account **disabled** (`alter_user` with `enabled: false`) | the server closes that user's live connections | refused `CREDENTIALS` |
| the account **dropped** | the server closes that user's live connections | refused `CREDENTIALS`; an account created again under the same name has a new salt, so old keys fail against it |
| a **role set replaced** by `alter_user` with `roles` and neither `credential` nor `enabled: false` | not closed; it keeps the roles it logged in with | the new roles |
| one grant **added or removed** by `grant_role` / `revoke_role` | not closed; it keeps the roles it logged in with | the new roles |

A closed connection answers its next request `NOT_AUTHENTICATED` and is closed; the driver opens a new one
with a fresh exchange (section 3). On a node without a cluster the sessions a user holds on other nodes are
not touched; in a cluster every member ends its own sessions of that user when it applies the change.

Two consequences a driver states in its own documentation:

- a password change made by another process ends this client's session: its keys no longer fit and the
  password is gone, so the client reports that the password changed and the program must make a new client
  with the new one. That is not a driver bug.
- a role change takes effect at the next login, not immediately: a call made in the seconds after a revoke
  may still be authorized with the old grants of the live connection. A program that needs the new
  authority now changes the password, or disables the user, to end the session, or opens a new connection.
