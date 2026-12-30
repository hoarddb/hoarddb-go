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
	"time"

	"github.com/hoarddb/hoarddb-bson/bson"
	ringwire "github.com/hoarddb/hoarddb-wire"
)

// Options says where to connect, who to be and whom to trust.
type Options struct {
	// Addr is the host:port of the node's TCP listener.
	Addr string
	// User and Password are the account the Client logs in as. The Client makes a Login of its
	// own from them and keeps no copy of the password; leave both empty when Login is set.
	User, Password string
	// Login, when set, is the Login every connection of the Client logs in with, shared with any
	// other Client given the same Login so the account's keys are derived once per process.
	// Setting Login and Password together is refused.
	Login *Login
	// Fingerprint pins the server's certificate: the ed25519 fingerprint the server prints
	// when it starts. Set this or Insecure; Dial refuses a connection that does neither.
	Fingerprint string
	// Fingerprints are more pins: the server may present any one of Fingerprint and these, and a
	// certificate that matches none is refused before the password is sent, with every pin named.
	// A tool that dials a cluster fills it with one pin per member. An empty entry is skipped, as
	// an unset Fingerprint is; a malformed one is refused. A pin decides before KnownServers and
	// Insecure: neither loosens it.
	Fingerprints []string
	// Insecure skips certificate verification. It is for local development against a node
	// you started yourself: anyone on the path can read and change the traffic, password
	// included. Use Fingerprint for anything else.
	Insecure bool
	// DialTimeout bounds the TCP and TLS connect and the AUTH round trip; 0 means 10 seconds.
	DialTimeout time.Duration
	// RequestTimeout bounds a request whose context has no deadline; 0 means 30 seconds. For a
	// lone keyed call, an admin read or create, a List and a Count it bounds the whole call: the
	// waits and the resends after NO_QUORUM, LEASE_LAPSED, DECL_UNAVAILABLE and UNAVAILABLE included.
	RequestTimeout time.Duration
	// OnRetry, when set, is called when a call the driver sends again by itself (a lone keyed call,
	// an admin read or create, a List, a Count) was refused NO_QUORUM, LEASE_LAPSED,
	// DECL_UNAVAILABLE or UNAVAILABLE and is about to be sent again: once after the first refusal, then at most
	// every five seconds while the refusals go on. A front end uses it to say what it is waiting
	// for, because the waiting is otherwise silent for up to RequestTimeout. It is not called when
	// nothing is sent again (another refusal, NoResend, a write already sent the one time it may
	// be). A batch is not sent again by the driver and never calls it.
	//
	// A Client serves many goroutines, and each call keeps its own clock, so OnRetry may run
	// concurrently from every call that is waiting, each at most every five seconds: it must be safe
	// for concurrent use. It runs in the goroutine of the call and must return quickly, because its
	// time counts against the call's deadline. A panic in it unwinds the driver call.
	OnRetry func(RetryNotice)
	// PoolSize is the most connections the Client keeps to one member of the cluster. 0 means
	// 8. Connections open as they are needed: one at Dial, another only when every open one
	// has a request waiting. 1 keeps every request of the Client on one connection per
	// member, in the order it was sent. A server admits 64 connections from one source
	// address by default (HOARDDB_TCP_MAX_CONNS_PER_IP), so eight Clients at the default on
	// one host can fill it; lower PoolSize or raise the server's limit when more Clients
	// share a host.
	PoolSize int
	// KnownServers is the path of a known-servers file, used when Fingerprint and Fingerprints are empty: one
	// server per line, its host:port and the hex of its ed25519 public key. It is the file
	// the hoardDB command line tool writes at ~/.hoarddb/known_servers when you answer y to
	// a server it sees for the first time. Dial connects only when the file records Addr
	// with the key the server presents; a server it does not record, or records with
	// another key, is refused before the password is sent. Dial never asks and never adds
	// a line. The file and its directory must not be writable by group or others. When
	// KnownServers is set Insecure is ignored: the stricter of the two wins. The lookup uses
	// the canonical form the tool writes: a host name is lowercased with one trailing dot
	// removed, an IPv4 address is dotted decimal, an IPv6 address is compressed in brackets,
	// and the port is always written (7433 when the address has none) without leading zeros.
	// So any spelling of the same host:port finds the same line. A name is never resolved and
	// never treated as equal to an IP address: a line for one server must not vouch for
	// another.
	KnownServers string
	// NoResend turns off the three stale-header resends: a keyed request, a batch and the
	// moved keys of a get-many are each sent at most once, even when the answer says the
	// cached bucket header is stale (the schema moved, or the bucket was dropped and created
	// again). A call can still send a DESCRIBE first: one learns a header that is not cached,
	// and a keyed call whose cached header does not declare a field of its request learns the
	// header again once before it sends its one keyed frame. With NoResend a stale-header
	// refusal is returned as it came and the cached header is forgotten, so the next call on
	// that bucket describes it again and then succeeds.
	//
	// It also turns off the driver's other second sends, so a request frame goes out at most
	// once: a lone read or a get-many frame whose connection ended is not sent to another node,
	// and a lone keyed call refused NO_QUORUM, LEASE_LAPSED, DECL_UNAVAILABLE or UNAVAILABLE gets that refusal
	// back at once. A request that was never sent (its node could not be dialled) still goes to
	// the next node. It is for benchmarks and for callers that count or schedule every request
	// frame themselves; leave it false otherwise.
	NoResend bool
}

// RetryNotice is what Options.OnRetry is told about a call that is waiting out a refusal.
type RetryNotice struct {
	// Code is the refusal being waited out: NO_QUORUM, LEASE_LAPSED, DECL_UNAVAILABLE or UNAVAILABLE.
	Code ringwire.Code
	// Attempt is how many sends of the call were refused so far.
	Attempt int
	// Elapsed is the time since the call began.
	Elapsed time.Duration
	// Limit is how long the call will keep trying in all, counted from when it began: the time
	// until its deadline, or RequestTimeout when the caller's context has none.
	Limit time.Duration
}

// Doc is the scalar fields of a document by declared field name. A value is marshalled as
// BSON, so a Go string, int64, time.Time, []string or bson.D all work. A store field is
// not a Doc member: it is written with the store methods of [Bucket].
type Doc map[string]any

// WriteResult is what the owner said about a write.
type WriteResult struct {
	// Outcome is applied, applied_degraded or unknown.
	Outcome string
	// Copies is how many copies confirmed the write.
	Copies int
	// Position is the applied record's epoch:seq, empty when the owner sent none.
	Position string
	// Deduped is true when the answer came from the owner's dedupe window: an earlier
	// attempt under the same request id had already been decided.
	Deduped bool
	// NotApplied is true when the owner refused the write because its guard did not hold
	// (Outcome is then "not_applied"). Nothing was written and no position was taken.
	NotApplied bool
	// Reason is why the write was not applied: "guard".
	Reason string
	// GuardField is the first guarded field that differed.
	GuardField string
	// Document is the document the owner returned: after or before an applied write when
	// [Return] asked for it, or the current document when the guard refused the write.
	Document bson.Raw
	// DocumentTruncated is true when a deduped retry's document was too large to repeat;
	// read it with Get.
	DocumentTruncated bool
}

// Guard is the equalities a document must satisfy for an Update or Delete to apply: field
// name to value, in the order written. A nil value matches a field that is null or was
// never set. Only declared scalar fields can be guarded.
type Guard bson.D

// ReturnMode says which document an Update or Delete sends back.
type ReturnMode string

const (
	// ReturnAfter returns the document as the update left it. A delete has no after.
	ReturnAfter ReturnMode = "after"
	// ReturnBefore returns the document as it was before the write.
	ReturnBefore ReturnMode = "before"
)

// Applied reports whether the write is acknowledged as applied. applied_degraded and
// unknown are not durable acknowledgements; a caller that needs one checks this.
func (w WriteResult) Applied() bool { return w.Outcome == "applied" }

// FieldDecl is one field of a bucket to create: a name and a canonical type word, a
// scalar (string, int, datetime, array ...) or a store (fifoStore, lifoStore, hashStore,
// btreeStore, heapStore, blobStore).
type FieldDecl struct {
	Name, Type string
	// Index is "indexed" for a scalar field that carries an equality index, which a List or a Count
	// with an equality filter on the field reads, and "unique" for one that also refuses a second
	// document with the same value (DUPLICATE_KEY). Empty is no index.
	Index string
	// ExpirePath is the element path of the datetime a fifoStore or lifoStore field expires its
	// elements at; empty for every other field.
	ExpirePath string
	// Of is "<Bucket>" or "<Database>.<Bucket>" when the field holds that bucket's ids;
	// empty for none. Expanding the field then needs no bucket name.
	Of string
	// Aggregates are the maintained aggregates of a store field, in the order written.
	Aggregates []AggregateDecl
}

// AggregateDecl is one aggregate of a store field: Kind is "sum", "sum by" or "count by",
// Field the summed element path (empty for count by) and By the grouping path (empty for sum).
type AggregateDecl struct {
	Kind, Field, By string
}

// AggregateInfo is one maintained aggregate of a bucket, as describe bucket reports it. Store
// is the field that keeps it and State is ready or building.
type AggregateInfo struct {
	Store, Kind, Field, By, State string
	ID                            uint8
}

// FieldInfo is one row of a bucket's field table, with the id the wire names it by.
type FieldInfo struct {
	ID         uint16
	Name, Type string
	// Index is "indexed" or "unique" for a field that carries an index; empty for none.
	Index string
	// IndexState is "building" while the index is being built and "conflicted" once a unique build
	// failed; empty for an index that lists use and for a field with none.
	IndexState string
	// IndexBuilt is how many of the 8192 slots are built; set only while IndexState is "building".
	IndexBuilt int
	// IndexFailure names the documents that ended the build of this field's index; empty otherwise.
	IndexFailure string
	// Of is the bucket the field is declared of: "<Bucket>", "<Database>.<Bucket>" when it
	// lives in another database, or "#<id>" when that bucket is gone; empty for none.
	Of string
}

// BucketInfo is the declaration in force, which is also the header of a keyed request.
type BucketInfo struct {
	// Database and Name locate the bucket.
	Database, Name string
	// ID is the bucket id a keyed request carries.
	ID uint64
	// State is active or dropping.
	State string
	// DeclVersion and SchemaVersionSeen are the versions a keyed request carries.
	DeclVersion, SchemaVersionSeen int64
	// Fields is the field table in id order, _id_ first.
	Fields []FieldInfo
	// ExpireField is the datetime field the bucket expires its documents at, empty when none;
	// ExpireStores lists each queue field that expires its elements.
	ExpireField  string
	ExpireStores []ExpireStoreInfo
	// ExpirePending is how many documents and queue elements are past their time and not yet
	// removed (describe only); ExpirePendingMore says there are at least that many.
	ExpirePending     int64
	ExpirePendingMore bool
	// Aggregates are the maintained aggregates of the store fields, by field then id.
	Aggregates []AggregateInfo
	// Indexes are the ordered indexes of the bucket.
	Indexes []IndexInfo
	// GlobalIndexes are the names of the global indexes the bucket is in (describe only).
	GlobalIndexes []string
}

// IndexDecl is one ordered index of a bucket: a name and one to four scalar fields in their order.
type IndexDecl struct {
	Name       string
	Components []IndexComponent
}

// IndexComponent is one field of an ordered index and its direction.
type IndexComponent struct {
	Field string
	Desc  bool
}

// IndexInfo is one ordered index a bucket declares.
type IndexInfo struct {
	ID         uint8
	Name       string
	Components []IndexComponent
	// State is ready, building or conflicted. A List or a CountByIndex by an index that is not ready is refused.
	State string
	// Built is how many of the 8192 slots are built while State is building, 0 otherwise. DescribeBucket
	// fills it in.
	Built int
}

// BucketDeclaration is every clause of a bucket to create besides its name.
type BucketDeclaration struct {
	// ExpireField names the datetime field documents expire at; empty for none.
	ExpireField string
	Fields      []FieldDecl
	// Indexes are the ordered indexes. An index on one field for equality is the field's Index.
	Indexes []IndexDecl
}

// ExpireStoreInfo is one expiring queue field of a bucket: its name and the element path of its datetime.
type ExpireStoreInfo struct {
	Field, Path string
}

// DatabaseInfo answers create_database.
type DatabaseInfo struct {
	ID      int64
	RF      int32
	Storage string
	// Durability is "buffered" for a buffered database and "" for a durable one.
	Durability string
	// Encrypted is true when the database seals what it stores with a key of its own. It is the
	// server's answer, so it is also true for a create that found the database already encrypted.
	Encrypted bool
}

// DatabaseSync answers SyncDatabase and AlterDatabaseDurable: the database and how many members
// confirmed their log is on disk.
type DatabaseSync struct {
	ID          int64
	SyncedNodes int32
}

// DropDatabaseResult answers DropDatabase: the id the database had, how many role grants still
// name it and how many users hold at least one of them. A drop removes no grant, so a database
// created later under the name takes them on.
type DropDatabaseResult struct {
	DatabaseID             int64
	GrantsKept, LoginsKept int32
}

// DatabaseAlter is the answer to AlterDatabase: the database, the factor now in force, the factor before
// it, and how many of the slot copies the new factor asks for are already seeded.
type DatabaseAlter struct {
	ID                                  int64
	RF, WasRF, CopiesReady, CopiesTotal int32
	// SyncedNodes is set when the alter made a database durable: the members that confirmed their log.
	SyncedNodes int32
}

// DatabaseSummary is one row of a ShowDatabases page.
type DatabaseSummary struct {
	Name string
	ID   int64
	RF   int32
	// Encrypted is true for a database created with encryption.
	Encrypted bool
}

// DatabasePage is one page of ShowDatabases. When More is true, pass Cursor back for the next.
type DatabasePage struct {
	Databases []DatabaseSummary
	More      bool
	Cursor    []byte
}

// DatabaseDescription is a database and one page of its buckets. When More is true, pass
// Cursor back to DescribeDatabase for the next page of buckets.
type DatabaseDescription struct {
	Name    string
	ID      int64
	RF      int32
	Storage string
	// Durability is "buffered" for a buffered database and "" for a durable one.
	Durability string
	// Encrypted is true for a database created with encryption; it never changes.
	Encrypted                   bool
	MemoryBytes, MemoryCapBytes int64
	// CopiesReady and CopiesTotal are the progress of the database's copies after a raise of its
	// replication factor: the slot copies already seeded out of all of them. Both are 0 when the
	// server reports no progress; a database still copying with none ready has a CopiesTotal and a
	// CopiesReady of 0.
	CopiesReady, CopiesTotal int32
	Buckets                  []BucketSummary
	More                     bool
	Cursor                   []byte
}

// SortKey is one key of a sorted Bucket.List: Field is a declared scalar field or _id_ and
// Direction is SortAscending (1) or SortDescending (-1).
type SortKey struct {
	Field     string
	Direction int32
}

// Sort directions of a SortKey.
const (
	SortAscending  int32 = 1
	SortDescending int32 = -1
)

// PageRequest asks for one page of a listing. Limit 0 takes the server's default.
type PageRequest struct {
	Limit  int32
	Cursor []byte
	// Fields names the scalar fields a bucket List returns besides _id_; nil returns every
	// field. It is for Bucket.List only; the listings of buckets and databases ignore it.
	Fields []string
	// Sort orders the whole bucket before the page: 1 to 4 SortKeys, none named twice. Nil is
	// the plain order. A sorted list needs cluster version 9, takes at most 1000 documents a
	// page, and is not taken with Expand or Snapshot.
	Sort []SortKey
	// By names an ordered index of the bucket: List then returns the whole bucket in the index's order,
	// whichever node answers, and reads only the entries the page holds. A document that lacks a
	// field of the index has no entry, so it is not returned. Send the same By, Range and Reverse with
	// the Cursor a page returned. The server refuses By with Sort and with Expand. It is for Bucket.List only.
	By string
	// Range bounds the first field of the index By that the filter does not fix; nil bounds nothing.
	Range *Range
	// Reverse reads the index By backwards.
	Reverse bool
	// Expand names the far buckets a bucket List brings the documents of; see ExpandRequest.
	Expand []ExpandRequest
	// Local lets a ready copy on the node answer the expanded reads (a stale read the caller
	// accepts); the page says which side answered in Served.
	Local bool
}

// Range bounds one field of an ordered index in a List or a CountByIndex that names the index: the first
// field of the index that the filter does not fix with an equality. From and To are the inclusive ends
// in the field's declared order, nil for an open end; Prefix instead takes every value of a string
// field that begins with it.
type Range struct {
	Field    string
	From, To any
	Prefix   string
}

// ExpandRequest names one expansion of a list or a get: the documents a reference points at,
// read by key. Field is the scalar field holding the far id (empty on a store list, where the
// element keys are the ids). Database and Bucket name the far bucket and are empty when the
// field is declared 'of' it. Fields projects the far document (nil: every scalar). Where is a
// BSON document of equalities on the far document that removes the rows that do not match from
// the page; it is not an index.
type ExpandRequest struct {
	Field, Database, Bucket string
	Fields                  []string
	Where                   any
}

// BucketSummary is one row of a ShowBuckets page.
type BucketSummary struct {
	Name  string
	ID    uint64
	State string
}

// BucketPage is one page of ShowBuckets. When More is true, pass Cursor back for the next.
type BucketPage struct {
	Buckets []BucketSummary
	More    bool
	Cursor  []byte
}

// ElementPage is one page of a store: the elements, whether another page exists and the
// cursor to ask for it with.
type ElementPage struct {
	Elements []bson.Raw
	// Keys are the element keys of a hashStore or btreeStore, or the entry ids of a heapStore,
	// one per element in the same order; none for a fifoStore or lifoStore.
	Keys []string
	// Priorities are the priorities of a heapStore's elements, in the same order as Keys.
	Priorities []int64
	More       bool
	Cursor     []byte
	// Expanded answers Elements row for row after a StoreListExpanded: one document keyed by
	// the store's name whose value is {expanded: true, doc} or {expanded: false, reason}.
	Expanded []bson.Raw
	// Served is "local" or "owner" for an expanded page, empty otherwise.
	Served string
}

// Entry is one document of a bucket listing.
type Entry struct {
	// ID is the document id.
	ID string
	// Body is the stored document.
	Body bson.Raw
}

// EntryPage is one page of a bucket listing.
type EntryPage struct {
	Entries []Entry
	More    bool
	Cursor  []byte
	// Scanned is how many documents the server read for a sorted list page; 0 on a plain list.
	Scanned int
	// Expanded answers Entries row for row when the list expanded: one document keyed by each
	// expanded field whose value is {expanded: true, doc} or {expanded: false, reason}.
	Expanded []bson.Raw
	// ExpandFiltered is how many rows a where removed from the page.
	ExpandFiltered int
	// Served is "local" or "owner" for an expanded page, empty otherwise.
	Served string
	// FilteredAfterIndex names, for a List with By, the fields of the filter the index did not bound: the
	// server applied them to the documents it read, so the page cost more than its length. Empty when
	// the index bounded every field.
	FilteredAfterIndex []string
}

// Lease is what a claim returned: the lease id and the messages it holds.
type Lease struct {
	// ID is the 16-byte lease id; all zeros when the store had nothing to lease.
	ID [16]byte
	// Elements are the leased messages in claim order.
	Elements []bson.Raw
	// Write is the owner's answer to the claim.
	Write WriteResult
}

// LeaseChange is the answer to an ack, release or extend.
type LeaseChange struct {
	// Write is the owner's answer.
	Write WriteResult
	// Live is, for a release or an extend, whether the lease was live. It is false for an
	// expired or unknown lease, which is an answer and not an error. An ack leaves it false.
	Live bool
}

// LeaseRead is what a lease_get found.
type LeaseRead struct {
	// Found is false when the lease is unknown, acked, released or past its deadline.
	Found bool
	// Elements are the messages the live lease holds, in claim order.
	Elements []bson.Raw
}

// NodeDescription is the node that answered DescribeNode.
type NodeDescription struct {
	NodeID  string
	Version string
	// UptimeMS is how long the server process has run, in milliseconds.
	UptimeMS int64
	// MemberState is this node's own row in the cluster (active, joining, ...); empty when it has none.
	MemberState string
	Members     int32
	Voters      int32
	Epoch       int64
	// Leader is the node id of the Raft leader this node knows; empty when there is none.
	Leader string
	// DefaultRF is the replication factor a database gets when create database names none.
	DefaultRF int32
	// Serving is "ok", "no_quorum" or "lease_lapsed".
	Serving string
	// StateRange is the state-level range the node declares ("min-max"), empty when it sends none.
	StateRange string
	// RefusedPeers is one line per peer the node refused for a state range that does not overlap its own.
	RefusedPeers []string
	// KeyID is the node's own key id, the one join --key-id names, and ClusterIdentity the key id of
	// the cluster it belongs to; each is empty when the server sends none (a v1.1.1 server sends neither).
	KeyID, ClusterIdentity string
	// ClusterVersion is the cluster version of the state the node has applied, 0 when it holds none.
	ClusterVersion int32
	// PasswordKey is the node's status for the cluster password key: "held", "fetching", "none_yet" or
	// "witness"; empty when the server sends none.
	PasswordKey string
	// CatchUp is how far this node is from holding everything its place in the cluster asks of it.
	// It is nil when the server sends none (a server older than the member): nil means "the server
	// did not say", never "caught up". Serving "ok" does not mean caught up: after a restart a
	// node serves while its copies are still behind. Before stopping another node, wait until
	// CatchUp is not nil and CatchUp.CaughtUp() is true.
	CatchUp *CatchUp
	// StaleReads is the cluster setting stale_reads as this node applied it: true lets a ready copy
	// answer every read by id (AlterCluster sets it). A server older than the setting says false.
	StaleReads bool
	// Waiting is how many of the pairs CatchUp.Held counts wait for a member that is down, 0 when
	// none does. Such a pair is held until the member returns or its wait runs out.
	Waiting int64
	// WaitingFor is the id of the down member the pairs wait for: the one whose wait ends first
	// when there is more than one. Empty while Waiting is 0.
	WaitingFor string
	// WaitingLeftMS is how long that wait has left, in milliseconds.
	WaitingLeftMS int64
	// WaitingMembers is every waited member, the wait that ends first at the front, when the pairs
	// wait for more than one down member; nil otherwise.
	WaitingMembers []WaitingMember
	// Host is the machine the node runs on; nil when the server could not read it.
	Host *HostDescription
}

// WaitingMember is one down member that pairs of the node that answered DescribeNode wait for.
type WaitingMember struct {
	// Member is the down member's id.
	Member string
	// Pairs is how many pairs wait for it.
	Pairs int64
	// LeftMS is how long its wait has left, in milliseconds.
	LeftMS int64
}

// CatchUp is the catch-up state of the node that answered DescribeNode. While CaughtUp is false,
// stopping another node can lose writes the cluster acknowledged with one copy (a write outcome
// of applied_degraded): this node may be the only other copy and not hold them yet.
type CatchUp struct {
	// PairsBehind is how many pairs this node copies are not yet proven current with their owners:
	// after a restart every one of them, until its catch-up has run.
	PairsBehind int64
	// Held is how many pairs this node owns are held until it has caught up to their copies. It
	// includes the pairs NodeDescription.Waiting counts.
	Held int64
	// Seeding is how many pairs are still being copied to this node (SeedingStatus lists them).
	Seeding int64
	// Checked says the node has looked at its copies since it started. Until then the three counts
	// say nothing, and 0 is not "caught up".
	Checked bool
}

// CaughtUp reports whether the node has looked at its copies since it started and has nothing
// behind, held or still being copied. Three zeros without Checked are not caught up.
func (c CatchUp) CaughtUp() bool {
	return c.Checked && c.PairsBehind == 0 && c.Held == 0 && c.Seeding == 0
}

// HostDescription is the optional machine part of a NodeDescription. A member the server could
// not read is its zero value (a nil Load or Process, a zero MemTotal), never a measured zero.
type HostDescription struct {
	CPUs int32
	// HostCPUs is the machine's CPUs, set only when a quota made CPUs smaller.
	HostCPUs int32
	Load     *Load
	// MemUsed and MemTotal are the machine's (or the cgroup's) memory in bytes; MemSource is "host" or "cgroup".
	MemUsed   int64
	MemTotal  int64
	MemSource string
	Process   *ProcessMemory
}

// Load is the machine's load average over one, five and fifteen minutes.
type Load struct{ One, Five, Fifteen float64 }

// ProcessMemory is what the server process uses and the limit it is measured against, in bytes.
type ProcessMemory struct{ Used, Limit int64 }

// SeedingRow is one slot of one database in the seeding view of the node the client is on.
type SeedingRow struct {
	Database string
	// Slot is 0 to 8191.
	Slot int
	// State is "placing", "seeding", "stalled", "ready" or "retired".
	State string
	// Source is the node the pull reads from; empty when none is chosen.
	Source string
	// BytesDone is what has been applied; BytesKnown is what the source said the range holds, or 0 while unknown.
	BytesDone, BytesKnown int64
	Entries               int64
	// Idle is how long ago the last chunk was applied; 0 when none has been.
	Idle time.Duration
	// Refusal is the last refusal text of the source, or empty.
	Refusal string
}

// SeedingQuery narrows a SeedingStatus: Database alone keeps one database's rows, with Slot one
// slot's. Slot needs Database.
type SeedingQuery struct {
	Database string
	Slot     *int
	Page     PageRequest
}

// SeedingPage is one page of SeedingStatus, ordered by database then slot.
type SeedingPage struct {
	Rows   []SeedingRow
	More   bool
	Cursor []byte
}

// NearestQuery is a nearest read. Vector is required; the other members take their defaults when zero.
type NearestQuery struct {
	Vector []byte // 4 to 16384 bytes of little-endian float32; see [Vector]
	K      int    // 1 to 100; 0 means 10
	Metric string // "cosine" (the default when empty), "dot" or "l2"
	// Field is the element field that holds the vector, for [Bucket.Nearest] only; "" means
	// "Vector". [Bucket.NearestAll] searches a field of the documents and takes none.
	Field string
	// Filter narrows the documents [Bucket.NearestAll] searches: one document of equality
	// matches on the bucket's scalar fields, such as bson.D{{Key: "Lang", Value: "en"}}, or nil
	// for every document. [Bucket.Nearest] reads one document and takes none.
	Filter any
}

// NearestResult is a nearest's answer, best first, with one score per element. For
// [Bucket.Nearest] Elements are the store's elements and Keys their keys (empty for a fifoStore
// or lifoStore). For [Bucket.NearestAll] Elements are whole documents, as List returns them,
// and Keys is empty: a document's id is its _id_. Scanned is how many were scored and Skipped
// how many held no vector to score.
type NearestResult struct {
	Elements []bson.Raw
	Keys     []string
	Scores   []float64
	Scanned  int
	Skipped  int
}
