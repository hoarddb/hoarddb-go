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
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"

	ringwire "github.com/hoarddb/hoarddb-wire"

	"github.com/hoarddb/hoarddb-go/hoarddbwire"
)

func (c *Client) admin(ctx context.Context, request ringwire.RingAdminRequest) (ringwire.RingAdminReply, error) {
	return c.adminWithID(ctx, request, c.NextRequestID())
}

// adminWithID sends one admin command under id. A user command takes the caller's id (WithRequestID), so a retry
// is answered from the server's memory of it.
func (c *Client) adminWithID(ctx context.Context, request ringwire.RingAdminRequest, id [16]byte) (ringwire.RingAdminReply, error) {
	body, err := ringwire.EncodeRingAdmin(request)
	if err != nil {
		// The codec's refusal already names the command, so naming it here again would read
		// "ring: encoding create_bucket: create_bucket: ...".
		return ringwire.RingAdminReply{}, fmt.Errorf("ring: encoding: %w", err)
	}
	var payload []byte
	if wait := serverWait(request); wait > 0 {
		// A caller that set no deadline gets the server's own wait on top of RequestTimeout: its own
		// deadline must not hide the server's answer.
		var cancel context.CancelFunc
		if _, hasDeadline := ctx.Deadline(); !hasDeadline {
			timeout := c.opts.RequestTimeout
			if timeout <= 0 {
				timeout = defaultRequestTimeout
			}
			ctx, cancel = context.WithTimeout(ctx, timeout+wait)
			defer cancel()
		}
	}
	if request.Cmd == ringwire.AdminSyncDatabase {
		payload, err = c.callRepeatingUnless(ctx, hoarddbwire.OpRingAdmin, id, body, logFailedRefusal)
	} else if adminCreateReadsOutcome(request.Cmd) {
		payload, err = c.callRepeatingCreate(ctx, request.Cmd, id, body)
	} else if adminReads(request.Cmd) {
		payload, err = c.callRead(ctx, hoarddbwire.OpRingAdmin, id, body)
	} else if adminRepeats(request.Cmd) {
		payload, err = c.callRepeating(ctx, hoarddbwire.OpRingAdmin, id, body)
	} else {
		payload, err = c.call(ctx, hoarddbwire.OpRingAdmin, id, body)
	}
	if request.User != nil && request.User.Credential != nil {
		// The write is synchronous, so the encoded request is no longer needed once call returns, and it
		// holds the derived key and the salt.
		clear(body)
	}
	if err != nil {
		if request.User == nil {
			err = withoutRequestIDAdvice(err, request.Cmd, id)
		}
		// An alter to durable is idempotent: the server commits nothing the second time and confirms again, and
		// its UNAVAILABLE says "ask again", so it is not an unknown outcome.
		if adminWrites(request.Cmd) && !confirmsLogs(request) && (!adminCreateReadsOutcome(request.Cmd) || !notAppliedRefusal(err)) {
			err = unknownAdminOnUnavailable(err, request.Cmd, id)
		}
		return ringwire.RingAdminReply{}, fmt.Errorf("%s: %w", request.Cmd, err)
	}
	reply, err := ringwire.DecodeRingAdminReply(payload)
	if err != nil {
		return ringwire.RingAdminReply{}, &unreadableReply{cause: fmt.Errorf("ring: decoding the %s reply: %w", request.Cmd, err)}
	}
	if reply.Cmd != request.Cmd {
		return ringwire.RingAdminReply{}, &unreadableReply{cause: fmt.Errorf("ring: asked %s and the server answered %s. Check that the server is a hoarddb server of this version", request.Cmd, reply.Cmd)}
	}
	return reply, nil
}

// syncServerWait is how long the server waits for each member's log to be confirmed (its 30 s bound), with
// a second of slack, added to the call's bound when the caller sets no deadline.
const syncServerWait = 31 * time.Second

// indexBuildWait is how long one create_global_index builds on the server before it answers that the
// index is still building, with a second of slack.
const indexBuildWait = 21 * time.Second

// serverWait is how long the server may work on request before it answers, 0 for a command it answers at once.
func serverWait(request ringwire.RingAdminRequest) time.Duration {
	switch {
	case confirmsLogs(request):
		return syncServerWait
	case request.Cmd == ringwire.AdminCreateGlobalIndex:
		return indexBuildWait
	}
	return 0
}

// confirmsLogs says a request makes the members confirm their logs: sync_database, and an alter to durable.
// The server repeats both safely.
func confirmsLogs(request ringwire.RingAdminRequest) bool {
	return request.Cmd == ringwire.AdminSyncDatabase || (request.Cmd == ringwire.AdminAlterDatabase && request.Durability != "")
}

// logFailedRefusal is true for the server's UNAVAILABLE that says a member's log failed an fsync and
// refuses writes until it restarts: it does not clear by itself, so sending again only waits for the deadline.
func logFailedRefusal(err error) bool {
	var refusal *Error
	return errors.As(err, &refusal) && refusal.Code == ringwire.CodeUnavailable && strings.Contains(refusal.Message, "refuses every write until")
}

// CreateDatabase creates database name on disk. rf is the replication factor; 0 leaves it to the
// server, which means 1. A database that exists is a CONFLICT *Error.
func (c *Client) CreateDatabase(ctx context.Context, name string, rf int32) (DatabaseInfo, error) {
	return c.CreateDatabaseWithStorage(ctx, name, rf, "")
}

// unknownAdminOnUnavailable is err, declared unknown when it is the server's answered UNAVAILABLE
// of an admin command that changes the cluster's state, and err itself otherwise. The command was
// sent, and on the ring that answer does not say it was not applied: a create_bucket whose write
// is already applied, an alter_bucket, a drop_bucket, a membership change, a seeding verb or an
// account change all answer it. Most admin commands take no WithRequestID, so the way back is to
// read the cluster's state before running the command again.
func unknownAdminOnUnavailable(err error, cmd string, id [16]byte) error {
	if declaredUnknownOutcome(err) || !answeredUnavailable(err) {
		return err
	}
	return unknownAdminError(err, cmd, id)
}

// unknownAdminError declares err the unknown outcome of admin command cmd. The advice reads the
// state back: most admin commands take no WithRequestID, so a retry under the same id is not the
// caller's to make.
func unknownAdminError(err error, cmd string, id [16]byte) error {
	return &unknownOutcome{cause: err, message: fmt.Sprintf("%v. The whole command was sent, and UNAVAILABLE on the ring does not say that nothing was written: %s may or may not have been applied (request id %x). %s", err, cmd, id, afterUnknownAdmin(cmd))}
}

// afterUnknownAdmin says what to do after admin command cmd ended with its outcome unknown.
func afterUnknownAdmin(cmd string) string {
	if cmd == ringwire.AdminCreateGlobalIndex {
		// The same create goes on where the last one stopped, and no call of the driver reads how far that is.
		return "Call CreateGlobalIndex again with the same arguments: it finishes what is there, and changes nothing when the index is ready"
	}
	if cmd == ringwire.AdminJoinToken || cmd == ringwire.AdminReplaceNode {
		return "Call JoinToken with List to see the tokens the cluster holds, and with Revoke to cancel one nobody read, before running it again"
	}
	return "Read the cluster's state back before running it again"
}

// CreateDatabaseWithStorage creates database name with the storage word "disk" or "memory"; ""
// means disk. rf is as CreateDatabase's. The returned Storage is the word the server answers,
// which is the one the database keeps.
func (c *Client) CreateDatabaseWithStorage(ctx context.Context, name string, rf int32, storage string) (DatabaseInfo, error) {
	request := ringwire.RingAdminRequest{Cmd: ringwire.AdminCreateDatabase, Name: name, Storage: storage}
	if rf != 0 {
		request.RF = &rf
	}
	reply, err := c.admin(ctx, request)
	if err != nil {
		return DatabaseInfo{}, err
	}
	return databaseInfoOf(reply), nil
}

// CreateDatabaseWithEncryption creates database name with the storage word storage ("disk" or
// "memory"; "" means disk), encrypted: every value it stores, and its part of the write log, is
// sealed with a key of its own. Encryption is chosen at create and never changes, and no call
// turns it on for a database that exists. rf is as CreateDatabase's.
//
// The returned Encrypted is what the server answers. A cluster that cannot hold an encrypted
// database (its nodes run without encryption, a data node is down, or the cluster version is too
// low) refuses with a text that says which and what to run, and nothing is created.
//
// Reads and writes of an encrypted database are the same calls as for any other. A node that does
// not hold the key yet answers UNAVAILABLE, which the driver waits out. Two refusals are never
// sent again, because no later send gets a different answer: [ringwire.CodeEncryptionKeyLost] (no
// node holds the key; restore a dump under a new name) and [ringwire.CodeValueUnreadable] (a
// stored value did not open on the node that answered).
func (c *Client) CreateDatabaseWithEncryption(ctx context.Context, name string, rf int32, storage string) (DatabaseInfo, error) {
	request := ringwire.RingAdminRequest{Cmd: ringwire.AdminCreateDatabase, Name: name, Storage: storage, Encryption: true}
	if rf != 0 {
		request.RF = &rf
	}
	reply, err := c.admin(ctx, request)
	if err != nil {
		return DatabaseInfo{}, err
	}
	return databaseInfoOf(reply), nil
}

// databaseInfoOf is the answer to a create_database.
func databaseInfoOf(reply ringwire.RingAdminReply) DatabaseInfo {
	return DatabaseInfo{ID: reply.DatabaseID, RF: reply.RF, Storage: reply.Storage, Durability: reply.Durability, Encrypted: reply.Encryption}
}

// CreateDatabaseBuffered creates a buffered database: it keeps one copy and answers a write before
// its log entry is fsynced, so a power cut can lose the last moments of writes. SyncDatabase makes
// everything acknowledged so far durable, and AlterDatabaseDurable turns the mode off. storage and rf
// are as CreateDatabaseWithStorage's; the server refuses a buffered database with rf above 1.
func (c *Client) CreateDatabaseBuffered(ctx context.Context, name string, rf int32, storage string) (DatabaseInfo, error) {
	request := ringwire.RingAdminRequest{Cmd: ringwire.AdminCreateDatabase, Name: name, Storage: storage, Durability: ringwire.AdminDurabilityBuffered}
	if rf != 0 {
		request.RF = &rf
	}
	reply, err := c.admin(ctx, request)
	if err != nil {
		return DatabaseInfo{}, err
	}
	return databaseInfoOf(reply), nil
}

// SyncDatabase makes every write acknowledged to database so far durable on every member. It
// answers how many members confirmed; a member that is silent, behind or whose fsync failed is an
// UNAVAILABLE *Error that names it, and running it again is safe. A member that is silent or behind is
// asked again until the call's deadline; a member whose log failed an fsync is not, because it refuses
// until it restarts, and its refusal comes back at once. A call with no deadline waits the server's
// 30 s per member on top of Options.RequestTimeout.
func (c *Client) SyncDatabase(ctx context.Context, database string) (DatabaseSync, error) {
	reply, err := c.admin(ctx, ringwire.RingAdminRequest{Cmd: ringwire.AdminSyncDatabase, Database: database})
	if err != nil {
		return DatabaseSync{}, err
	}
	return DatabaseSync{ID: reply.DatabaseID, SyncedNodes: reply.SyncedNodes}, nil
}

// AlterDatabaseDurable makes a buffered database durable. The server syncs every member's log
// before it answers, even when the database is already durable; an UNAVAILABLE refusal means the
// sync did not finish, and the call is safe to run again. It is sent once and never resent.
func (c *Client) AlterDatabaseDurable(ctx context.Context, database string) (DatabaseSync, error) {
	reply, err := c.admin(ctx, ringwire.RingAdminRequest{Cmd: ringwire.AdminAlterDatabase, Database: database, Durability: ringwire.AdminDurabilityDurable})
	if err != nil {
		return DatabaseSync{}, err
	}
	return DatabaseSync{ID: reply.DatabaseID, SyncedNodes: reply.SyncedNodes}, nil
}

// CreateBucket declares bucket name in database with the given fields and caches its header.
// Repeating a create with the same fields returns the existing bucket; the same name with
// other fields is BUCKET_EXISTS.
func (c *Client) CreateBucket(ctx context.Context, database, name string, fields []FieldDecl) (BucketInfo, error) {
	return c.CreateBucketDeclared(ctx, database, name, BucketDeclaration{Fields: fields})
}

// CreateBucketExpiring is CreateBucket for a bucket that expires: expireField names the datetime
// field its documents expire at (empty for none) and a field's ExpirePath makes a fifoStore or
// lifoStore expire its elements at that path.
func (c *Client) CreateBucketExpiring(ctx context.Context, database, name, expireField string, fields []FieldDecl) (BucketInfo, error) {
	return c.CreateBucketDeclared(ctx, database, name, BucketDeclaration{ExpireField: expireField, Fields: fields})
}

// CreateBucketDeclared is CreateBucket for a bucket declared with any of its clauses, ordered indexes
// included.
func (c *Client) CreateBucketDeclared(ctx context.Context, database, name string, declaration BucketDeclaration) (BucketInfo, error) {
	fields := declaration.Fields
	declared := make([]ringwire.RingAdminField, len(fields))
	var paths map[string]string
	var aggregates []ringwire.AggregateDecl
	for i, field := range fields {
		declared[i] = ringwire.RingAdminField{Name: field.Name, Type: field.Type, Index: field.Index, Of: field.Of}
		for _, aggregate := range field.Aggregates {
			aggregates = append(aggregates, ringwire.AggregateDecl{Store: field.Name, Kind: aggregate.Kind, Field: aggregate.Field, By: aggregate.By})
		}
		if field.ExpirePath != "" {
			if paths == nil {
				paths = map[string]string{}
			}
			paths[field.Name] = field.ExpirePath
		}
	}
	reply, err := c.admin(ctx, ringwire.RingAdminRequest{Cmd: ringwire.AdminCreateBucket, Database: database, Name: name, Fields: declared,
		Indexes: adminIndexes(declaration.Indexes), Aggregates: aggregates, ExpireField: declaration.ExpireField, ExpirePaths: paths})
	if err != nil {
		return BucketInfo{}, err
	}
	return c.remember(bucketInfoOf(database, name, reply)), nil
}

// AlterChange is what AlterBucket changes: fields to add and drop, the expiry, and indexes to add and
// drop. A name appears once in the whole change.
type AlterChange struct {
	Add  []FieldDecl
	Drop []string
	// SetExpire names the datetime field to expire documents at; DropExpire removes the bucket's
	// expiry. At most one of them.
	SetExpire  string
	DropExpire bool
	// AddIndex names declared fields to index. The call returns once the build has started, and
	// DescribeBucket shows how far it is; until it is done a List or a Count reads the documents
	// and answers the same.
	AddIndex []IndexAdd
	// AddIndexes declares ordered indexes. A bucket that holds documents takes no new ordered index
	// and drops none (INDEX_BUILD_LATER).
	AddIndexes []IndexDecl
	// DropIndexes names what stops being indexed: an ordered index by its name, or an indexed field,
	// whose values stay.
	DropIndexes []string
}

// IndexAdd is one declared field to index.
type IndexAdd struct {
	Field string
	// Unique asks for an index that refuses a second document with the same value. Two documents that
	// already share one end the build: the same change sent again answers DUPLICATE_KEY with both, and
	// removes the index.
	Unique bool
}

// AlterBucket adds, drops and indexes fields of bucket name in database and returns the declaration
// in force afterwards, which it also caches as the bucket's header. Adding a field rewrites no
// document; a dropped field's values are deleted in the background and read as unset at once.
// A field's type never changes (INVALID_ARGUMENT), and an added field with Aggregates or an
// ExpirePath is refused before anything is sent, because an alter cannot declare them. It is safe to repeat: the same alter run
// again changes nothing, and run after an interrupted one it finishes that one.
func (c *Client) AlterBucket(ctx context.Context, database, name string, change AlterChange) (BucketInfo, error) {
	added := make([]ringwire.RingAdminField, len(change.Add))
	for i, field := range change.Add {
		// An alter carries a field's name, type, index and "of" only: sending the field without the
		// rest would report success for aggregates or an expiry that were never declared.
		if len(field.Aggregates) > 0 {
			return BucketInfo{}, refuse(ringwire.CodeInvalidArgument, "alter bucket %s.%s cannot add field %q with aggregates: an alter adds a field's name, type, index and of only, and nothing was sent. Declare the aggregates when the bucket is created (CreateBucket), or add the field without them", database, name, field.Name)
		}
		if field.ExpirePath != "" {
			return BucketInfo{}, refuse(ringwire.CodeInvalidArgument, "alter bucket %s.%s cannot add field %q with ExpirePath %q: an alter adds a field's name, type, index and of only, and nothing was sent. Declare the expiry path when the bucket is created (CreateBucketExpiring), or add the field without it", database, name, field.Name, field.ExpirePath)
		}
		added[i] = ringwire.RingAdminField{Name: field.Name, Type: field.Type, Index: field.Index, Of: field.Of}
	}
	dropped := change.Drop
	if dropped == nil {
		dropped = []string{}
	}
	var indexed []ringwire.RingAdminFieldIndex
	for _, asked := range change.AddIndex {
		indexed = append(indexed, ringwire.RingAdminFieldIndex(asked))
	}
	reply, err := c.admin(ctx, ringwire.RingAdminRequest{Cmd: ringwire.AdminAlterBucket, Database: database, Bucket: name, Add: added, Drop: dropped, ExpireField: change.SetExpire, DropExpire: change.DropExpire,
		Indexes: adminIndexes(change.AddIndexes), AddIndex: indexed, DropIndexes: change.DropIndexes})
	if err != nil {
		return BucketInfo{}, err
	}
	return c.remember(bucketInfoOf(database, name, reply)), nil
}

// DropBucket drops bucket name of database and its documents, and forgets the bucket's cached
// header. It returns as soon as the bucket is dropping: it stops answering (BUCKET_DROPPING), its
// documents are deleted in the background by the node, and the name is free to create again when
// that is done (show buckets lists the bucket as dropping until then, and a create of the name
// is BUCKET_EXISTS). Nothing the caller does after this returns, closing the connection
// included, stops the deletion. A bucket that is not there is a NOT_FOUND *Error, which is also
// what a drop that finished answers when it is repeated. It is safe to repeat while the bucket is
// dropping. DropBucket drops whatever bucket the name carries, and its reply's id is not returned
// here, so a drop RETRIED after the first one completed and the name was created again drops the
// NEW bucket: a caller that cannot tell must use DropBucketExpecting with the id it holds.
//
// confirm is the name again, typed by the caller: the caller passes the name and nothing fills it
// in, so a drop that reads its target from a variable cannot hit the wrong bucket by passing the
// same variable twice without noticing. A confirm that is empty or is not name byte for byte is
// refused before anything is sent, and nothing is dropped.
func (c *Client) DropBucket(ctx context.Context, database, name, confirm string) error {
	return c.dropBucket(ctx, database, name, confirm, 0)
}

func (c *Client) dropBucket(ctx context.Context, database, name, confirm string, expect uint64) error {
	if _, err := c.admin(ctx, ringwire.RingAdminRequest{Cmd: ringwire.AdminDropBucket, Database: database, Bucket: name, Confirm: confirm, ExpectBucketID: expect}); err != nil {
		return err
	}
	c.headers.forget(database, name)
	return nil
}

// DropBucketExpecting is DropBucket for a caller that holds the id of the bucket it means, from
// a describe or a create: if the name now carries another id, because the bucket was dropped and
// created again, nothing is dropped and the call is refused. confirm is the name again, as in
// [Client.DropBucket]: the caller passes the name and nothing fills it in.
func (c *Client) DropBucketExpecting(ctx context.Context, database, name, confirm string, expect uint64) error {
	return c.dropBucket(ctx, database, name, confirm, expect)
}

// DropDatabase drops database name with every bucket, document and store in it, and forgets the
// cached headers of its buckets. It returns once the drop is committed: the name is free to
// create again at once, and the servers delete the documents in the background. There is no
// undo, and nothing the caller does after this returns stops the deletion. A database that is
// not there is a NOT_FOUND *Error. No user, grant or login changes: the result counts the grants
// that still name the database, and a database created later under the name takes them on.
//
// confirm is the name again, typed by the caller: the caller passes the name and nothing fills it
// in. A confirm that is empty or is not name byte for byte is refused before anything is sent,
// and nothing is dropped.
//
// It is sent once and never repeated by the driver. After an error whose outcome is unknown
// ([IsUnknownOutcome]), look at [Client.ShowDatabases] before calling it again: a drop repeated
// after the first one committed and the name was created again drops the NEW database. The
// server takes the command at cluster version 9; an older one answers that drop_database is not
// an admin command and drops nothing.
func (c *Client) DropDatabase(ctx context.Context, name, confirm string) (DropDatabaseResult, error) {
	reply, err := c.admin(ctx, ringwire.RingAdminRequest{Cmd: ringwire.AdminDropDatabase, Database: name, Confirm: confirm})
	if err != nil {
		return DropDatabaseResult{}, err
	}
	c.headers.forgetDatabase(name)
	return DropDatabaseResult{DatabaseID: reply.DatabaseID, GrantsKept: reply.GrantsKept, LoginsKept: reply.LoginsKept}, nil
}

// DescribeBucket reads the declaration in force and refreshes the cached header.
func (c *Client) DescribeBucket(ctx context.Context, database, name string) (BucketInfo, error) {
	reply, err := c.admin(ctx, ringwire.RingAdminRequest{Cmd: ringwire.AdminDescribeBucket, Database: database, Bucket: name})
	if err != nil {
		return BucketInfo{}, err
	}
	return c.remember(bucketInfoOf(database, name, reply)), nil
}

// ShowBuckets lists one page of the buckets of database in name-slot order. A page can hold
// fewer buckets than the limit; keep asking with the returned Cursor while More is true.
func (c *Client) ShowBuckets(ctx context.Context, database string, page PageRequest) (BucketPage, error) {
	request := ringwire.RingAdminRequest{Cmd: ringwire.AdminShowBuckets, Database: database, Cursor: page.Cursor}
	if page.Limit != 0 {
		request.Limit = &page.Limit
	}
	reply, err := c.admin(ctx, request)
	if err != nil {
		return BucketPage{}, err
	}
	out := BucketPage{Buckets: make([]BucketSummary, len(reply.Buckets)), More: reply.More, Cursor: reply.Cursor}
	for i, listed := range reply.Buckets {
		out.Buckets[i] = BucketSummary{Name: listed.Name, ID: listed.BucketID, State: listed.State}
	}
	return out, nil
}

// ShowDatabases lists one page of the databases this session may see, by name. A session with
// no role on any database gets an empty page and no error. Keep asking with the returned
// Cursor while More is true.
func (c *Client) ShowDatabases(ctx context.Context, page PageRequest) (DatabasePage, error) {
	request := ringwire.RingAdminRequest{Cmd: ringwire.AdminShowDatabases, Cursor: page.Cursor}
	if page.Limit != 0 {
		request.Limit = &page.Limit
	}
	reply, err := c.admin(ctx, request)
	if err != nil {
		return DatabasePage{}, err
	}
	out := DatabasePage{Databases: make([]DatabaseSummary, len(reply.Databases)), More: reply.More, Cursor: reply.Cursor}
	for i, listed := range reply.Databases {
		out.Databases[i] = DatabaseSummary{Name: listed.Name, ID: listed.DatabaseID, RF: listed.RF, Encrypted: listed.Encryption}
	}
	return out, nil
}

// AlterDatabase raises database's replication factor to rf. The server owns every rule (a factor is only
// raised, it needs enough ranked members, the session needs the cluster-manager role) and names the one a
// request breaks in its refusal. The call is sent once and never resent: the server answers the same factor
// again as no change, and a retry after a lost reply is a new proposal the caller chooses to make.
func (c *Client) AlterDatabase(ctx context.Context, database string, rf int32) (DatabaseAlter, error) {
	reply, err := c.admin(ctx, ringwire.RingAdminRequest{Cmd: ringwire.AdminAlterDatabase, Database: database, RF: &rf})
	if err != nil {
		return DatabaseAlter{}, err
	}
	return DatabaseAlter{ID: reply.DatabaseID, RF: reply.RF, WasRF: reply.WasRF, CopiesReady: reply.CopiesReady, CopiesTotal: reply.CopiesTotal, SyncedNodes: reply.SyncedNodes}, nil
}

// DescribeDatabase reads a database's id and replication factor and one page of its buckets,
// paged as ShowBuckets is. A database that does not exist and one the session has no role on
// are the same PERMISSION_DENIED *Error.
func (c *Client) DescribeDatabase(ctx context.Context, database string, page PageRequest) (DatabaseDescription, error) {
	request := ringwire.RingAdminRequest{Cmd: ringwire.AdminDescribeDatabase, Database: database, Cursor: page.Cursor}
	if page.Limit != 0 {
		request.Limit = &page.Limit
	}
	reply, err := c.admin(ctx, request)
	if err != nil {
		return DatabaseDescription{}, err
	}
	out := DatabaseDescription{Name: reply.Name, ID: reply.DatabaseID, RF: reply.RF, Storage: reply.Storage, Durability: reply.Durability, Encrypted: reply.Encryption,
		MemoryBytes: reply.MemoryBytes, MemoryCapBytes: reply.MemoryCapBytes, CopiesReady: reply.CopiesReady, CopiesTotal: reply.CopiesTotal, Buckets: make([]BucketSummary, len(reply.Buckets)),
		More: reply.More, Cursor: reply.Cursor}
	for i, listed := range reply.Buckets {
		out.Buckets[i] = BucketSummary{Name: listed.Name, ID: listed.BucketID, State: listed.State}
	}
	return out, nil
}

func adminIndexes(indexes []IndexDecl) []ringwire.RingAdminIndex {
	var declared []ringwire.RingAdminIndex
	for _, index := range indexes {
		asked := ringwire.RingAdminIndex{Name: index.Name}
		for _, component := range index.Components {
			asked.Components = append(asked.Components, ringwire.RingAdminIndexComponent(component))
		}
		declared = append(declared, asked)
	}
	return declared
}

func bucketInfoOf(database, name string, reply ringwire.RingAdminReply) BucketInfo {
	info := BucketInfo{Database: database, Name: name, ID: reply.BucketID, State: reply.State,
		DeclVersion: reply.DeclVersion, SchemaVersionSeen: reply.SchemaVersionSeen, Fields: make([]FieldInfo, len(reply.Fields))}
	for i, field := range reply.Fields {
		info.Fields[i] = FieldInfo{ID: field.ID, Name: field.Name, Type: field.Type, Index: field.Index,
			IndexState: field.IndexState, IndexBuilt: field.IndexBuilt, IndexFailure: field.IndexFailure, Of: field.Of}
	}
	for _, index := range reply.Indexes {
		described := IndexInfo{ID: index.ID, Name: index.Name, State: index.State}
		for _, component := range index.Components {
			described.Components = append(described.Components, IndexComponent(component))
		}
		if index.State == ringwire.AdminIndexBuilding {
			described.Built = reply.OrderedBuilt
		}
		info.Indexes = append(info.Indexes, described)
	}
	info.GlobalIndexes = reply.GlobalIndexes
	info.ExpireField = reply.ExpireField
	info.ExpirePending, info.ExpirePendingMore = reply.ExpirePending, reply.ExpirePendingMore
	for _, store := range reply.ExpireStores {
		info.ExpireStores = append(info.ExpireStores, ExpireStoreInfo{Field: store.Field, Path: store.Path})
	}
	for _, aggregate := range reply.Aggregates {
		info.Aggregates = append(info.Aggregates, AggregateInfo{Store: aggregate.Store, ID: aggregate.ID, Kind: aggregate.Kind, Field: aggregate.Field, By: aggregate.By, State: aggregate.State})
	}
	return info
}

// headerShardBits sets the number of locks the header cache is split over: 16. A process
// that names many buckets from many goroutines then waits on a sixteenth of the lookups
// instead of all of them, and the cost is fixed per client (16 locks and 16 maps), never
// per bucket.
const headerShardBits = 4

const headerShards = 1 << headerShardBits

// headerName is the key of a cached header. It is a struct of the two names rather than
// one joined string so that a lookup, which every keyed call makes, allocates nothing.
type headerName struct{ database, bucket string }

type headerShard struct {
	lock    sync.RWMutex
	headers map[headerName]BucketInfo
}

// headerCache holds the declaration of every bucket the client has described, by name.
// A stored BucketInfo is never changed, only replaced, so a reader may keep the copy it
// got. Storing, reading and forgetting one header each take one shard lock and one map
// operation whatever the number of buckets cached: nothing on a request's path walks or copies
// the cache (forgetDatabase, after a database is dropped, is the one walk).
type headerCache struct {
	shards [headerShards]headerShard
}

// shard picks the lock of name with FNV-1a over both names (a zero byte between them, as
// no name holds one). The top bits choose, because FNV-1a mixes them best.
func (cache *headerCache) shard(name headerName) *headerShard {
	const offset, prime = 14695981039346656037, 1099511628211
	hash := uint64(offset)
	for i := 0; i < len(name.database); i++ {
		hash = (hash ^ uint64(name.database[i])) * prime
	}
	hash *= prime // the zero byte: x ^ 0 is x
	for i := 0; i < len(name.bucket); i++ {
		hash = (hash ^ uint64(name.bucket[i])) * prime
	}
	return &cache.shards[hash>>(64-headerShardBits)]
}

func (cache *headerCache) store(info BucketInfo) {
	name := headerName{database: info.Database, bucket: info.Name}
	shard := cache.shard(name)
	shard.lock.Lock()
	if shard.headers == nil {
		shard.headers = map[headerName]BucketInfo{}
	}
	shard.headers[name] = info
	shard.lock.Unlock()
}

func (cache *headerCache) load(database, bucket string) (BucketInfo, bool) {
	name := headerName{database: database, bucket: bucket}
	shard := cache.shard(name)
	shard.lock.RLock()
	info, ok := shard.headers[name]
	shard.lock.RUnlock()
	return info, ok
}

func (cache *headerCache) forget(database, bucket string) {
	name := headerName{database: database, bucket: bucket}
	shard := cache.shard(name)
	shard.lock.Lock()
	delete(shard.headers, name)
	shard.lock.Unlock()
}

// forgetDatabase drops every cached header of database. It is the one walk of the cache outside
// tests: a database's buckets hash to every shard, so a drop of the database visits each header
// this client has cached, once, and only a DropDatabase that the server accepted runs it.
func (cache *headerCache) forgetDatabase(database string) {
	for i := range cache.shards {
		shard := &cache.shards[i]
		shard.lock.Lock()
		for name := range shard.headers {
			if name.database == database {
				delete(shard.headers, name)
			}
		}
		shard.lock.Unlock()
	}
}

// perShard is how many headers each shard holds. It walks the cache, so it is for tests.
func (cache *headerCache) perShard() [headerShards]int {
	var counts [headerShards]int
	for i := range cache.shards {
		shard := &cache.shards[i]
		shard.lock.RLock()
		counts[i] = len(shard.headers)
		shard.lock.RUnlock()
	}
	return counts
}

func (c *Client) remember(info BucketInfo) BucketInfo {
	c.headers.store(info)
	return info
}

func (c *Client) cachedHeader(database, name string) (BucketInfo, bool) {
	return c.headers.load(database, name)
}

// DescribeNode reads the facts of the node this connection is on: id, build, uptime, its
// state in the cluster, the cluster's size, epoch and leader, the default replication factor,
// whether it is serving, its catch-up state (NodeDescription.CatchUp, nil from a server that sends
// none) and, when the server can read it, the machine. Any authenticated
// session may ask. A server older than the command refuses it with an INVALID_ARGUMENT *Error.
func (c *Client) DescribeNode(ctx context.Context) (NodeDescription, error) {
	reply, err := c.admin(ctx, ringwire.RingAdminRequest{Cmd: ringwire.AdminDescribeNode})
	if err != nil {
		return NodeDescription{}, err
	}
	node := reply.Node
	if node == nil {
		return NodeDescription{}, unreadable("the server answered describe_node without the node. Check that the server is a hoarddb server of this version")
	}
	out := NodeDescription{NodeID: node.NodeID, Version: node.Version, UptimeMS: node.UptimeMS, MemberState: node.MemberState, Members: node.Members,
		Voters: node.Voters, Epoch: node.Epoch, Leader: node.Leader, DefaultRF: node.DefaultRF, Serving: node.Serving,
		StateRange: node.StateRange, RefusedPeers: node.RefusedPeers, ClusterVersion: node.ClusterVersion,
		KeyID: node.KeyID, ClusterIdentity: node.ClusterIdentity, PasswordKey: node.PasswordKey, StaleReads: node.StaleReads}
	if catchUp := node.CatchUp; catchUp != nil {
		out.CatchUp = &CatchUp{PairsBehind: catchUp.PairsBehind, Held: catchUp.Held, Seeding: catchUp.Seeding, Checked: catchUp.Checked}
	}
	out.Waiting, out.WaitingFor, out.WaitingLeftMS = node.Waiting, node.WaitingFor, node.WaitingLeftMS
	for _, wait := range node.WaitingMembers {
		out.WaitingMembers = append(out.WaitingMembers, WaitingMember(wait))
	}
	if host := node.Host; host != nil {
		out.Host = &HostDescription{CPUs: host.CPUs, HostCPUs: host.HostCPUs, MemUsed: host.MemUsed, MemTotal: host.MemTotal, MemSource: host.MemSource}
		if host.Load != nil {
			out.Host.Load = &Load{One: host.Load.One, Five: host.Load.Five, Fifteen: host.Load.Fifteen}
		}
		if host.Process != nil {
			out.Host.Process = &ProcessMemory{Used: host.Process.Used, Limit: host.Process.Limit}
		}
	}
	return out, nil
}

// SeedingStatus reads the slot pulls of the node this connection is on: the ones placed,
// seeding, stalled and retired, ordered by database then slot. It needs the cluster-manager
// role; any other session gets the one PERMISSION_DENIED *Error of the admin commands.
func (c *Client) SeedingStatus(ctx context.Context, query SeedingQuery) (SeedingPage, error) {
	request := ringwire.RingAdminRequest{Cmd: ringwire.AdminSeedingStatus, Database: query.Database, Cursor: query.Page.Cursor}
	if query.Slot != nil {
		slot, err := seedingSlot(*query.Slot)
		if err != nil {
			return SeedingPage{}, err
		}
		request.Slot = &slot
	}
	if query.Page.Limit != 0 {
		request.Limit = &query.Page.Limit
	}
	reply, err := c.admin(ctx, request)
	if err != nil {
		return SeedingPage{}, err
	}
	if reply.Seeding == nil {
		return SeedingPage{}, unreadable("the server answered seeding_status without rows. Check that the server is a hoarddb server of this version")
	}
	page := SeedingPage{Rows: make([]SeedingRow, len(reply.Seeding.Rows)), More: reply.Seeding.More, Cursor: reply.Seeding.Cursor}
	for i, row := range reply.Seeding.Rows {
		page.Rows[i] = SeedingRow{Database: row.Database, Slot: int(row.Slot), State: row.State, Source: row.Source, BytesDone: row.BytesDone,
			BytesKnown: row.BytesKnown, Entries: row.Entries, Idle: time.Duration(row.IdleMS) * time.Millisecond, Refusal: row.Refusal}
	}
	return page, nil
}

// SeedingRetry restarts the pull of one slot of a database on the node this connection is on,
// from a fresh cut. A slot with no seeding record is a SEED_NOT_HELD *Error that names the fix.
func (c *Client) SeedingRetry(ctx context.Context, database string, slot int) error {
	return c.seedingAction(ctx, ringwire.AdminSeedingRetry, database, slot, false)
}

// SeedingForget removes the retired record of one slot and keeps its range, so the slot seeds
// from scratch the next time it is in the node's copy set. A record that is not retired is a
// SEED_HELD *Error and nothing changes; no record is SEED_NOT_HELD. A retired record that no
// other member has confirmed a copy of is also SEED_HELD, because this node may hold the only copy of
// the slot's data; anyway goes ahead with that forget.
func (c *Client) SeedingForget(ctx context.Context, database string, slot int, anyway bool) error {
	return c.seedingAction(ctx, ringwire.AdminSeedingForget, database, slot, anyway)
}

func (c *Client) seedingAction(ctx context.Context, cmd, database string, slot int, anyway bool) error {
	wireSlot, err := seedingSlot(slot)
	if err != nil {
		return err
	}
	reply, err := c.admin(ctx, ringwire.RingAdminRequest{Cmd: cmd, Database: database, Slot: &wireSlot, Anyway: anyway})
	if err != nil {
		return err
	}
	if reply.Seeding == nil {
		return unreadable("the server answered %s without the slot. Check that the server is a hoarddb server of this version", cmd)
	}
	return nil
}

// seedingSlot checks a slot against the 8192 a database has, so a slot that does not fit the
// wire's int32 is refused instead of being cut down to another slot.
func seedingSlot(slot int) (int32, error) {
	if slot < 0 || slot > 8191 {
		return 0, refuse(ringwire.CodeInvalidArgument, "slot %d is outside 0 to 8191. Send a slot 'status seeding' lists", slot)
	}
	return int32(slot), nil
}

// MembershipResult is what the membership calls answer: the committed position of the change and the
// server's account of it, which a front end prints as it is.
type MembershipResult struct {
	// Epoch and StateSeq are the committed position.
	Epoch, StateSeq int64
	// Result is the server's line. JoinToken and ReplaceNode answer several, separated by \n.
	Result string
}

// JoinTokenStatement is one join-token request: a new token unless List or Revoke is set. The zero value
// asks for a token that admits one data node within the server's default of 1 hour.
type JoinTokenStatement struct {
	// Witness asks for a token that admits a witness, which votes and holds no data.
	Witness bool
	// TTL is how long the new token lasts: whole seconds, from 1 minute to 24 hours. Zero is the default.
	TTL time.Duration
	// List reads the tokens the cluster holds, and is set alone.
	List bool
	// Revoke is the id of an unused token to cancel, as List shows it, and is set alone.
	Revoke string
}

// JoinToken makes the token a new node joins with, lists the cluster's tokens or cancels an unused one.
// Result is the server's answer in one or more lines. The last line of a new token's answer is the command
// that starts the node with it:
//
//	token, err := client.JoinToken(ctx, ring.JoinTokenStatement{})
//	fmt.Println(token.Result) // run its last line on the new machine
//
// That line holds the token's secret and is the only place it is shown, so do not log it. A lost answer is
// an unknown outcome: list the tokens, revoke the one nobody read and ask again.
func (c *Client) JoinToken(ctx context.Context, statement JoinTokenStatement) (MembershipResult, error) {
	if statement.TTL%time.Second != 0 {
		return MembershipResult{}, refuse(ringwire.CodeInvalidArgument, "a join token lasts whole seconds and TTL is %s. Send a TTL such as time.Hour, or 0 for the default of 1 hour", statement.TTL)
	}
	return c.membership(ctx, ringwire.RingAdminRequest{Cmd: ringwire.AdminJoinToken, Witness: statement.Witness,
		TTLSeconds: int64(statement.TTL / time.Second), List: statement.List, Revoke: statement.Revoke})
}

// Promote makes member id a voter, if the cluster has a free voter slot. A member that already
// votes is answered with the facts and nothing changes.
func (c *Client) Promote(ctx context.Context, id string) (MembershipResult, error) {
	return c.membership(ctx, ringwire.RingAdminRequest{Cmd: ringwire.AdminPromote, NodeID: id})
}

// Leave starts the orderly departure of member id from the cluster this connection is on. The
// result is the position the start committed at, not the end of the departure.
func (c *Client) Leave(ctx context.Context, id string) (MembershipResult, error) {
	return c.membership(ctx, ringwire.RingAdminRequest{Cmd: ringwire.AdminLeave, NodeID: id})
}

// CancelLeave cancels the departure of member id that was already started, so the member stays
// and the copies made for its leave are deleted.
func (c *Client) CancelLeave(ctx context.Context, id string) (MembershipResult, error) {
	return c.membership(ctx, ringwire.RingAdminRequest{Cmd: ringwire.AdminLeave, NodeID: id, Cancel: true})
}

// RemoveNode removes member id, which must be down or dead; a member that is up leaves with
// Leave. When acceptLoss is set, the accept_loss member is sent: remove the member even though it
// held the only copy of some pairs, whose documents are then lost. Without acceptLoss the leader
// refuses that removal and names the pairs.
func (c *Client) RemoveNode(ctx context.Context, id string, acceptLoss bool) (MembershipResult, error) {
	return c.membership(ctx, ringwire.RingAdminRequest{Cmd: ringwire.AdminRemoveNode, NodeID: id, AcceptLoss: acceptLoss})
}

// ReplaceNode makes a join token bound to member id, which must be down or dead: a node started under the
// same node id, at the same address, with an empty ring directory and the last line of Result takes the
// member's place. As with
// JoinToken, that line holds the token's secret. When acceptLoss is set, the member is replaced even though
// it held the only copy of some pairs, whose documents are then lost. Without acceptLoss the leader refuses
// that replacement and says so.
func (c *Client) ReplaceNode(ctx context.Context, id string, acceptLoss bool) (MembershipResult, error) {
	return c.membership(ctx, ringwire.RingAdminRequest{Cmd: ringwire.AdminReplaceNode, NodeID: id, AcceptLoss: acceptLoss})
}

// UpgradeRow is one member of an UpgradeReport. A member that did not answer has an empty Build
// and Min and Max of 0, and says why in Reason.
type UpgradeRow struct {
	// Node is the member's node id; Build is the build it reported.
	Node, Build string
	// Min and Max are the lowest and highest cluster version the member can run.
	Min, Max int
	// Ready is true when the member can run the report's NextVersion; Reason says why not.
	Ready  bool
	Reason string
}

// UpgradeReport is what every member of the cluster can run, as the node this connection is on
// asked them just now.
type UpgradeReport struct {
	// ClusterVersion is the version the cluster runs. NextVersion is the highest version a member
	// that answered can run when it is above ClusterVersion, else 0. CommonVersion is the lowest
	// version every member can run when every member answered, else 0.
	ClusterVersion, NextVersion, CommonVersion int
	// Omitted is the members left out of Rows (at most 64 are sent, the not-ready ones first).
	// Total is every member the report is about (the rows plus Omitted) and Ready the members of
	// them that can run NextVersion.
	Omitted, Ready, Total int
	Rows                  []UpgradeRow
}

// UpgradeStatus asks the node this connection is on what every member of the cluster can run. It
// needs the cluster-manager role and changes nothing, so it is sent again on a refusal that passes
// by itself.
func (c *Client) UpgradeStatus(ctx context.Context) (UpgradeReport, error) {
	reply, err := c.admin(ctx, ringwire.RingAdminRequest{Cmd: ringwire.AdminUpgradeStatus})
	if err != nil {
		return UpgradeReport{}, err
	}
	upgrade := reply.Upgrade
	if upgrade == nil {
		return UpgradeReport{}, unreadable("the server answered upgrade_status without a report. Check that the server is a hoarddb server of this version")
	}
	report := UpgradeReport{ClusterVersion: int(upgrade.ClusterVersion), NextVersion: int(upgrade.NextVersion), CommonVersion: int(upgrade.CommonVersion),
		Omitted: int(upgrade.Omitted), Ready: int(upgrade.Ready), Total: int(upgrade.Total), Rows: make([]UpgradeRow, len(upgrade.Members))}
	for i, member := range upgrade.Members {
		report.Rows[i] = UpgradeRow{Node: member.NodeID, Build: member.Build, Min: int(member.Min), Max: int(member.Max), Ready: member.Ready, Reason: member.Reason}
	}
	return report, nil
}

// Finalize moves the cluster version to to, once every member can run it. It cannot be undone and
// needs the root role. It is sent once and never repeated by the driver: a lost reply surfaces as
// an unknown outcome, and running the same finalize again is safe (a finalize that did commit is
// answered with "the cluster already runs version <to>").
func (c *Client) Finalize(ctx context.Context, to int) (MembershipResult, error) {
	if to < 1 || to > 255 {
		return MembershipResult{}, refuse(ringwire.CodeInvalidArgument, "a cluster version is 1 to 255 and finalize was asked for %d. Send the version 'status upgrade' says every member can run", to)
	}
	return c.membership(ctx, ringwire.RingAdminRequest{Cmd: ringwire.AdminFinalize, To: int32(to)})
}

// ClusterChange is what AlterCluster changes. Each setting pointer names a new value; nil leaves
// that setting alone. Reset names settings returned to their defaults (for example "probe_interval_ms").
// StaleReads true lets a ready copy answer every read by id, as Local does for one read. A change
// that sets and resets nothing is refused.
type ClusterChange struct {
	StaleReads      *bool
	HeartbeatMS     *int64
	StepDownMS      *int64
	FailoverMS      *int64
	DeadMS          *int64
	ProbeIntervalMS *int64
	ProbeTimeoutMS  *int64
	ProbeFailures   *int32
	Reset           []string
}

// ClusterSetting is one cluster setting as AlterCluster's reply reads it: Value after the commit,
// Was before it, Default the value a new cluster runs on, and Source "set" when Value differs from
// Default, otherwise "default".
type ClusterSetting struct {
	Key     string
	Value   any
	Was     any
	Default any
	Source  string
}

// ClusterSettings is AlterCluster's answer: the node that answered, the state it read the values
// from, and one row per setting it changed.
type ClusterSettings struct {
	Node     string
	StateSeq int64
	Settings []ClusterSetting
}

// AlterCluster changes committed cluster settings; every member applies them. It needs the
// cluster-manager role on every database (cluster-manager@*). It is sent once and never repeated
// by the driver: a lost reply surfaces as an unknown outcome, and ShowClusterSettings or
// DescribeNode then reads the state back (NodeDescription.StaleReads for stale_reads).
func (c *Client) AlterCluster(ctx context.Context, change ClusterChange) (ClusterSettings, error) {
	set := map[string]any{}
	addBool := func(key string, value *bool) {
		if value != nil {
			set[key] = *value
		}
	}
	addInt64 := func(key string, value *int64) {
		if value != nil {
			set[key] = *value
		}
	}
	addBool("stale_reads", change.StaleReads)
	addInt64("heartbeat_ms", change.HeartbeatMS)
	addInt64("step_down_ms", change.StepDownMS)
	addInt64("failover_ms", change.FailoverMS)
	addInt64("dead_ms", change.DeadMS)
	addInt64("probe_interval_ms", change.ProbeIntervalMS)
	addInt64("probe_timeout_ms", change.ProbeTimeoutMS)
	if change.ProbeFailures != nil {
		set["probe_failures"] = *change.ProbeFailures
	}
	if len(set) == 0 && len(change.Reset) == 0 {
		return ClusterSettings{}, refuse(ringwire.CodeInvalidArgument, "AlterCluster was given no setting to change. Set one of the ClusterChange settings or Reset")
	}
	order := ringwire.ClusterSettingNames()
	reset := append([]string(nil), change.Reset...)
	rank := func(key string) int {
		if at := slices.Index(order, key); at >= 0 {
			return at
		}
		return len(order)
	}
	slices.SortStableFunc(reset, func(a, b string) int { return rank(a) - rank(b) })
	reply, err := c.admin(ctx, ringwire.RingAdminRequest{Cmd: ringwire.AdminAlterCluster, ClusterSet: set, ClusterReset: reset})
	if err != nil {
		return ClusterSettings{}, err
	}
	answer := reply.Settings
	if answer == nil {
		return ClusterSettings{}, unreadable("the server answered alter_cluster without its settings. Check that the server is a hoarddb server of this version")
	}
	out := ClusterSettings{Node: answer.NodeID, StateSeq: answer.StateSeq, Settings: make([]ClusterSetting, len(answer.Rows))}
	for i, row := range answer.Rows {
		out.Settings[i] = ClusterSetting(row)
	}
	return out, nil
}

// ShowClusterSettings reads the eight committed cluster settings as the node this connection is
// on has applied them. Any session with an identity may ask. Was is nil on every row.
func (c *Client) ShowClusterSettings(ctx context.Context) (ClusterSettings, error) {
	reply, err := c.admin(ctx, ringwire.RingAdminRequest{Cmd: ringwire.AdminShowClusterSettings})
	if err != nil {
		return ClusterSettings{}, err
	}
	answer := reply.Settings
	if answer == nil {
		return ClusterSettings{}, unreadable("the server answered show_cluster_settings without its settings. Check that the server is a hoarddb server of this version")
	}
	out := ClusterSettings{Node: answer.NodeID, StateSeq: answer.StateSeq, Settings: make([]ClusterSetting, len(answer.Rows))}
	for i, row := range answer.Rows {
		out.Settings[i] = ClusterSetting(row)
	}
	return out, nil
}

// MemberInfo is one committed member of the cluster as ShowMembers reports it. DownMS is how long
// the answering node has seen a down member down, and is 0 for every other state.
type MemberInfo struct {
	ID            string
	State         string
	DownMS        int64
	DownMSMinimum bool
}

// MemberList is ShowMembers's answer: the node that answered, the state sequence it answered
// from, and every committed member in id order.
type MemberList struct {
	NodeID   string
	StateSeq int64
	Members  []MemberInfo
}

// ShowMembers lists every committed member of the cluster in id order with its state and, for a
// down member, how long the answering node has seen it down. Any session with an identity may ask.
func (c *Client) ShowMembers(ctx context.Context) (MemberList, error) {
	reply, err := c.admin(ctx, ringwire.RingAdminRequest{Cmd: ringwire.AdminShowMembers})
	if err != nil {
		return MemberList{}, err
	}
	answer := reply.Members
	if answer == nil {
		return MemberList{}, unreadable("the server answered show_members without its members. Check that the server is a hoarddb server of this version")
	}
	out := MemberList{NodeID: answer.NodeID, StateSeq: answer.StateSeq, Members: make([]MemberInfo, len(answer.Members))}
	for i, row := range answer.Members {
		member := MemberInfo{ID: row.ID, State: row.State, DownMSMinimum: row.DownMSMinimum}
		if row.DownMS != nil {
			member.DownMS = *row.DownMS
		}
		out.Members[i] = member
	}
	return out, nil
}

func (c *Client) membership(ctx context.Context, request ringwire.RingAdminRequest) (MembershipResult, error) {
	reply, err := c.admin(ctx, request)
	if err != nil {
		return MembershipResult{}, err
	}
	if reply.Membership == nil {
		return MembershipResult{}, unreadable("the server answered %s without a result. Check that the server is a hoarddb server of this version", request.Cmd)
	}
	return MembershipResult{Epoch: reply.Membership.Epoch, StateSeq: reply.Membership.StateSeq, Result: reply.Membership.Result}, nil
}

// notAppliedRefusal is true for the server's UNAVAILABLE that says nothing was written, as
// callRepeatingCreate leaves it only when every attempt of the create said so.
func notAppliedRefusal(err error) bool {
	refusal := unavailableRefusal(err)
	return refusal != nil && refusal.Outcome == ringwire.WriteNotApplied && !declaredUnknownOutcome(err)
}

// withoutRequestIDAdvice rewrites the text of a lost answer for an admin command that takes no
// WithRequestID: the link's text tells the caller to pass one, which only the user commands and
// the keyed writes can. err is returned unchanged when it is not a lost answer.
func withoutRequestIDAdvice(err error, cmd string, id [16]byte) error {
	var unanswered *noAnswerError
	if !errors.As(err, &unanswered) {
		return err
	}
	return &noAnswerError{cause: fmt.Errorf("ring: no answer to %s (request id %x) before the deadline, so the server may or may not have applied it. "+
		"%s: %w", cmd, id, afterUnknownAdmin(cmd), errors.Unwrap(unanswered.cause))}
}
