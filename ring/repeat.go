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
	mathrand "math/rand/v2"
	"time"

	ringwire "github.com/hoarddb/hoarddb-wire"

	"github.com/hoarddb/hoarddb-go/hoarddbwire"
)

// The refusals a lone keyed call is sent again after, by the driver itself: NO_QUORUM,
// LEASE_LAPSED, DECL_UNAVAILABLE and UNAVAILABLE. The first two are brief and node-wide (a lease
// round that ran late, an election) and are decided at admission, before the request takes
// effect. The third is a node that could not read the bucket's declaration in time; its text says
// "Nothing was written" and to send the write again, so the driver retries it like the other two,
// bounded by the call's deadline. A read, and a write that repeats to the same effect, is sent
// again after any of the four under the same request id until the caller's deadline.
//
// UNAVAILABLE is the one that does not always promise nothing was written: on the ring surface the
// server also answers it for a write that is already applied or whose apply failed
// (cluster/wire/ringserve.go:ringRefusalOf, cluster/wire/writepath.go:notSyncedAnswer). Its frame
// carries a write_outcome word for a keyed write and a batch operation, and the driver acts on it:
//
//   - not_applied: nothing was written on that attempt, so any write is sent again under the same
//     request id until the deadline, a push, pop, take, claim or increment included.
//   - applied: the write took its position. A write that would apply again if the owner's dedupe
//     window lost the first send is never sent again, and comes back as the refusal with Outcome
//     applied; a write the owner dedupes (repeatUntilDeadline) is sent again as before.
//   - unknown, or no word (an older node): the interim rule, unchanged. Only a write the owner
//     dedupes is sent again; any other comes back declared unknown.
//
// The word describes one frame, one attempt, not the request. A retry whose first attempt applied
// can meet a hold and answer not_applied, so the driver keeps the least certain word across all
// the attempts of one request id (outcomeTrail) and resends only under that id. A write that ends
// on an answered UNAVAILABLE comes back by that word (settleWriteUnavailable): as the refusal when
// every attempt said not_applied or one said applied, declared unknown otherwise. The window is the
// last 8,192 applied records per slot and database (replication.dedupe_window), which a busy pair
// can use up inside the wait; a frame that says not_applied needs no window. The wait between sends is a random
// duration below a limit that starts at 100 ms and doubles to 5 s. Every other refusal is returned
// at once. The names are the ones the server's own ring client uses for the same rule, so the two
// can be compared line for line.

// repeatKind is how a request may be sent again after a refusal that passes by itself.
type repeatKind uint8

const (
	// repeatUntilDeadline is a read, or a write that applies the same value or answers that it
	// already landed when it is sent twice.
	repeatUntilDeadline repeatKind = iota
	// repeatOnce is a write that applies again when sent twice outside the dedupe window: an
	// increment, a push, a pop, a take, a claim.
	repeatOnce
)

const (
	retryBackoffBase = 100 * time.Millisecond
	retryBackoffMax  = 5 * time.Second
	// retryNoticeEvery is how often Options.OnRetry is called while the refusals go on.
	retryNoticeEvery = 5 * time.Second
)

// keyedRepeatKind is the kind of one keyed request.
func keyedRepeatKind(request ringwire.RingKeyedRequest) repeatKind {
	if request.Read != nil {
		return repeatUntilDeadline
	}
	return opRepeatKind(request.Op)
}

// opRepeatKind is the kind of one write operation. A class this driver does not know is never
// assumed safe to repeat.
func opRepeatKind(op ringwire.Op) repeatKind {
	switch op.Class {
	case ringwire.OpInsert, ringwire.OpUpsert, ringwire.OpDelete, ringwire.OpAck, ringwire.OpRelease, ringwire.OpExtend:
		return repeatUntilDeadline
	case ringwire.OpStoreVerb:
		if len(op.Fields) == 1 && op.Fields[0].Verb == ringwire.VerbPut {
			return repeatUntilDeadline
		}
	case ringwire.OpUpdate:
		for _, field := range op.Fields {
			switch field.OpCode {
			case ringwire.UpdateSet, ringwire.UpdateUnset, ringwire.UpdateRenameTo:
			default:
				return repeatOnce
			}
		}
		return repeatUntilDeadline
	}
	return repeatOnce
}

// passingRefusal returns err as a refusal that a later send may not get, or nil when it is not
// one. kind is what a second send of the request may do. A refusal that came after a lost send of
// a write is not one: that write's outcome is unknown, and a later send would be a third.
//
// NO_QUORUM, LEASE_LAPSED, DECL_UNAVAILABLE and STOPPING are decided at admission, before the request
// takes effect, so a later send is safe for any request. STOPPING is the refusal of a node in a clean
// stop; it is sent before the write is ordered, and a later send goes to a node that serves it. UNAVAILABLE is not: on the ring surface the
// server also answers it for a write that is already applied or whose apply failed, and its code
// says the caller cannot know which (cluster/wire/ringserve.go:ringRefusalOf,
// cluster/wire/writepath.go:notSyncedAnswer). A later send is therefore safe only for a request
// the owner dedupes under the same request id, which is repeatUntilDeadline: a read, or a write
// that applies to the same effect.
func passingRefusal(err error, kind repeatKind) *Error {
	var refusal *Error
	if declaredUnknownOutcome(err) || !errors.As(err, &refusal) {
		return nil
	}
	switch refusal.Code {
	case ringwire.CodeNoQuorum, ringwire.CodeLeaseLapsed, ringwire.CodeDeclUnavailable, ringwire.CodeStopping:
		return refusal
	case ringwire.CodeUnavailable:
		// not_applied says nothing was written on this attempt, so any write may be sent again.
		// Every other word, and no word, keeps the interim rule: only a write the owner dedupes.
		if kind == repeatUntilDeadline || refusal.Outcome == ringwire.WriteNotApplied {
			return refusal
		}
	}
	return nil
}

// passesByItself reports whether err is a refusal that a later send of a request that is safe to
// repeat (a read, or a deduped write) may not get.
func passesByItself(err error) bool { return passingRefusal(err, repeatUntilDeadline) != nil }

// backoffDelay is the wait before the next send after failures refusals in a row.
func backoffDelay(failures int) time.Duration {
	limit := retryBackoffBase
	for step := 1; step < failures && limit < retryBackoffMax; step++ {
		limit *= 2
	}
	return mathrand.N(min(limit, retryBackoffMax))
}

// adminRepeats is the repeat table of RING_ADMIN: whether a command refused with a refusal that
// passes by itself is sent again, under its one request id, until the caller's deadline. It is
// the table of the server's own ring client (ringclient/admin.go:adminRepeats), ported.
//
//   - Reads (describe_*, show_*, seeding_status, upgrade_status, show_users, describe_user) repeat: they change
//     nothing.
//   - create_database and create_bucket repeat: the server documents both as safe to repeat, and
//     a create of a bucket that exists with the same declaration answers with the existing one.
//     A create_database that finds the database already there is CONFLICT, which a restore
//     reads as success when the options match.
//   - dump_keepalive and dump_close repeat: the second does what the first did. dump_open is sent once,
//     because a second one opens a second session.
//   - create_global_index is sent once: a resend that meets the first one still building would build beside
//     it. The caller calls again, which is safe.
//   - Everything else is sent once and the refusal is the caller's. alter_database changes the
//     replication factor, and a repeat after an unknown outcome could answer "already at N" and
//     hide the first result. alter_bucket and drop_bucket wait until their idempotence is stated
//     (a drop of a recreated name drops the new bucket), and drop_database is never repeated for
//     the same reason: the name is free at once, so a repeat could drop a new database. The membership verbs change who the
//     cluster is, the seeding verbs act on a node's pull state, finalize cannot be undone and its
//     outcome after a lost reply is read from the cluster version (the CLI's repeat is safe: a
//     finalize that did commit is answered "already runs version"), and an account change carries a
//     drop sequence that needs its own decision. A command this driver does not know is never
//     assumed safe.
func adminRepeats(cmd string) bool {
	switch cmd {
	case ringwire.AdminCreateDatabase, ringwire.AdminCreateBucket,
		ringwire.AdminDescribeBucket, ringwire.AdminShowBuckets, ringwire.AdminShowDatabases,
		ringwire.AdminDescribeDatabase, ringwire.AdminDescribeNode, ringwire.AdminSeedingStatus, ringwire.AdminUpgradeStatus,
		ringwire.AdminShowUsers, ringwire.AdminDescribeUser, ringwire.AdminSyncDatabase,
		ringwire.AdminShowClusterSettings, ringwire.AdminShowMembers,
		ringwire.AdminDumpKeepalive, ringwire.AdminDumpClose:
		return true
	}
	return false
}

// adminReads says a RING_ADMIN command only reads, so it may be sent again after its connection
// ended (callRead). A dump command and sync_database do something on the server, so they are not here.
func adminReads(cmd string) bool {
	switch cmd {
	case ringwire.AdminDescribeBucket, ringwire.AdminShowBuckets, ringwire.AdminShowDatabases,
		ringwire.AdminDescribeDatabase, ringwire.AdminDescribeNode, ringwire.AdminSeedingStatus, ringwire.AdminUpgradeStatus,
		ringwire.AdminShowUsers, ringwire.AdminDescribeUser,
		ringwire.AdminShowClusterSettings, ringwire.AdminShowMembers:
		return true
	}
	return false
}

// adminWrites says a RING_ADMIN command changes the cluster's state. An answered UNAVAILABLE that
// ends one of them is declared unknown (unknownAdminOnUnavailable): the server's own code says
// that answer does not report whether the change was applied.
func adminWrites(cmd string) bool {
	switch cmd {
	case ringwire.AdminCreateDatabase, ringwire.AdminCreateBucket, ringwire.AdminAlterDatabase,
		ringwire.AdminAlterBucket, ringwire.AdminDropBucket, ringwire.AdminDropDatabase,
		ringwire.AdminJoin, ringwire.AdminPromote, ringwire.AdminLeave,
		ringwire.AdminRemoveNode, ringwire.AdminReplaceNode, ringwire.AdminJoinToken,
		ringwire.AdminSeedingRetry, ringwire.AdminSeedingForget, ringwire.AdminFinalize, ringwire.AdminAlterCluster,
		ringwire.AdminCreateUser, ringwire.AdminAlterUser, ringwire.AdminDropUser,
		ringwire.AdminGrantRole, ringwire.AdminRevokeRole, ringwire.AdminCreateGlobalIndex:
		return true
	}
	return false
}

// boundedCall gives a call whose context has no deadline Options.RequestTimeout (30 s when that
// is 0) for the whole call, so the waiting between sends is bounded. The cancel function is never
// nil.
func (c *Client) boundedCall(ctx context.Context) (context.Context, context.CancelFunc) {
	if _, hasDeadline := ctx.Deadline(); hasDeadline {
		return ctx, func() {}
	}
	timeout := c.opts.RequestTimeout
	if timeout <= 0 {
		timeout = defaultRequestTimeout
	}
	return context.WithTimeout(ctx, timeout)
}

// callRepeating is call, sent again while the server refuses the request with a refusal that
// passes by itself, until the caller's deadline, under the one request id. It is for the requests
// that are safe to repeat after a refusal and are not plain reads (callRead). A failure that is not a refusal, a lost send included, is returned at once, as call
// returns it. When the deadline ends the waiting, the last refusal is returned, not the context's
// error. With Options.NoResend nothing is sent again.
func (c *Client) callRepeating(ctx context.Context, op hoarddbwire.Opcode, id [16]byte, payload []byte) ([]byte, error) {
	return c.callRepeatingUnless(ctx, op, id, payload, nil)
}

// callRead is callRepeating for a read: a send whose connection ended without an answer is made
// once more, on a connection dialled afterwards (not with Options.NoResend).
func (c *Client) callRead(ctx context.Context, op hoarddbwire.Opcode, id [16]byte, payload []byte) ([]byte, error) {
	return c.repeatRefused(ctx, func(ctx context.Context) ([]byte, error) {
		frame, err := c.home.roundtripFor(ctx, op, id, payload, !c.opts.NoResend)
		if err != nil {
			return nil, err
		}
		return replyPayload(frame, op, false)
	}, nil)
}

// callRepeatingUnless is callRepeating that also returns at once when stop(err) is true: a refusal
// that sending again cannot change.
func (c *Client) callRepeatingUnless(ctx context.Context, op hoarddbwire.Opcode, id [16]byte, payload []byte, stop func(error) bool) ([]byte, error) {
	return c.repeatRefused(ctx, func(ctx context.Context) ([]byte, error) { return c.call(ctx, op, id, payload) }, stop)
}

// repeatRefused runs send until it is not refused with a refusal that passes by itself, as
// callRepeating and callRepeatingUnless describe.
func (c *Client) repeatRefused(ctx context.Context, send func(context.Context) ([]byte, error), stop func(error) bool) ([]byte, error) {
	ctx, cancel := c.boundedCall(ctx)
	defer cancel()
	notifier := c.newRetryNotifier(ctx)
	for resends := 0; ; resends++ {
		reply, err := send(ctx)
		refusal := passingRefusal(err, repeatUntilDeadline)
		if refusal == nil || c.opts.NoResend || (stop != nil && stop(err)) {
			return reply, err
		}
		delay := c.retryWait(resends + 1)
		notifier.refused(ctx, resends, refusal, delay)
		wait := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			wait.Stop()
			return nil, err
		case <-wait.C:
			// Both cases can be ready at once, and select picks one of them at random.
			if ctx.Err() != nil {
				return nil, err
			}
		}
	}
}

// adminCreateReadsOutcome says an admin command is read for write_outcome: a create. It is
// repeated after any UNAVAILABLE under its one request id, as before, because a create is safe to
// repeat and answers already-exists when it finds its bucket. The word decides only how the call
// ends. alter_database and drop_bucket are sent once and their word is not read (adminRepeats).
func adminCreateReadsOutcome(cmd string) bool {
	return cmd == ringwire.AdminCreateDatabase || cmd == ringwire.AdminCreateBucket
}

// callRepeatingCreate is callRepeating for a create, whose error frames are read for write_outcome
// and whose attempts keep the least certain word. It repeats after any UNAVAILABLE, whatever the
// word; the word decides only how the call ends. A create is several writes, so only a word of
// not_applied on every attempt says nothing was written: the call then ends as the refusal itself,
// and a refusal of any other word, or of none, ends as an unknown outcome (foldAdminTrail).
func (c *Client) callRepeatingCreate(ctx context.Context, cmd string, id [16]byte, payload []byte) ([]byte, error) {
	ctx, cancel := c.boundedCall(ctx)
	defer cancel()
	notifier := c.newRetryNotifier(ctx)
	var trail outcomeTrail
	for resends := 0; ; resends++ {
		reply, err := c.callAtFor(ctx, c.home, hoarddbwire.OpRingAdmin, id, payload, true)
		trail.noteAnswered(err)
		refusal := passingRefusal(err, repeatUntilDeadline)
		if err == nil {
			return reply, nil
		}
		if refusal == nil || c.opts.NoResend {
			return reply, foldAdminTrail(err, cmd, id, &trail)
		}
		delay := c.retryWait(resends + 1)
		notifier.refused(ctx, resends, refusal, delay)
		wait := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			wait.Stop()
			return nil, foldAdminTrail(err, cmd, id, &trail)
		case <-wait.C:
			if ctx.Err() != nil {
				return nil, foldAdminTrail(err, cmd, id, &trail)
			}
		}
	}
}

// foldAdminTrail is the final failure of a create whose sends ended on err, given the words its
// earlier sends left in trail. Only the ends that do not say whether a step ran fold into an
// unknown outcome: the answered UNAVAILABLE, STOPPING (which says nothing of an attempt before it)
// and a transport end. A coded refusal other than
// UNAVAILABLE (CONFLICT, BUCKET_EXISTS, NOT_FOUND, PERMISSION_DENIED, NO_QUORUM, ...) is sent only
// before the server applies anything, so it is returned as it came: the caller can act on it, and
// an admin call has no request id to retry under.
func foldAdminTrail(err error, cmd string, id [16]byte, trail *outcomeTrail) error {
	if trail.word == "" || trail.word == ringwire.WriteNotApplied || declaredUnknownOutcome(err) || IsUnknownOutcome(err) {
		return err
	}
	var refusal *Error
	if errors.As(err, &refusal) && refusal.Code != ringwire.CodeUnavailable && refusal.Code != ringwire.CodeStopping {
		return err
	}
	return unknownAdminError(err, cmd, id)
}

// retryNotifier calls Options.OnRetry for one repeating call.
type retryNotifier struct {
	onRetry func(RetryNotice)
	every   time.Duration
	limit   time.Duration
	began   time.Time
	last    time.Time
}

// newRetryNotifier starts the clock of one call: its Limit is limit, and a second notice waits for
// every.
func newRetryNotifier(onRetry func(RetryNotice), every, limit time.Duration) *retryNotifier {
	return &retryNotifier{onRetry: onRetry, every: every, limit: limit, began: time.Now()}
}

// newRetryNotifier is the notifier of one call of c, whose context already holds the call's
// deadline.
func (c *Client) newRetryNotifier(ctx context.Context) *retryNotifier {
	var limit time.Duration
	if deadline, ok := ctx.Deadline(); ok {
		limit = time.Until(deadline)
	}
	return newRetryNotifier(c.opts.OnRetry, retryNoticeEvery, limit)
}

// refused tells the caller that send resends+1 was refused and another follows after delay: after
// the first refusal, then at most once per interval. It says nothing when no send will follow,
// because the call's context is done or delay ends past its deadline: the caller then gets the
// refusal itself, and "waiting" would be false.
func (n *retryNotifier) refused(ctx context.Context, resends int, refusal *Error, delay time.Duration) {
	if n.onRetry == nil || (resends > 0 && time.Since(n.last) < n.every) || ctx.Err() != nil {
		return
	}
	if deadline, ok := ctx.Deadline(); ok && time.Now().Add(delay).After(deadline) {
		return
	}
	n.last = time.Now()
	n.onRetry(RetryNotice{Code: refusal.Code, Attempt: resends + 1, Elapsed: time.Since(n.began), Limit: n.limit})
}
