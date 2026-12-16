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
	"time"

	ringwire "github.com/hoarddb/hoarddb-wire"

	"github.com/hoarddb/hoarddb-go/hoarddbwire"
)

// lonePool is the pool a lone keyed call for the document encID of database.bucket goes out on.
// It is the plan of a get-many of that one key with no small-batch threshold: the first of the
// first RF names of the key's slot that the cluster does not mark down and that this client can
// use (the owner, when it is usable); else the dialled node; else, when that is unusable too, the
// usable member with the smallest id. It returns nil when nothing is usable.
//
// A Client with no view, a database the view does not list and a request with no document id
// all go to the dialled node, as every lone call did before the driver routed.
//
// avoid, when not nil, is a pool this call has just failed on: no member reached through it is
// used. The server stays the authority throughout: the driver only chooses which node hears the
// request first, and a node that is not the owner forwards it or refuses it.
func (c *Client) lonePool(ctx context.Context, database, bucket string, encID []byte, avoid *memberPool) *memberPool {
	if len(encID) == 0 {
		return c.home
	}
	view := c.routingView(ctx)
	if view == nil {
		return c.home
	}
	key := planKey{copies: view.copiesOf(database, hoarddbwire.RingSlot(database, bucket, encID))}
	poolOf := func(member string) *memberPool {
		if member == "" {
			return c.home
		}
		return view.pools[member]
	}
	usable := func(member string) bool {
		return c.usable(view, member) && (avoid == nil || poolOf(member) != avoid)
	}
	// The common case, without building a plan: the first usable copy is where planFrames puts
	// the key. Everything else (no usable copy, the dialled node down) is left to planFrames, so
	// the rules live in one place.
	if member := keyPlanMember(key, usable); member != "" {
		return view.pools[member]
	}
	plan := planFrames([]planKey{key}, 1, usable, view.memberIDs())
	if len(plan.frames) == 0 {
		return nil
	}
	return poolOf(plan.frames[0].member)
}

// callKeyed sends one lone keyed request, already encoded as body, under the call's one request
// id, and returns the payload of its reply. It is sendKeyed, tried again while the server refuses
// the request with a refusal a later send may follow (repeat.go: NO_QUORUM, LEASE_LAPSED and
// DECL_UNAVAILABLE for any request; UNAVAILABLE for a read, a write that applies to the same
// effect, and any write whose frame says write_outcome not_applied): a read, and a write that
// repeats to the same effect, until the caller's deadline; a write that would apply again, once
// for the three admission-time refusals, as often as the deadline allows after a frame that says
// not_applied, and never after one that says applied, unknown or nothing. Before each
// new attempt it waits a random time below a limit that starts at 100 ms and doubles to 5 s. Every
// attempt takes the route again, so it goes to the node that refused it, or to the new owner when
// the view changed meanwhile. Every other refusal, and every failure that is not a refusal, is
// returned at once. An attempt of a write whose connection ended after it was sent resends it once
// inside the attempt (sendKeyed) and, when that is lost too, fails with the unknown-outcome error;
// the refusal retry never follows that failure. A write that ends on an answered UNAVAILABLE is
// returned by the least certain write_outcome of its attempts (endKeyedAnswer).
//
// A context with no deadline gets Options.RequestTimeout for the whole call, so the waiting is
// bounded. trail is the least certain word of every attempt of this request id, kept by the caller
// so that a call sent again after a header refresh does not forget what an earlier call left unknown.
// When the deadline ends the waiting, the last refusal is returned, not the context's
// error: it names what the node is doing and the fix. With Options.NoResend nothing is sent again.
func (c *Client) callKeyed(ctx context.Context, b *Bucket, request ringwire.RingKeyedRequest, id [16]byte, body []byte, trail *outcomeTrail) ([]byte, error) {
	ctx, cancel := c.boundedCall(ctx)
	defer cancel()
	notifier := c.newRetryNotifier(ctx)
	kind := keyedRepeatKind(request)
	var lastRefusal error
	for resends := 0; ; resends++ {
		reply, err := c.sendKeyed(ctx, b, request, id, body)
		refusal := passingRefusal(err, kind)
		if request.Read == nil {
			trail.noteAnswered(err)
		}
		// A write that applies again is sent once more after an admission refusal, and as often as the
		// deadline allows after a frame that says nothing was written.
		afterNotApplied := refusal != nil && (refusal.Code == ringwire.CodeStopping || (refusal.Code == ringwire.CodeUnavailable && refusal.Outcome == ringwire.WriteNotApplied))
		if refusal == nil || c.opts.NoResend || (kind == repeatOnce && resends >= 1 && !afterNotApplied) {
			if lastRefusal != nil && endedByCallerContext(ctx, err, request) {
				return nil, endKeyedAnswer(lastRefusal, request, id, trail)
			}
			return reply, endKeyedAnswer(err, request, id, trail)
		}
		lastRefusal = err
		if refusal.Code == ringwire.CodeLeaseLapsed {
			// The cluster is electing an owner for the slot: the view may be about to change.
			c.wakeRefresh()
		}
		delay := c.retryWait(resends + 1)
		notifier.refused(ctx, resends, refusal, delay)
		wait := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			wait.Stop()
			return nil, endKeyedAnswer(err, request, id, trail)
		case <-wait.C:
			// Both cases can be ready at once, and select picks one of them at random.
			if ctx.Err() != nil {
				return nil, endKeyedAnswer(err, request, id, trail)
			}
		}
	}
}

// endedByCallerContext reports whether err is the failure of a send that the caller's own
// deadline or cancel cut short, in a way that leaves the refusal of the send before it as the
// honest answer: the request was not sent at all, or it is a read, which has no effect to be
// unsure of. A write cut off after it was sent may have been applied by that send, so its
// unknown-outcome error stands.
func endedByCallerContext(ctx context.Context, err error, request ringwire.RingKeyedRequest) bool {
	if ctx.Err() == nil || !errors.Is(err, ctx.Err()) || declaredUnknownOutcome(err) {
		return false
	}
	return errors.Is(err, errNotSent) || request.Read != nil
}

// sendKeyed is one attempt of a lone keyed call: it sends the request to the node that should
// hear it first (lonePool), at most twice, and a second time only in four cases:
//
//   - no byte of the first send left this process (errNotSent: the dial failed, the member could
//     not be used). The request cannot have been applied, so a read and a write alike go to the
//     next node. The caller's own deadline or cancel, and a frame over the size limit, are
//     returned: sending again would end the same way.
//
//   - the connection ended after the request may have left, and the request is a read. A read may
//     be repeated (not with Options.NoResend, whose contract is one frame per request).
//
//   - the connection ended after the request may have left, and the request is a write: it is
//     sent once more at once, under the same request id, to the same node, while the call's
//     context is alive and not with Options.NoResend. The owner remembers the last 8,192 request
//     ids per slot and database, so the resend is applied at most once. It goes only to the node
//     that heard the first send, never to another copy: whether a copy that becomes owner holds
//     that window is not something the driver can know.
//
//   - the request is a claim, and the node refused it NOT_OWNER or STALE_EPOCH (BUG-1123). Nothing
//     was written, and a node that does not own the slot never forwards a claim (every other
//     keyed request it forwards), so a claim routed by an old view, such as one taken before its
//     database was created, could not succeed until the background refresh ran. The view is
//     fetched at once and the claim sent once more, under the same request id, to the owner the
//     view now names. A second refusal is returned as it came. Not with Options.NoResend.
//
// When the resend cannot be made, or is lost too, the write's outcome is unknown and the error
// says so and names the id to retry with. A write that lost a race with its connection's own
// failure, before a byte of it was written, is reported the same way (link.write): unknown is the
// safe reading, never the wrong one. Every refusal from a server is returned as it came.
func (c *Client) sendKeyed(ctx context.Context, b *Bucket, request ringwire.RingKeyedRequest, id [16]byte, body []byte) ([]byte, error) {
	encID := request.Op.EncID
	if request.Read != nil {
		encID = request.Read.EncID
	}
	var failed *memberPool
	// lostWrite is the pool and the error of the first send of a write whose outcome is unknown.
	var lostWrite *memberPool
	var lostWriteErr error
	for send := 1; ; send++ {
		pool := c.lonePool(ctx, b.database, b.bucket, encID, failed)
		if lostWrite != nil && pool != lostWrite {
			return nil, unknownWriteError(lostWriteErr, id)
		}
		if pool == nil {
			return nil, fmt.Errorf("ring: no node of the cluster could be reached for %s: %w. "+
				"Check that the servers are running and that this host can reach the addresses they publish", b.where(), c.home.lastDialErr())
		}
		payload, err := c.callAtFor(ctx, pool, hoarddbwire.OpRingKeyed, id, body, request.Read == nil)
		if err == nil {
			return payload, nil
		}
		if staleView(err) {
			if send == 1 && rerouteOnStale(request) && !c.opts.NoResend && ctx.Err() == nil {
				// The node refused before the claim took effect, and a non-owner never forwards a
				// claim, so only a fresh view gets it to its owner: fetch it now and send once more.
				refresh, cancel := context.WithTimeout(ctx, memberDialTimeout)
				c.pollViewWithin(refresh)
				cancel()
				continue
			}
			c.wakeRefresh()
		}
		if lostWrite != nil {
			// The first send may have been applied, so whatever the resend got (a refusal
			// included, whose "nothing was written" is true of the resend only) is not an answer.
			return nil, unknownWriteError(err, id)
		}
		neverLeft := errors.Is(err, errNotSent) && ctx.Err() == nil && !errors.Is(err, hoarddbwire.ErrFrameTooLarge)
		unknown := endedAfterSend(err)
		switch {
		case send == 1 && neverLeft, send == 1 && unknown && request.Read != nil && !c.opts.NoResend:
			failed = pool
		case send == 1 && unknown && request.Read == nil && !c.opts.NoResend && callerGaveUp(ctx) == nil:
			lostWrite, lostWriteErr = pool, err
		case unknown && request.Read == nil:
			return nil, unknownWriteError(err, id)
		default:
			return nil, err
		}
	}
}

// rerouteOnStale reports whether request is sent once more, by a fresh view, after a refusal that
// says the view is old: only a claim, the one keyed request a non-owner refuses instead of
// forwarding.
func rerouteOnStale(request ringwire.RingKeyedRequest) bool {
	return request.Read == nil && request.Op.Class == ringwire.OpClaim
}

// endKeyedAnswer is the failure a lone keyed call hands back. A write that ends on the server's
// answered UNAVAILABLE comes back by what its attempts said (settleWriteUnavailable): the
// refusal as it came when every attempt said not_applied, the refusal with Outcome applied when
// the write took its position, and declared unknown when any attempt said unknown or nothing. A
// read, which has no effect to be unsure of, comes back as the node's refusal without the
// write_outcome word, and every other failure comes back as it is.
func endKeyedAnswer(err error, request ringwire.RingKeyedRequest, id [16]byte, trail *outcomeTrail) error {
	if request.Read != nil {
		return withoutOutcome(err)
	}
	return settleWriteUnavailable(err, id, trail)
}

// unknownWriteError is err, the failure of a write that may have been applied, with the way to
// retry it safely.
func unknownWriteError(err error, id [16]byte) error {
	return &unknownOutcome{cause: err, message: fmt.Sprintf("%v. The write was sent, so the server may or may not have applied it (request id %x). "+
		"To retry it safely, pass WithRequestID(%x)", err, id, id)}
}

// answeredUnavailable reports whether err is the server's UNAVAILABLE refusal, the one ring answer
// that does not say whether a write was applied (cluster/wire/ringserve.go:ringRefusalOf, whose
// comment says the caller cannot know, and cluster/wire/writepath.go:notSyncedAnswer, which is an
// applied write).
func answeredUnavailable(err error) bool {
	var refusal *Error
	return errors.As(err, &refusal) && refusal.Code == ringwire.CodeUnavailable
}

// unknownOutcome is the error of a write that may have been applied. It wraps the failure that
// left the outcome unknown, a refusal of the resend included, so errors.As still finds it; the
// type is what tells callKeyed and Bucket.keyed that no further send follows.
type unknownOutcome struct {
	cause   error
	message string
}

func (outcome *unknownOutcome) Error() string { return outcome.message }

func (outcome *unknownOutcome) Unwrap() error { return outcome.cause }

// declaredUnknownOutcome reports whether err is the unknownOutcome error the driver built for a
// write, so its outcome is already declared unknown and no further send may follow. It is
// narrower than IsUnknownOutcome, which also covers a request that was merely sent and not
// answered.
func declaredUnknownOutcome(err error) bool {
	var outcome *unknownOutcome
	return errors.As(err, &outcome)
}
