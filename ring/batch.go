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
	"sync"
	"time"

	"github.com/hoarddb/hoarddb-bson/bson"
	ringwire "github.com/hoarddb/hoarddb-wire"

	"github.com/hoarddb/hoarddb-go/hoarddbwire"
)

// Batch sends write operations, on any buckets, in one call. Build the operations with the write
// methods of a [Bucket] made by [Bucket.In], then call [Batch.Send]. A frame on the wire carries at
// most 255 operations, so Send cuts a larger batch into frames of 255 and sends them together. The
// driver sets no limit of its own on how many operations a Batch holds: it keeps every queued
// operation in memory until the Batch is dropped, so memory is the bound.
//
// A batch is not a transaction, and it is unordered: each operation
// is applied or refused on its own, a refused one does not stop the others, and operations on
// one document apply in the order they were queued. Send returns an answer for every
// operation, in the order queued. To retry after a lost answer, call Send again on the same
// Batch: it sends the same frames under the same request ids, the operations that were applied
// answer Deduped, and the rest run. Retrying a part of a batch is not offered, because the
// position of an operation in its frame is part of its identity.
//
// A Batch is not safe for concurrent use.
type Batch struct {
	client *Client
	ops    []batchedOp
	// id is the request id of a single-frame Send, drawn on the first Send and kept for every retry.
	id    [16]byte
	hasID bool
	// pinned says the caller chose id with WithRequestID: a Batch that holds one frame may keep it,
	// and one that would split is refused.
	pinned bool
	// frames is the plan of the last Send: which node carries which operations, under which
	// request id. A Send again resends these frames as they are, so the server's dedupe key
	// (request id, position in the frame) holds; planned is how many operations it covered.
	frames  []batchFrame
	planned int
}

// batchFrame is one RING_BATCH frame of a Send: the operations (their places in the Batch, in
// queue order) one node carries, and the request id the frame goes out under.
type batchFrame struct {
	pool *memberPool
	ops  []int
	id   [16]byte
}

// batchFrameOps is the most operations one RING_BATCH frame carries: each is numbered in one byte,
// and the server de-duplicates a frame by (request id, that number).
const batchFrameOps = 255

// batchFramesInFlight bounds how many frames of one Send are on the wire at once.
const batchFramesInFlight = getManyFramesInFlight

type batchedOp struct {
	bucket *Bucket
	build  func(BucketInfo) (ringwire.RingKeyedRequest, error)
	// doc names the document the operation writes, or is empty when it writes no one document.
	// Frames that share a document are sent one after the other, so its operations keep their order.
	doc string
}

// NewBatch starts an empty batch.
func (c *Client) NewBatch() *Batch { return &Batch{client: c} }

// In returns a handle on the same bucket whose write methods (Insert, Upsert, Update,
// Delete, Push, PushHeap, PushMany, PushHeapMany, Put, PutMany, Inc, Pop, PopN, Take, Claim, Ack, Release, Extend) queue their operation on
// batch instead of sending it, and return a zero result: the real answer is in the
// [BatchAnswer] that [Batch.Send] returns. Its read methods are refused, since a batch carries
// writes only. Pass [WithRequestID] and [WithWriteDeadline] to Send, not to the methods.
func (b *Bucket) In(batch *Batch) *Bucket {
	return &Bucket{client: b.client, database: b.database, bucket: b.bucket, batch: batch}
}

// Len is how many operations are queued.
func (batch *Batch) Len() int { return len(batch.ops) }

// queue adds the operation build makes, after the same checks a lone request meets, and
// returns an empty reply: the answer comes with Send.
func (batch *Batch) queue(ctx context.Context, bucket *Bucket, options []CallOption, build func(BucketInfo) (ringwire.RingKeyedRequest, error)) (ringwire.RingReply, error) {
	if config := newCallConfig(options); config.hasRequestID || config.deadlineMs != 0 {
		return ringwire.RingReply{}, refuse(ringwire.CodeInvalidArgument, "a queued operation takes no WithRequestID or WithWriteDeadline: they belong to the whole batch. Pass them to Batch.Send")
	}
	request, err := batch.buildOne(ctx, bucket, build, false)
	if err != nil {
		return ringwire.RingReply{}, err
	}
	if request.Read != nil {
		return ringwire.RingReply{}, refuse(ringwire.CodeInvalidArgument, "a batch carries writes only, and this is a read of %s. Make the read on a Bucket that was not made with In", bucket.where())
	}
	queued := batchedOp{bucket: bucket, build: build}
	if len(request.Op.EncID) > 0 {
		queued.doc = bucket.database + "\x00" + bucket.bucket + "\x00" + string(request.Op.EncID)
	}
	batch.ops = append(batch.ops, queued)
	return ringwire.RingReply{}, nil
}

// buildOne builds one operation under the bucket's header. A field the cached header does not
// declare relearns the header once, as a lone request does.
func (batch *Batch) buildOne(ctx context.Context, bucket *Bucket, build func(BucketInfo) (ringwire.RingKeyedRequest, error), refresh bool) (ringwire.RingKeyedRequest, error) {
	var info BucketInfo
	var err error
	if refresh {
		info, err = batch.client.DescribeBucket(ctx, bucket.database, bucket.bucket)
	} else {
		info, err = bucket.Info(ctx)
	}
	if err != nil {
		return ringwire.RingKeyedRequest{}, err
	}
	request, err := build(info)
	var doubted *declarationRefusal
	if errors.As(err, &doubted) && !refresh {
		return batch.buildOne(ctx, bucket, build, true)
	}
	return request, err
}

// BatchAnswer is what one operation of a batch came to.
type BatchAnswer struct {
	// Err is the server's refusal of this operation, an *[Error], or nil when it was answered.
	// When the Batch was sent as several frames and this operation's frame failed as a whole,
	// Err is that failure instead (match it with [IsUnknownOutcome]: the frame may have been
	// applied). The other members are zero when Err is set.
	Err error
	// Write is what the owner said about the write.
	Write WriteResult
	// Elements are what a pop, a take or a claim removed or leased.
	Elements []bson.Raw
	// Found says a pop or take found an element, or that a release or extend found its lease live.
	Found bool
	// Lease is the lease id a claim returned; zero when there was nothing to lease.
	Lease [16]byte
}

// BatchResult is the answer to a batch.
type BatchResult struct {
	// Outcome is "ok" when every operation was answered, "partial" when any was refused.
	Outcome string
	// Answers has one entry per operation, in the order they were queued.
	Answers []BatchAnswer
}

// Send sends the queued operations and returns an answer for each, in the order queued.
//
// With a view of the cluster the driver sends one frame per node that owns some of the
// operations, in parallel, so no node has to forward the others' operations; each frame has its
// own request id, kept on the Batch for every retry. A node's operations over 255 are cut, in the
// order queued, into frames of at most 255, sent over the client's pool. Operations on one
// document are in one owner's frames and keep their order: a frame that holds a document an
// earlier frame holds is sent after that one is answered, and frames that share no document go out
// together. A Batch of at most 255 operations with one owner is one frame to that owner, and with
// no view the frames go to the dialled node. [WithRequestID] names a single frame, so a Batch that
// needs more than one is refused before anything is sent: send at most 255 of one owner's
// operations per Batch, or drop the id.
//
// Operations queued after a Send join the plan of that Send and never replace it: every frame
// keeps its request id and its operations at their places, and a frame of 255 never grows. A new
// operation is appended to the last frame of its owner while that has room, else it gets a frame
// of its own under a fresh id, so a Send again after a lost answer is still de-duplicated by the
// server. A Batch whose frames were sent under a pinned id and that would now need more than one
// is refused.
//
// A refusal of the whole request (the batch did not decode, the connection failed) is the error,
// with no answers, when the Batch is one frame. When the Batch is several frames and some failed,
// Send returns every answer it has together with an error that wraps each failed frame's:
// the operations of a failed frame carry that failure in Err, and [IsUnknownOutcome] says on it,
// as on a lone write, whether they may have been applied. A refusal of one operation is that
// operation's answer, in Err. When an answer says the bucket's schema or id moved, Send learns
// the bucket's header again and sends that frame once more under its request id; if that second
// send fails, the operations the first answered keep their answers and only the ones sent again
// carry the failure. A frame the node refuses whole is sent once more to the same node, which
// forwards: a frame is never regrouped, so the server's de-duplication holds. [Options.NoResend]
// turns both resends off.
//
// An operation the server refused UNAVAILABLE carries a write_outcome word in [Error.Outcome]
// (read it with [WriteOutcomeOf]). When every UNAVAILABLE answer of a frame says not_applied, the
// whole frame is sent again, under the same request id and with the backoff of a lone write, until
// the call's deadline: nothing in those operations was written, and each operation that applied on
// an earlier send answers Deduped with the result the owner stored (a result too large to store is
// [WriteResult.DocumentTruncated]). This resend depends on the owner's dedupe window, the last
// 8,192 applied records per slot and database: a busy pair can outrun it, and then an operation
// that applied is applied again, so a caller that cannot accept that sends with [Options.NoResend].
// A frame with any UNAVAILABLE answer that says applied, unknown or nothing (an older node) is not
// sent again. The word of an operation is the least certain word of all the sends of its frame.
//
// STOPPING (a node in a clean stop) is refused before the operation is ordered, so it reads as
// not_applied: a frame refused STOPPING whole, or whose refusals are STOPPING or not_applied, is
// sent again by the same rule, and goes to the owner of its first operation in the current view,
// which forwards the rest. A frame that ends on STOPPING returns the refusal, not an unknown
// outcome, unless an earlier send left it unknown.
//
// A frame is not sent when an earlier frame of the batch that holds one of its documents failed: its operations answer a failure that is not [IsUnknownOutcome], and a Send
// again sends the frames in order. [WithWriteDeadline] bounds each frame's wait for its writes to
// reach their copies, not the whole batch: every frame gets the full deadline, so frames that wait
// for one another can take up to that many times it.
func (batch *Batch) Send(ctx context.Context, options ...CallOption) (BatchResult, error) {
	config := newCallConfig(options)
	prebuilt, err := batch.plan(ctx, config)
	if err != nil {
		return BatchResult{}, err
	}
	if len(batch.frames) == 1 {
		return batch.sendLone(ctx, config.deadlineMs, prebuilt)
	}
	return batch.sendSplit(ctx, config.deadlineMs, prebuilt)
}

// plan decides the frames of this Send and returns the operations it built to decide them (nil
// when the plan of an earlier Send stands and the operations are built again). It keeps the plan
// on the Batch.
//
// Operations queued after an earlier Send are added to that plan and never replace it: every
// existing frame keeps its request id and its operations at their places, because the server
// de-duplicates by (request id, place in the frame) and the earlier Send's answer may have been
// lost. A new operation joins the frame of its owner, at the next place, or gets a frame of its
// own under a fresh id.
func (batch *Batch) plan(ctx context.Context, config callConfig) ([]ringwire.Op, error) {
	var built []ringwire.Op
	if batch.hasID && config.hasRequestID && config.requestID != batch.id {
		return nil, refuse(ringwire.CodeInvalidArgument, "this Batch was already sent under request id %x, and a resend must go out under that id for the server to de-duplicate it, "+
			"so WithRequestID %x is refused. Send again with that id or none, or start a new Batch", batch.id, config.requestID)
	}
	frames, pinned := batch.frames, batch.pinned || config.hasRequestID
	if frames == nil || batch.planned != len(batch.ops) {
		var err error
		if built, err = batch.buildAll(ctx); err != nil {
			return nil, err
		}
		view := batch.client.routingView(ctx)
		usable := func(member string) bool { return batch.client.usable(view, member) }
		if frames == nil {
			frames = cutFrames(batch.planFramesFor(view, built, allPlaces(len(built)), usable))
			for place := range frames {
				if len(frames) > 1 {
					frames[place].id = batch.client.NextRequestID()
				}
			}
		} else {
			frames = batch.extendFrames(view, frames, built, usable)
		}
	}
	if len(frames) > 1 && pinned {
		return nil, refuse(ringwire.CodeInvalidArgument, "WithRequestID names one frame, and this batch of %d operations needs %d frames on %d nodes (a frame carries at most %d operations "+
			"and one node's), so each needs an id of its own. Send at most %d of one owner's operations per Batch, or drop WithRequestID",
			len(batch.ops), len(frames), distinctPools(frames), batchFrameOps, batchFrameOps)
	}
	batch.frames, batch.planned = frames, len(batch.ops)
	if len(frames) > 1 {
		return built, nil
	}
	if config.hasRequestID {
		batch.id, batch.hasID, batch.pinned = config.requestID, true, true
	}
	if !batch.hasID {
		batch.id, batch.hasID = batch.client.NextRequestID(), true
	}
	batch.frames[0].id = batch.id
	return built, nil
}

// extendFrames adds the operations queued since the plan to a copy of its frames. A new operation
// joins the last frame of its owner while that frame has room, because a frame of 255 never grows,
// and only if no later frame holds an older operation on its document: the owner may have changed
// since the plan, and joining an earlier frame would apply the new operation before the older one.
// Otherwise it goes in a new frame under a fresh id, which [Batch.frameOrder] sends after the
// frames that hold its document.
func (batch *Batch) extendFrames(view *routeView, held []batchFrame, built []ringwire.Op, usable func(string) bool) []batchFrame {
	frames := make([]batchFrame, len(held))
	lastOf := map[*memberPool]int{}
	holder := map[string]int{}
	for place, frame := range held {
		frames[place] = batchFrame{pool: frame.pool, ops: slices.Clone(frame.ops), id: frame.id}
		lastOf[frame.pool] = place
		for _, op := range frame.ops {
			if doc := batch.ops[op].doc; doc != "" {
				holder[doc] = place
			}
		}
	}
	for _, added := range batch.planFramesFor(view, built, allPlacesFrom(batch.planned, len(built)), usable) {
		for _, op := range added.ops {
			doc := batch.ops[op].doc
			place, owned := lastOf[added.pool]
			later, written := holder[doc]
			if !owned || len(frames[place].ops) >= batchFrameOps || (doc != "" && written && later > place) {
				place = len(frames)
				frames = append(frames, batchFrame{pool: added.pool, id: batch.client.NextRequestID()})
				lastOf[added.pool] = place
			}
			frames[place].ops = append(frames[place].ops, op)
			if doc != "" {
				holder[doc] = place
			}
		}
	}
	return frames
}

// cutFrames cuts each frame of more than batchFrameOps operations into frames of at most that
// many, in the order the operations were queued.
func cutFrames(frames []batchFrame) []batchFrame {
	cut := make([]batchFrame, 0, len(frames))
	for _, frame := range frames {
		for start := 0; start < len(frame.ops) || start == 0; start += batchFrameOps {
			cut = append(cut, batchFrame{pool: frame.pool, ops: slices.Clip(frame.ops[start:min(start+batchFrameOps, len(frame.ops))])})
		}
	}
	return cut
}

// distinctPools is how many nodes the frames go to.
func distinctPools(frames []batchFrame) int {
	pools := map[*memberPool]bool{}
	for _, frame := range frames {
		pools[frame.pool] = true
	}
	return len(pools)
}

// frameOrder says, for each frame, the earlier frames it must wait for: those that hold a
// document it holds. Operations on one document apply in queue order, which two frames in flight
// together would not keep. Frames that share no document wait for nothing.
func (batch *Batch) frameOrder() [][]int {
	last := map[string]int{}
	waits := make([][]int, len(batch.frames))
	for place, frame := range batch.frames {
		for _, op := range frame.ops {
			doc := batch.ops[op].doc
			if doc == "" {
				continue
			}
			if earlier, held := last[doc]; held && earlier != place && !slices.Contains(waits[place], earlier) {
				waits[place] = append(waits[place], earlier)
			}
			last[doc] = place
		}
	}
	return waits
}

// buildAll builds every queued operation under its bucket's header.
func (batch *Batch) buildAll(ctx context.Context) ([]ringwire.Op, error) {
	built := make([]ringwire.Op, len(batch.ops))
	for place, queued := range batch.ops {
		request, err := batch.buildOne(ctx, queued.bucket, queued.build, false)
		if err != nil {
			return nil, fmt.Errorf("ring: building operation %d of the batch for %s: %w", place, queued.bucket.where(), err)
		}
		built[place] = request.Op
	}
	return built, nil
}

// planFramesFor groups the operations at places by the node that owns their slot, the rules a
// lone keyed write and a get-many use: the first usable member of the slot's copy set, else the
// dialled node. With no view, or no operation, it is one frame to the dialled node, which is what
// a Batch was before the driver split it. usable is asked once per member for the whole plan, so a
// member that changes state meanwhile cannot put one document's operations in two frames.
func (batch *Batch) planFramesFor(view *routeView, built []ringwire.Op, places []int, usable func(string) bool) []batchFrame {
	client := batch.client
	if view == nil || len(places) == 0 {
		return []batchFrame{{pool: client.home, ops: places}}
	}
	asked := map[string]bool{}
	steady := func(member string) bool {
		answer, ok := asked[member]
		if !ok {
			answer = usable(member)
			asked[member] = answer
		}
		return answer
	}
	keys := make([]planKey, len(places))
	for position, place := range places {
		bucket := batch.ops[place].bucket
		keys[position] = planKey{index: position}
		if len(built[place].EncID) > 0 {
			keys[position].copies = view.copiesOf(bucket.database, hoarddbwire.RingSlot(bucket.database, bucket.bucket, built[place].EncID))
		}
	}
	plan := planFrames(keys, 1, steady, view.memberIDs())
	frames := make([]batchFrame, 0, len(plan.frames)+1)
	for _, planned := range plan.frames {
		frame := batchFrame{pool: client.home, ops: make([]int, len(planned.keys))}
		for position, index := range planned.keys {
			frame.ops[position] = places[index]
		}
		if planned.member != "" {
			frame.pool = view.pools[planned.member]
		}
		frames = append(frames, frame)
	}
	if len(plan.unreachable) > 0 {
		// No node can be used: the dialled node's own error is the honest answer.
		unreachable := batchFrame{pool: client.home}
		for _, index := range plan.unreachable {
			unreachable.ops = append(unreachable.ops, places[index])
		}
		frames = append(frames, unreachable)
	}
	return frames
}

// allPlacesFrom is from..to-1.
func allPlacesFrom(from, to int) []int {
	places := make([]int, 0, to-from)
	for place := from; place < to; place++ {
		places = append(places, place)
	}
	return places
}

// allPlaces is 0..n-1.
func allPlaces(n int) []int {
	places := make([]int, n)
	for place := range places {
		places[place] = place
	}
	return places
}

// sendLone sends the Batch's one frame and returns its answers or its failure, as a Batch always
// did.
func (batch *Batch) sendLone(ctx context.Context, deadlineMs uint32, built []ringwire.Op) (BatchResult, error) {
	answers, outcome, err := batch.runFrame(ctx, batch.frames[0], deadlineMs, built)
	if err != nil {
		if answers == nil {
			return BatchResult{}, err
		}
		return BatchResult{Outcome: "partial", Answers: answers}, err
	}
	return BatchResult{Outcome: outcome, Answers: answers}, nil
}

// sendSplit sends the frames in parallel, up to batchFramesInFlight at once, each after the earlier
// frames that share a document with it, and puts each answer
// where its operation was queued. A frame that failed does not stop the others: their writes are
// being applied, and the caller must learn which ones were. Every goroutine ends when its frame's
// call returns, and Send waits for all of them.
func (batch *Batch) sendSplit(ctx context.Context, deadlineMs uint32, built []ringwire.Op) (BatchResult, error) {
	result := BatchResult{Outcome: "ok", Answers: make([]BatchAnswer, len(batch.ops))}
	failures := make([]error, len(batch.frames))
	waits := batch.frameOrder()
	finished := make([]chan struct{}, len(batch.frames))
	for place := range finished {
		finished[place] = make(chan struct{})
	}
	var group sync.WaitGroup
	slots := make(chan struct{}, batchFramesInFlight)
	for place, frame := range batch.frames {
		slots <- struct{}{}
		group.Add(1)
		go func() {
			defer group.Done()
			defer func() { <-slots }()
			defer close(finished[place])
			// A frame waits only for earlier frames, which were started before it and end whether
			// they succeed or not, so the wait cannot be a cycle.
			for _, earlier := range waits[place] {
				<-finished[earlier]
			}
			// An earlier frame on one of this frame's documents failed, so it may not have been
			// applied. Sending this one now would apply it first, and a Send again would then apply
			// the earlier one after it, inverting the order of the document's writes. Hold it back:
			// it keeps its request id, and the next Send sends the frames in order. The failure is
			// written to failures before finished closes, so a frame held back holds its own
			// waiters, too. These reads follow the closes of those channels.
			for _, earlier := range waits[place] {
				if failure := failures[earlier]; failure != nil && !errors.Is(failure, errPartialFrame) {
					held := &notSentError{cause: errors.New("ring: not sent: an earlier frame of this batch holding the same document failed. Send again to retry them in order")}
					failures[place] = held
					for _, op := range frame.ops {
						result.Answers[op] = BatchAnswer{Err: held}
					}
					return
				}
			}
			answers, outcome, err := batch.runFrame(ctx, frame, deadlineMs, built)
			// Each frame writes only the places of its own operations, and the group's Wait
			// orders these writes before the reads below.
			if err != nil {
				failures[place] = err
				for position, op := range frame.ops {
					if answers != nil {
						result.Answers[op] = answers[position]
						continue
					}
					result.Answers[op] = BatchAnswer{Err: err}
				}
				return
			}
			for position, op := range frame.ops {
				result.Answers[op] = answers[position]
			}
			if outcome != "ok" {
				failures[place] = errPartialFrame
			}
		}()
	}
	group.Wait()
	var failed []error
	for _, failure := range failures {
		if failure != nil {
			result.Outcome = "partial"
		}
		if failure != nil && !errors.Is(failure, errPartialFrame) {
			failed = append(failed, failure)
		}
	}
	if len(failed) == 0 {
		return result, nil
	}
	return result, fmt.Errorf("ring: %d of the %d frames of the batch failed, and their operations carry the failure in Err: %w",
		len(failed), len(batch.frames), errors.Join(failed...))
}

// errPartialFrame marks a frame the server answered with some operations refused; it is not a
// failure of the frame and is never returned.
var errPartialFrame = errors.New("ring: a frame was answered with refused operations")

// runFrame sends one frame and returns its answers in frame order, and the server's outcome for
// it. built holds the operations the plan built, or is nil to build them again. A frame the node
// refuses whole is sent once more as the same
// bytes to the same node: the plan is never redone, so the operation at each place of the frame,
// and the frame's request id, stay what the server de-duplicates by. Answers that say the bucket's
// header moved are answered by describing it again and sending that frame once more.
//
// When that second send fails, the first exchange had already answered, and its writes may be
// applied: the answers come back with the error, those of the operations the first exchange
// answered kept as they were and only the operations that were sent again carrying the failure.
func (batch *Batch) runFrame(ctx context.Context, frame batchFrame, deadlineMs uint32, built []ringwire.Op) ([]BatchAnswer, string, error) {
	client := batch.client
	body, err := batch.encodeFrame(ctx, frame, deadlineMs, built, false)
	if err != nil {
		return nil, "", err
	}
	var first []BatchAnswer
	resentView := false
	// trail holds, per operation, the least certain word across every send of this frame; frameTrail
	// is the same for a refusal of the whole frame. resends counts the sends of the refusal rule.
	trail := make([]outcomeTrail, len(frame.ops))
	var frameTrail outcomeTrail
	resends := 0
	var notifier *retryNotifier
	for {
		answers, outcome, moved, err := batch.exchange(ctx, frame, body)
		if err != nil {
			if staleView(err) {
				client.wakeRefresh()
				if !resentView && !client.opts.NoResend {
					resentView = true
					continue
				}
			}
			if refusal := frameNotApplied(err); refusal != nil && !client.opts.NoResend {
				if notifier == nil {
					var cancel context.CancelFunc
					ctx, cancel = client.boundedCall(ctx)
					defer cancel()
					notifier = client.newRetryNotifier(ctx)
				}
				frameTrail.noteAnswered(err)
				if client.waitToResend(ctx, notifier, resends, refusal) {
					resends++
					if refusal.Code == ringwire.CodeStopping {
						frame.pool = batch.routeAgain(ctx, frame, body)
					}
					continue
				}
			}
			err = batch.settleFrameFailure(err, frame, &frameTrail, trail)
			if first == nil {
				return nil, "", err
			}
			return keepFirstAnswers(first, err), "partial", err
		}
		noteAnswers(trail, answers)
		if refusal := onlyNotApplied(answers); refusal != nil && !moved && !client.opts.NoResend {
			if notifier == nil {
				var cancel context.CancelFunc
				ctx, cancel = client.boundedCall(ctx)
				defer cancel()
				notifier = client.newRetryNotifier(ctx)
			}
			if client.waitToResend(ctx, notifier, resends, refusal) {
				resends++
				if refusal.Code == ringwire.CodeStopping {
					frame.pool = batch.routeAgain(ctx, frame, body)
				}
				continue
			}
		}
		settleAnswers(answers, trail, frame.id)
		if !moved || first != nil || client.opts.NoResend {
			return answers, outcome, nil
		}
		first = answers
		if body, err = batch.encodeFrame(ctx, frame, deadlineMs, nil, true); err != nil {
			return keepFirstAnswers(first, err), "partial", err
		}
	}
}

// keepFirstAnswers is the answers of a first exchange with the failure of the second written on
// the operations that were refused for a stale header and so were sent again.
func keepFirstAnswers(first []BatchAnswer, failure error) []BatchAnswer {
	kept := slices.Clone(first)
	for position, answer := range kept {
		var refusal *Error
		switch {
		case !errors.As(answer.Err, &refusal):
		case staleHeader(refusal):
			kept[position] = BatchAnswer{Err: failure}
		case refusal.Code == ringwire.CodeUnavailable && refusal.Outcome != "":
			// The frame was sent again whole, so this operation was carried by the send that failed:
			// what the first send said about it (not_applied above all) no longer holds.
			stale := *refusal
			stale.Outcome = ringwire.WriteUnknown
			kept[position].Err = &stale
		}
	}
	return kept
}

// encodeFrame builds the frame's operations, from built when it is not nil, and encodes them.
// With refresh set, each bucket's header is learned again first.
func (batch *Batch) encodeFrame(ctx context.Context, frame batchFrame, deadlineMs uint32, built []ringwire.Op, refresh bool) ([]byte, error) {
	ops := make([]ringwire.Op, len(frame.ops))
	described := map[*Bucket]bool{}
	for position, place := range frame.ops {
		if built != nil {
			ops[position] = built[place]
			continue
		}
		queued := batch.ops[place]
		again := refresh && !described[queued.bucket]
		described[queued.bucket] = true
		request, err := batch.buildOne(ctx, queued.bucket, queued.build, again)
		if err != nil {
			return nil, fmt.Errorf("ring: building operation %d of the batch for %s: %w", place, queued.bucket.where(), err)
		}
		ops[position] = request.Op
	}
	body, err := ringwire.EncodeRingBatch(ringwire.RingBatchRequest{Prologue: ringwire.RingPrologue{DeadlineMs: deadlineMs}, Ops: ops})
	if err != nil {
		return nil, fmt.Errorf("ring: encoding the batch: %w", err)
	}
	return body, nil
}

// exchange sends one encoded frame to its node and decodes the answers. moved says some answer was
// a refusal that a fresh header can fix.
func (batch *Batch) exchange(ctx context.Context, frame batchFrame, body []byte) (answers []BatchAnswer, outcome string, moved bool, err error) {
	payload, err := batch.client.callAt(ctx, frame.pool, hoarddbwire.OpRingBatch, frame.id, body)
	if err != nil {
		return nil, "", false, err
	}
	reply, err := ringwire.DecodeRingReply(payload)
	if err != nil {
		return nil, "", false, &unreadableReply{cause: fmt.Errorf("ring: decoding the batch reply: %w", err)}
	}
	if len(reply.Answers) != len(frame.ops) {
		return nil, "", false, &unreadableReply{cause: fmt.Errorf("ring: the server answered a batch of %d operations with %d answers", len(frame.ops), len(reply.Answers))}
	}
	answers = make([]BatchAnswer, len(reply.Answers))
	for position, answer := range reply.Answers {
		if answer.Error != nil {
			refusal := &Error{Code: answer.Error.Code, Message: answer.Error.Message, Detail: answer.Error.Detail, Outcome: answer.Error.WriteOutcome}
			answers[position].Err = refusal
			if staleHeader(refusal) {
				moved = true
				if batch.client.opts.NoResend {
					// Send will not describe and send again, so the next Send must.
					queued := batch.ops[frame.ops[position]]
					batch.client.headers.forget(queued.bucket.database, queued.bucket.bucket)
				}
			}
			continue
		}
		lone := answer.Reply
		answers[position] = BatchAnswer{
			Write: writeResult(*lone), Elements: rawList(lone.Elements), Found: lone.Found != nil && *lone.Found,
		}
		copy(answers[position].Lease[:], lone.Lease)
	}
	return answers, reply.Outcome, moved, nil
}

// noteAnswers adds the word of each operation's answer in one send to its trail: a refusal's own
// word (unknown when the server stated none), and for an operation that was answered, what its
// reply says, so a later send that meets a hold cannot make an applied operation look unapplied.
func noteAnswers(trail []outcomeTrail, answers []BatchAnswer) {
	for position, answer := range answers {
		var refusal *Error
		switch {
		case errors.As(answer.Err, &refusal):
			switch refusal.Code {
			case ringwire.CodeUnavailable:
				trail[position].note(wordOf(refusal))
			case ringwire.CodeStopping:
				// Refused before it was ordered: this send of the operation wrote nothing.
				trail[position].note(ringwire.WriteNotApplied)
			}
		case answer.Err == nil:
			trail[position].note(wordOfReply(answer.Write.Outcome))
		}
	}
}

// wordOfReply is the claim of a success reply's write_outcome, as a word of an error frame.
func wordOfReply(outcome string) ringwire.WriteOutcome {
	switch outcome {
	case ringwire.OutcomeApplied, ringwire.OutcomeAppliedDegraded:
		return ringwire.WriteApplied
	case ringwire.OutcomeNotApplied:
		return ringwire.WriteNotApplied
	}
	return ringwire.WriteUnknown
}

// onlyNotApplied returns the first refusal of a frame's answers that says its operation wrote
// nothing (an UNAVAILABLE that says not_applied, or STOPPING, which is refused before the operation
// is ordered) when every UNAVAILABLE of the frame says not_applied: the case in which the whole
// frame is sent again under its request id, and each operation that applied answers Deduped. It
// returns nil when no operation was refused so, and when any UNAVAILABLE says applied, unknown or
// nothing (an older node): that operation may have applied, and the frame's answers stay as they are.
func onlyNotApplied(answers []BatchAnswer) *Error {
	var first *Error
	for _, answer := range answers {
		var refusal *Error
		if !errors.As(answer.Err, &refusal) {
			continue
		}
		switch {
		case refusal.Code == ringwire.CodeStopping:
		case refusal.Code != ringwire.CodeUnavailable:
			continue
		case refusal.Outcome != ringwire.WriteNotApplied:
			return nil
		}
		if first == nil {
			first = refusal
		}
	}
	return first
}

// frameNotApplied is the refusal of a whole frame when it says nothing in the frame was written
// on that send: STOPPING, or UNAVAILABLE with not_applied. Else nil.
func frameNotApplied(err error) *Error {
	var refusal *Error
	if declaredUnknownOutcome(err) || !errors.As(err, &refusal) {
		return nil
	}
	if refusal.Code == ringwire.CodeStopping || (refusal.Code == ringwire.CodeUnavailable && refusal.Outcome == ringwire.WriteNotApplied) {
		return refusal
	}
	return nil
}

// routeAgain is the node the frame goes to after a STOPPING refusal: the owner of its first
// operation in the current view, as a lone keyed write takes its route again on every attempt.
// The frame is never regrouped, so the server's de-duplication by (request id, place) holds; a node
// that is not the owner of the other operations forwards them. When the frame's first operation
// names no document, or its bytes cannot be read, the frame stays on its node.
func (batch *Batch) routeAgain(ctx context.Context, frame batchFrame, body []byte) *memberPool {
	request, err := ringwire.DecodeRingBatch(body)
	if err != nil || len(request.Ops) == 0 || len(request.Ops[0].EncID) == 0 {
		return frame.pool
	}
	bucket := batch.ops[frame.ops[0]].bucket
	return batch.client.lonePool(ctx, bucket.database, bucket.bucket, request.Ops[0].EncID, nil)
}

// settleAnswers writes, on each UNAVAILABLE refusal among the answers, the least certain word of
// every send of its operation. A STOPPING answer says only that its own send wrote nothing, so it is
// folded with the earlier sends as a keyed write's last refusal is (foldTrail): applied on an
// earlier send gives Outcome applied, unknown gives an unknown outcome.
func settleAnswers(answers []BatchAnswer, trail []outcomeTrail, id [16]byte) {
	for position, answer := range answers {
		if refusal := unavailableRefusal(answer.Err); refusal != nil && refusal.Outcome != "" {
			refusal.Outcome = trail[position].word
			continue
		}
		var refusal *Error
		if errors.As(answer.Err, &refusal) && refusal.Code == ringwire.CodeStopping {
			answers[position].Err = foldTrail(answer.Err, id, &trail[position])
		}
	}
}

// settleFrameFailure is the failure of a frame the server refused whole, or whose answers could not
// be had, after its sends: a refusal that is not UNAVAILABLE or STOPPING comes back as it is; those
// two come back by what every send said, as a lone write's do (settleWriteUnavailable): STOPPING
// says its own send wrote nothing and nothing of an earlier send.
func (batch *Batch) settleFrameFailure(err error, frame batchFrame, frameTrail *outcomeTrail, trail []outcomeTrail) error {
	var refusal *Error
	if declaredUnknownOutcome(err) || !errors.As(err, &refusal) || (refusal.Code != ringwire.CodeUnavailable && refusal.Code != ringwire.CodeStopping) {
		return err
	}
	frameTrail.noteAnswered(err)
	for _, seen := range trail {
		if seen.word != "" {
			frameTrail.note(seen.word)
		}
	}
	// Only a frame every send of which said nothing was written comes back as the refusal. A frame
	// refused whole with applied, unknown or no word is declared unknown (spec 5.3), as it always was.
	if frameTrail.word == ringwire.WriteNotApplied {
		return err
	}
	return unknownWriteError(err, frame.id)
}

// waitToResend waits the backoff before the refusal rule's next send of a frame and reports whether
// that send is to be made: false when the call's context ended, or its deadline would pass during
// the wait, so the answers in hand are the result.
func (c *Client) waitToResend(ctx context.Context, notifier *retryNotifier, resends int, refusal *Error) bool {
	delay := c.retryWait(resends + 1)
	notifier.refused(ctx, resends, refusal, delay)
	if deadline, ok := ctx.Deadline(); ok && time.Now().Add(delay).After(deadline) {
		return false
	}
	wait := time.NewTimer(delay)
	defer wait.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-wait.C:
		// Both cases can be ready at once, and select picks one of them at random.
		return ctx.Err() == nil
	}
}
