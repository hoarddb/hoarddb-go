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

	"github.com/hoarddb/hoarddb-bson/bson"
	ringwire "github.com/hoarddb/hoarddb-wire"

	"github.com/hoarddb/hoarddb-go/hoarddbwire"
)

// getManyFrameKeys is the most keys one RING_GET_MANY frame carries.
const getManyFrameKeys = 255

// getManyFramesInFlight bounds how many frames one GetMany call has on the connection at once, so
// a call with a million ids queues its frames and does not open a million waiters.
const getManyFramesInFlight = 16

// Key names one document for [Client.GetMany].
type Key struct {
	// Bucket is the bucket the document lives in. Keys of one call may name different buckets and
	// databases; every Bucket must belong to the Client the call is made on.
	Bucket *Bucket
	// ID is the document id.
	ID string
	// Fields names the scalar fields to return (a get_fields); nil returns the whole document, as Get does.
	Fields []string
	// Local lets a ready copy on the node answer this key; its answer then says ServedFrom "local".
	// In a call of 2 keys or more, the keys sent with Local are grouped by copy holder, so fewer
	// frames cover them.
	Local bool
}

// GetAnswer is what one key of a get-many came to. A document that is not there is Found false
// with no Err: a miss is data, as in a list.
type GetAnswer struct {
	// Doc is the document, when Found.
	Doc bson.Raw
	// Found says the document exists.
	Found bool
	// Err is the server's refusal of this key, an *[Error], or the reason the key could not be
	// built; the other members are zero when it is set.
	Err error
	// ServedFrom is "local" when a ready copy on the node answered and "owner" when the owner did
	// (when the server says which); empty otherwise.
	ServedFrom string
}

// GetMany reads the documents of keys, on any buckets and databases, and returns one answer per
// key in the order of keys. It is one read of many ids, with a slot per key instead of a
// result that omits what is missing: a missing document is Found false, and a key the server
// refused (a bucket the session may not read, a document too large for the reply, an owner that is
// down) is that key's Err while the rest are answered. The returned error is for a failure of a
// whole frame (the connection, a refusal that names no key); then the answers are nil.
//
// A call of 2 keys or more is split by owner: the Client learns the cluster's layout from the node
// it was dialled at, sends one frame per owner in parallel, each on a connection to that owner, and
// rejoins the answers in order, so every key is read where it lives instead of being forwarded. A
// key whose owner the driver cannot route to (it published no client address, or its database is
// not one the session may see) goes to the dialled node, which forwards it. A member this client
// cannot reach is skipped for the next node of the key's copy set, and a frame whose connection
// ended is sent once more to another node (never with [Options.NoResend]). A smaller call is one
// frame to the dialled node.
//
// More than 255 keys for one node are sent as concurrent frames of 255. Each key is read
// at its owner's current state: the keys are not one snapshot. A key refused because its bucket's
// declaration or id moved describes that bucket again once and is sent once more with its bucket's
// other such keys. A server that does not know the opcode answers with its own refusal, which is
// returned as it came; nothing falls back to lone reads. [WithWriteDeadline] sets the frame's
// deadline_ms: keys not read when it is spent answer UNAVAILABLE. A request id option is ignored:
// reads are repeatable and a frame draws its own.
func (c *Client) GetMany(ctx context.Context, keys []Key, options ...CallOption) ([]GetAnswer, error) {
	config := newCallConfig(options)
	answers := make([]GetAnswer, len(keys))
	work := make([]manyRead, 0, len(keys))
	var checkedFields []string
	for index, key := range keys {
		switch {
		case key.Bucket == nil:
			return nil, refuse(ringwire.CodeInvalidArgument, "key %d of the get-many names no Bucket. Set Key.Bucket with Client.Bucket(database, name)", index)
		case key.Bucket.client != c:
			return nil, refuse(ringwire.CodeInvalidArgument, "key %d of the get-many names a Bucket of another Client. Make the Bucket with the Client that calls GetMany", index)
		case key.Bucket.batch != nil:
			return nil, refuse(ringwire.CodeInvalidArgument, "key %d of the get-many names %s through Bucket.In(batch), and a batch carries writes only. Use a Bucket that was not made with In", index, key.Bucket.where())
		}
		encoded, _, err := encodedID(key.ID)
		if err != nil {
			answers[index].Err = err
			continue
		}
		// The frame's codec refuses a bad Fields list for the whole frame; the key that carries
		// it is refused here, so the other keys are still read. A call's ids usually share one
		// list, so it is judged once.
		if key.Fields != nil && (checkedFields == nil || !slices.Equal(key.Fields, checkedFields)) {
			if err := ringwire.CheckRingGetFields(key.Fields); err != nil {
				answers[index].Err = fmt.Errorf("ring: key %d of the get-many (%q in %s): %w", index, key.ID, key.Bucket.where(), err)
				continue
			}
			checkedFields = key.Fields
		}
		work = append(work, manyRead{index: index, key: key, encoded: encoded})
	}
	infos := c.manyHeaders(ctx, work, answers)
	live := work[:0]
	for _, read := range work {
		if answers[read.index].Err == nil {
			live = append(live, read)
		}
	}
	if err := c.sendMany(ctx, config.deadlineMs, live, infos, answers); err != nil {
		return nil, err
	}
	if err := c.resendMoved(ctx, config.deadlineMs, live, infos, answers); err != nil {
		return nil, err
	}
	return answers, nil
}

// GetMany reads the documents ids of this bucket in one frame (more than 255 ids go as concurrent
// frames), each as Get does, or as GetFields does when fields is not nil. See [Client.GetMany].
func (b *Bucket) GetMany(ctx context.Context, ids []string, fields []string, options ...CallOption) ([]GetAnswer, error) {
	keys := make([]Key, len(ids))
	for index, id := range ids {
		keys[index] = Key{Bucket: b, ID: id, Fields: fields}
	}
	return b.client.GetMany(ctx, keys, options...)
}

// manyRead is one key of the call with its encoded id; index is its place in the answers.
type manyRead struct {
	index   int
	key     Key
	encoded []byte
}

// bucketKey names a bucket for the per-call header table.
func bucketKey(bucket *Bucket) string { return bucket.database + "\x00" + bucket.bucket }

// manyHeaders learns the header of every distinct bucket of work, from the cache or by one
// describe each. A bucket that cannot be described fails its own keys and no others.
func (c *Client) manyHeaders(ctx context.Context, work []manyRead, answers []GetAnswer) map[string]BucketInfo {
	infos := map[string]BucketInfo{}
	failed := map[string]error{}
	for _, read := range work {
		name := bucketKey(read.key.Bucket)
		if _, ok := infos[name]; ok {
			continue
		}
		if err, ok := failed[name]; ok {
			answers[read.index].Err = err
			continue
		}
		info, err := read.key.Bucket.Info(ctx)
		if err != nil {
			failed[name] = err
			answers[read.index].Err = err
			continue
		}
		infos[name] = info
	}
	return infos
}

// manyGroup is the reads of one call that go to one member, and the pool that carries them.
type manyGroup struct {
	member string // the member id; "" is the dialled node
	pool   *memberPool
	reads  []manyRead
}

// memberDown is the state of a member the cluster marks down: it keeps its rank and serves nothing.
const memberDown = "down"

// copiesOf is the member ids of the copy set of slot of database, best first, with the members the
// cluster marks down left out: a down member keeps its rank and answers nothing. It is empty when
// the database is not in the view.
func (v *routeView) copiesOf(database string, slot uint16) []string {
	ranked := v.topology.Copies(database, slot)
	copies := make([]string, 0, len(ranked))
	for _, member := range ranked {
		if member.State != memberDown {
			copies = append(copies, member.ID)
		}
	}
	return copies
}

// planMany groups reads by the member that should answer them, and returns the reads no node can
// carry. Under getManySplitMin keys with no view held, and when no view can be fetched, it is one
// group for the dialled node, which is what a get-many was before the driver routed; so a Client
// that never sends a larger get-many asks for no topology and opens no connection to another
// member. With a view, each key goes to its owner, or to the next node of its copy set when this
// client cannot use the owner, or to the dialled node when it can use none of them. A member in
// avoid ("" for the dialled node) is not used: a frame of this call just lost its connection to it.
func (c *Client) planMany(ctx context.Context, reads []manyRead, avoid map[string]bool) (groups []manyGroup, unreachable []manyRead) {
	view := c.view.Load()
	if view == nil && len(reads) >= getManySplitMin {
		view = c.routingView(ctx)
	}
	if view == nil {
		return []manyGroup{{pool: c.home, reads: reads}}, nil
	}
	keys := make([]planKey, len(reads))
	for position, read := range reads {
		bucket := read.key.Bucket
		keys[position] = planKey{index: position, local: read.key.Local,
			copies: view.copiesOf(bucket.database, hoarddbwire.RingSlot(bucket.database, bucket.bucket, read.encoded))}
	}
	plan := planFrames(keys, getManySplitMin, func(member string) bool { return !avoid[member] && c.usable(view, member) }, view.memberIDs())
	groups = make([]manyGroup, 0, len(plan.frames))
	for _, frame := range plan.frames {
		group := manyGroup{member: frame.member, pool: c.home, reads: make([]manyRead, len(frame.keys))}
		if frame.member != "" {
			group.pool = view.pools[frame.member]
		}
		for position, index := range frame.keys {
			group.reads[position] = reads[index]
		}
		groups = append(groups, group)
	}
	for _, index := range plan.unreachable {
		unreachable = append(unreachable, reads[index])
	}
	return groups, unreachable
}

// sendMany sends reads as one group of frames per member (planMany) and puts each answer in its
// place. A frame is planned again, once, in two cases. It was never sent: its member turned out
// to be unreachable (the dial marked the member in this client's view) or left the cluster between
// the plan and the send, so the keys go to the next node of their copy set or to the dialled node. Or its connection ended after the frame was sent: a get-many is a
// read and may be repeated, so its keys are sent once more with that member left out of the plan
// (never with Options.NoResend, whose contract is that a frame goes out at most once). It returns
// the first failure of a whole frame that was not planned again.
func (c *Client) sendMany(ctx context.Context, deadlineMs uint32, reads []manyRead, infos map[string]BucketInfo, answers []GetAnswer) error {
	avoid := map[string]bool{}
	again, err := c.sendPlanned(ctx, deadlineMs, reads, infos, answers, avoid, true)
	if err != nil || len(again) == 0 {
		return err
	}
	// Request order, so the frames of 255 hold the earliest keys first.
	slices.SortFunc(again, func(left, right manyRead) int { return left.index - right.index })
	_, err = c.sendPlanned(ctx, deadlineMs, again, infos, answers, avoid, false)
	return err
}

// sendPlanned plans reads and sends each group cut into frames of 255, up to
// getManyFramesInFlight frames at once over all members. It stops starting frames once one
// failed and returns that failure; while replan is true, the reads of a frame that may be planned
// again (sendMany) are returned instead of failing the call, and a member whose connection ended
// under a frame is added to avoid.
func (c *Client) sendPlanned(ctx context.Context, deadlineMs uint32, reads []manyRead, infos map[string]BucketInfo, answers []GetAnswer,
	avoid map[string]bool, replan bool) ([]manyRead, error) {
	groups, unreachable := c.planMany(ctx, reads, avoid)
	for _, read := range unreachable {
		answers[read.index] = GetAnswer{Err: fmt.Errorf("ring: no node of the cluster could be reached for %q in %s: %w. "+
			"Check that the servers are running and that this host can reach the addresses they publish", read.key.ID, read.key.Bucket.where(), c.home.lastDialErr())}
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	var (
		group     sync.WaitGroup
		once      sync.Once
		failure   error
		slots     = make(chan struct{}, getManyFramesInFlight)
		againLock sync.Mutex
		again     []manyRead
	)
send:
	for _, routed := range groups {
		for start := 0; start < len(routed.reads); start += getManyFrameKeys {
			chunk := routed.reads[start:min(start+getManyFrameKeys, len(routed.reads))]
			select {
			case slots <- struct{}{}:
			case <-ctx.Done():
			}
			if ctx.Err() != nil {
				break send
			}
			group.Add(1)
			go func() {
				defer group.Done()
				defer func() { <-slots }()
				err := c.sendFrame(ctx, routed.pool, deadlineMs, chunk, infos, answers)
				if err == nil {
					return
				}
				// The dial failed and marked the member (failure.go): the keys can go elsewhere.
				memberGone := routed.pool.status() != memberReachable
				lostConnection := endedAfterSend(err) && !c.opts.NoResend
				// No byte of the frame was written: its member left the cluster between the plan
				// and the send, or its dial was cut short. The keys can go elsewhere.
				neverLeft := errors.Is(err, errNotSent) && !errors.Is(err, hoarddbwire.ErrFrameTooLarge)
				if replan && ctx.Err() == nil && (memberGone || lostConnection || neverLeft) {
					againLock.Lock()
					again = append(again, chunk...)
					if lostConnection || neverLeft {
						avoid[routed.member] = true
					}
					againLock.Unlock()
					return
				}
				once.Do(func() { failure = err; cancel() })
			}()
		}
	}
	group.Wait()
	if failure != nil {
		return nil, failure
	}
	return again, ctx.Err()
}

// sendFrame sends one frame of at most 255 keys on pool and decodes its answers into answers.
func (c *Client) sendFrame(ctx context.Context, pool *memberPool, deadlineMs uint32, chunk []manyRead, infos map[string]BucketInfo, answers []GetAnswer) error {
	request := ringwire.RingGetManyRequest{Prologue: ringwire.RingPrologue{DeadlineMs: deadlineMs}, Reads: make([]ringwire.RingRead, len(chunk))}
	for position, read := range chunk {
		class := byte(ringwire.RingClassGet)
		if read.key.Fields != nil {
			class = ringwire.RingClassGetFields
		}
		built := readHeader(infos[bucketKey(read.key.Bucket)], class, read.encoded)
		built.Fields = read.key.Fields
		built.Options = ringwire.RingReadOptions{Local: read.key.Local}
		request.Reads[position] = built
	}
	body, err := ringwire.EncodeRingGetMany(request)
	if err != nil {
		return fmt.Errorf("ring: encoding the get-many frame: %w", err)
	}
	payload, err := c.callAt(ctx, pool, hoarddbwire.OpRingGetMany, c.NextRequestID(), body)
	if err != nil {
		if staleView(err) {
			c.wakeRefresh()
		}
		return err
	}
	reply, err := ringwire.DecodeRingReply(payload)
	if err != nil {
		return unreadable("decoding the get-many reply: %w", err)
	}
	if len(reply.Answers) != len(chunk) {
		return unreadable("the server answered a get-many of %d keys with %d answers", len(chunk), len(reply.Answers))
	}
	stale := false
	for position, answer := range reply.Answers {
		answers[chunk[position].index] = getAnswerOf(answer, chunk[position].key)
		stale = stale || staleView(answers[chunk[position].index].Err)
	}
	if stale {
		// The view this frame was routed with is old; the poll would notice only in minutes.
		c.wakeRefresh()
	}
	return nil
}

// getAnswerOf turns the answer of one key into a GetAnswer.
func getAnswerOf(answer ringwire.RingAnswer, key Key) GetAnswer {
	if answer.Error != nil {
		return GetAnswer{Err: &Error{Code: answer.Error.Code, Message: answer.Error.Message, Detail: answer.Error.Detail}}
	}
	lone := answer.Reply
	if lone.Found == nil || !*lone.Found {
		return GetAnswer{}
	}
	if len(lone.Elements) != 1 {
		return GetAnswer{Err: unreadable("the server answered %q of %s as found with %d documents, want 1", key.ID, key.Bucket.where(), len(lone.Elements))}
	}
	return GetAnswer{Doc: bson.Raw(lone.Elements[0]), Found: true, ServedFrom: lone.Served}
}

// movedRead is a key refused for a reason a fresh bucket header can fix.
type movedRead struct {
	read    manyRead
	refusal *Error
}

// resendMoved describes again, once, each bucket that answered a key with a refusal a fresh header
// can fix (SCHEMA_NOT_CURRENT, or an unknown bucket id when the header really changed), as a lone
// Get does, and sends only those keys once more. A key still refused keeps its refusal. With
// [Options.NoResend] nothing is described or sent: the keys keep their refusals and the headers
// of their buckets are forgotten.
func (c *Client) resendMoved(ctx context.Context, deadlineMs uint32, reads []manyRead, infos map[string]BucketInfo, answers []GetAnswer) error {
	moved := map[string][]movedRead{}
	var order []string
	for _, read := range reads {
		var refusal *Error
		if !errors.As(answers[read.index].Err, &refusal) || !staleHeader(refusal) {
			continue
		}
		if c.opts.NoResend {
			// The key keeps its refusal; the next call describes its bucket again.
			c.headers.forget(read.key.Bucket.database, read.key.Bucket.bucket)
			continue
		}
		name := bucketKey(read.key.Bucket)
		if _, seen := moved[name]; !seen {
			order = append(order, name)
		}
		moved[name] = append(moved[name], movedRead{read: read, refusal: refusal})
	}
	var again []manyRead
	for _, name := range order {
		keys := moved[name]
		bucket := keys[0].read.key.Bucket
		fresh, err := c.DescribeBucket(ctx, bucket.database, bucket.bucket)
		if err != nil {
			for _, key := range keys {
				answers[key.read.index].Err = fmt.Errorf("refreshing the header of %s after %s: %w", bucket.where(), key.refusal.Code, err)
			}
			continue
		}
		old := infos[name]
		changed := fresh.ID != old.ID || fresh.DeclVersion != old.DeclVersion || fresh.SchemaVersionSeen != old.SchemaVersionSeen
		infos[name] = fresh
		for _, key := range keys {
			if key.refusal.Code == ringwire.CodeSchemaNotCurrent || changed {
				again = append(again, key.read)
			}
		}
	}
	if len(again) == 0 {
		return nil
	}
	// Request order, so the frames of 255 hold the earliest keys first.
	slices.SortFunc(again, func(left, right manyRead) int { return left.index - right.index })
	return c.sendMany(ctx, deadlineMs, again, infos, answers)
}
