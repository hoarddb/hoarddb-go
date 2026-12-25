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
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/hoarddb/hoarddb-bson/bson"
	ringwire "github.com/hoarddb/hoarddb-wire"

	"github.com/hoarddb/hoarddb-go/hoarddbwire"
)

// sceneBucket is the bucket every fake of the routing scene serves, in both databases.
const sceneBucket = "users"

// sceneMember is one node of the routing scene: a get-many fake behind a handler that also
// answers the topology request and counts what arrived.
type sceneMember struct {
	t                  *testing.T
	fixture, unchanged []byte // the two topology replies
	id                 string
	addr               string // the address the member listens at, the same after a restart
	fake               *getManyFake
	server             *fakeServer
	logins             atomic.Int64
	// refuseTopology makes the member refuse the topology request.
	refuseTopology atomic.Bool
	// holdTopology makes the member leave the topology request unanswered.
	holdTopology atomic.Bool

	// onGetMany, when set, sees each get-many frame before the fake does; when it returns true the
	// fake never sees the frame (the hook answered it, or closed the connection under it).
	onGetMany func(conn *fakeConn, frame hoarddbwire.Frame) bool

	// batches counts the batch frames the member received.
	batches atomic.Int64
	// onBatch, when set, sees each batch frame before the scene refuses it; when it returns true
	// the scene never sees the frame (the hook closed the connection under it).
	onBatch func(conn *fakeConn, frame hoarddbwire.Frame) bool

	lock  sync.Mutex
	asked []hoarddbwire.RingTopologyRequest // the topology requests it saw, in order
	// moved is set by setFixture: the held numbers 4 and 9 no longer get "unchanged".
	moved bool
	// keyedIDs is the request id of every lone keyed frame the member received, in order.
	keyedIDs [][16]byte
	// onKeyed, when set, sees each lone keyed frame before the fake refuses it; when it returns
	// true the fake never sees the frame (the hook answered it, or closed the connection). Set it
	// with setOnKeyed.
	onKeyed func(conn *fakeConn, frame hoarddbwire.Frame) bool
}

// setOnKeyed installs the member's keyed hook.
func (m *sceneMember) setOnKeyed(hook func(conn *fakeConn, frame hoarddbwire.Frame) bool) {
	m.lock.Lock()
	m.onKeyed = hook
	m.lock.Unlock()
}

// handle is the member's frame handler: the topology request is answered from the fixture, a
// get-many frame goes through the onGetMany hook, and everything else is the fake's.
func (m *sceneMember) handle(conn *fakeConn, frame hoarddbwire.Frame) {
	if frame.Op == hoarddbwire.OpRingGetMany && m.onGetMany != nil && m.onGetMany(conn, frame) {
		return
	}
	switch frame.Op {
	case hoarddbwire.OpRingTopology:
	case hoarddbwire.OpRingKeyed:
		m.lock.Lock()
		m.keyedIDs = append(m.keyedIDs, frame.ID)
		hook := m.onKeyed
		m.lock.Unlock()
		// Counted before it is answered: a test reads the count as soon as its call returns.
		m.fake.lone.Add(1)
		if hook == nil || !hook(conn, frame) {
			conn.refuse(frame, ringwire.CodeInvalidArgument, "the fake serves no lone request")
		}
		return
	case hoarddbwire.OpRingBatch:
		m.batches.Add(1)
		if m.onBatch != nil && m.onBatch(conn, frame) {
			return
		}
		conn.refuse(frame, ringwire.CodeInvalidArgument, "the scene serves no batch")
		return
	default:
		m.fake.handle(conn, frame)
		return
	}
	request, ok := topologyRequestOf(m.t, frame.Payload)
	if !ok {
		return
	}
	m.lock.Lock()
	m.asked = append(m.asked, request)
	fixture, moved := m.fixture, m.moved
	m.lock.Unlock()
	switch {
	case m.holdTopology.Load():
	case m.refuseTopology.Load():
		conn.refuse(frame, ringwire.CodeUnavailable, "the scene refuses the topology request")
	case request.Epoch == 4 && request.StateSeq == 9 && !moved:
		conn.reply(frame, m.unchanged)
	default:
		conn.reply(frame, fixture)
	}
}

// setFixture makes the member answer every topology request with fixture from now on: the view
// moved past the fixture's epoch 4 and state_seq 9, so a request carrying them is no longer
// answered "unchanged".
func (m *sceneMember) setFixture(fixture []byte) {
	m.lock.Lock()
	m.fixture, m.moved = fixture, true
	m.lock.Unlock()
}

// dropConnectionOnGetMany makes the member close the connection, without an answer, under the
// first `times` get-many frames it receives, and returns the counter of the frames it dropped.
func (m *sceneMember) dropConnectionOnGetMany(times int64) *atomic.Int64 {
	dropped := &atomic.Int64{}
	m.onGetMany = func(conn *fakeConn, _ hoarddbwire.Frame) bool {
		if dropped.Add(1) > times {
			dropped.Add(-1)
			return false
		}
		_ = conn.raw.Close()
		return true
	}
	return dropped
}

// keyTally counts, per document id, the reads of the get-many frames a member dropped.
type keyTally struct {
	lock   sync.Mutex
	counts map[string]int
}

// sends is how many times id was read in a dropped frame.
func (t *keyTally) sends(id string) int {
	t.lock.Lock()
	defer t.lock.Unlock()
	return t.counts[id]
}

// total is the reads of all the dropped frames.
func (t *keyTally) total() int {
	t.lock.Lock()
	defer t.lock.Unlock()
	sum := 0
	for _, count := range t.counts {
		sum += count
	}
	return sum
}

// dropEveryGetManyAndTally makes the member close the connection, without an answer, under every
// get-many frame it receives, and counts the keys of those frames by id. A test that asks "was this
// key sent a third time" counts keys and not frames: the driver may put the keys it sends to one
// node into one frame or two (keys whose copy set is that node, and keys it can only give to the
// dialled node), and a frame that arrives after the connection was dropped is not seen at all.
func (m *sceneMember) dropEveryGetManyAndTally(t *testing.T) *keyTally {
	tally := &keyTally{counts: map[string]int{}}
	m.onGetMany = func(conn *fakeConn, frame hoarddbwire.Frame) bool {
		request, err := ringwire.DecodeRingGetMany(frame.Payload)
		if err != nil {
			t.Errorf("decoding a get-many frame: %v", err)
		} else {
			tally.lock.Lock()
			for _, read := range request.Reads {
				tally.counts[decodeID(read.EncID)]++
			}
			tally.lock.Unlock()
		}
		_ = conn.raw.Close()
		return true
	}
	return tally
}

// routeScene is three fake nodes, node-a, node-b and node-c, that answer the topology request
// with the committed three-member fixture (epoch 4, state_seq 9; node-b down; database app at
// RF 2 and logs at RF 1), and a Client dialled to node-a that pins all three. The fixture's
// members carry no client address, so the scene gives the Client each fake's address through
// the dialAddr seam.
type routeScene struct {
	t        *testing.T
	client   *Client
	members  map[string]*sceneMember
	topology *Topology // the fixture's view, decoded for the scene's own questions
}

// newRouteScene builds the scene with a Client of one connection per member.
func newRouteScene(t *testing.T) *routeScene {
	t.Helper()
	return newRouteSceneWith(t, nil)
}

// newRouteSceneWith builds the scene and lets adjust change the Client's options before Dial.
func newRouteSceneWith(t *testing.T, adjust func(scene *routeScene, opts *Options)) *routeScene {
	t.Helper()
	fixture, unchanged := topologyFixtureBytes(t, "topology-three-members.bin"), topologyFixtureBytes(t, "topology-unchanged.bin")
	decoded, err := hoarddbwire.DecodeRingTopology(fixture)
	if err != nil {
		t.Fatalf("decoding the topology fixture: %v", err)
	}
	scene := &routeScene{t: t, members: map[string]*sceneMember{}, topology: topologyOf(decoded)}
	var pins []string
	for _, id := range []string{"node-a", "node-b", "node-c"} {
		member := &sceneMember{id: id}
		fake := &getManyFake{t: t, ids: map[string]uint64{sceneBucket: 100}}
		fake.decl.Store(1)
		fake.answer = func(_ int, read ringwire.RingRead, _ ringwire.RingPrologue) ringwire.RingAnswer {
			return fake.found(read)
		}
		member.fake = fake
		member.t, member.fixture, member.unchanged = t, fixture, unchanged
		member.server = startFakeServer(t, member.handle)
		member.server.servesTopology = true
		member.addr = member.server.addr()
		member.server.onAuth = func(hoarddbwire.Frame) { member.logins.Add(1) }
		scene.members[id] = member
		pins = append(pins, member.server.fingerprint)
	}
	home := scene.members["node-a"].server
	opts := Options{Addr: home.addr(), User: "root", Password: fakePassword, Fingerprints: pins, PoolSize: 1}
	if adjust != nil {
		adjust(scene, &opts)
	}
	scene.client = dialWith(t, opts)
	scene.client.dialAddr = func(member Member) string {
		if known, ok := scene.members[member.ID]; ok {
			return known.addr
		}
		return ""
	}
	return scene
}

// bucket is the scene's bucket in database.
func (s *routeScene) bucket(database string) *Bucket { return s.client.Bucket(database, sceneBucket) }

// slotOf is the slot of document id of the scene's bucket in database.
func (s *routeScene) slotOf(database, id string) uint16 {
	s.t.Helper()
	encoded, err := hoarddbwire.EncodeStringID(id)
	if err != nil {
		s.t.Fatal(err)
	}
	return hoarddbwire.RingSlot(database, sceneBucket, encoded)
}

// keysOwnedBy is n document ids of the scene's bucket in database whose owner, by the fixture,
// is memberID: it scans k0, k1, ... and keeps the ones that member owns.
func (s *routeScene) keysOwnedBy(database, memberID string, n int) []string {
	s.t.Helper()
	var ids []string
	for number := 0; len(ids) < n; number++ {
		if number > 1_000_000 {
			s.t.Fatalf("no %d keys of %s are owned by %s in the fixture", n, database, memberID)
		}
		id := fmt.Sprintf("k%d", number)
		if owner, ok := s.topology.Owner(database, s.slotOf(database, id)); ok && owner.ID == memberID {
			ids = append(ids, id)
		}
	}
	return ids
}

// framesAt is the get-many frames memberID received, in arrival order.
func (s *routeScene) framesAt(memberID string) []ringwire.RingGetManyRequest {
	fake := s.members[memberID].fake
	fake.lock.Lock()
	defer fake.lock.Unlock()
	return slices.Clone(fake.requests)
}

// idsAt is the document ids of every get-many frame memberID received, in arrival order.
func (s *routeScene) idsAt(memberID string) []string {
	var ids []string
	for _, frame := range s.framesAt(memberID) {
		for _, read := range frame.Reads {
			ids = append(ids, decodeID(read.EncID))
		}
	}
	return ids
}

// topologyAsked is the topology requests memberID received, in arrival order.
func (s *routeScene) topologyAsked(memberID string) []hoarddbwire.RingTopologyRequest {
	member := s.members[memberID]
	member.lock.Lock()
	defer member.lock.Unlock()
	return slices.Clone(member.asked)
}

// loginsAt is how many logins memberID received.
func (s *routeScene) loginsAt(memberID string) int64 { return s.members[memberID].logins.Load() }

// stop closes memberID's listener, so every dial to it is refused from now on.
func (s *routeScene) stop(memberID string) {
	s.t.Helper()
	if err := s.members[memberID].server.listener.Close(); err != nil {
		s.t.Fatal(err)
	}
}

// statusOf is what the Client knows about reaching memberID.
func (s *routeScene) statusOf(memberID string) memberStatus {
	s.t.Helper()
	view := s.client.routingView(testContext(s.t))
	if view == nil || view.pools[memberID] == nil {
		s.t.Fatalf("the Client holds no pool for %s", memberID)
	}
	return view.pools[memberID].status()
}

// restart brings memberID back on the address and with the key it had before stop.
func (s *routeScene) restart(memberID string) {
	s.t.Helper()
	member := s.members[memberID]
	old := member.server
	member.server = startFakeServerAt(s.t, member.addr, old.tlsConfig, old.fingerprint, member.handle)
	member.server.onAuth, member.server.servesTopology = old.onAuth, true
	// Cleanups run last-in first-out, and the new server's cleanup waits for its connections to
	// end: the Client must be closed before it, not after.
	closeAtCleanup(s.t, s.client)
}

// loneAt is how many lone keyed frames memberID received.
func (s *routeScene) loneAt(memberID string) int64 { return s.members[memberID].fake.lone.Load() }

// loneTotal is how many lone keyed frames the three members received between them.
func (s *routeScene) loneTotal() int64 {
	return s.loneAt("node-a") + s.loneAt("node-b") + s.loneAt("node-c")
}

// keyedIDs is the request ids of the lone keyed frames memberID received, in order.
func (s *routeScene) keyedIDs(memberID string) [][16]byte {
	member := s.members[memberID]
	member.lock.Lock()
	defer member.lock.Unlock()
	return slices.Clone(member.keyedIDs)
}

// refuseKeyed makes memberID answer its next times lone keyed frames with the refusal code (every
// one of them when times is negative), and each frame after those with a reply the driver decodes
// as a success: a write that was applied, and a document that was found.
func (s *routeScene) refuseKeyed(memberID string, code ringwire.Code, times int) {
	s.t.Helper()
	found := true
	document, err := bson.Marshal(bson.D{{Key: "_id_", Value: "answered"}})
	if err != nil {
		s.t.Fatal(err)
	}
	success, err := ringwire.EncodeRingReply(ringwire.RingReply{WriteOutcome: "applied", Found: &found, Elements: [][]byte{document}})
	if err != nil {
		s.t.Fatal(err)
	}
	seen := 0 // under the member's serve goroutines one at a time: PoolSize 1, one connection
	var lock sync.Mutex
	s.members[memberID].setOnKeyed(func(conn *fakeConn, frame hoarddbwire.Frame) bool {
		lock.Lock()
		seen++
		refuse := times < 0 || seen <= times
		lock.Unlock()
		if refuse {
			conn.refuse(frame, code, "the scene refuses this request for now")
		} else {
			conn.reply(frame, success)
		}
		return true
	})
}
