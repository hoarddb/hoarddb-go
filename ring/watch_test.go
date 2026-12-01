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
	"errors"
	"net"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	ringwire "github.com/hoarddb/hoarddb-wire"

	"github.com/hoarddb/hoarddb-go/hoarddbwire"
)

// waitUntil polls check every 10 ms for up to limit and fails the test with what when it never
// holds.
func waitUntil(t *testing.T, limit time.Duration, what string, check func() bool) {
	t.Helper()
	deadline := time.Now().Add(limit)
	for !check() {
		if time.Now().After(deadline) {
			t.Fatalf("after %v: %s", limit, what)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// TestADeadMemberIsRedialledAndUsedAgain: a member this client marked dead is dialled again in
// the background, and when the dial succeeds its keys go to it again without the caller doing
// anything.
func TestADeadMemberIsRedialledAndUsedAgain(t *testing.T) {
	scene := newRouteScene(t)
	scene.client.redialEvery = 50 * time.Millisecond
	scene.stop("node-c")
	ofA, ofC := scene.keysOwnedBy("app", "node-a", 10), scene.keysOwnedBy("app", "node-c", 10)
	ids := interleave(ofA, ofC)
	answers, err := scene.bucket("app").GetMany(testContext(t), ids, nil)
	if err != nil {
		t.Fatal(err)
	}
	wantAnswersInOrder(t, ids, answers)
	if got := scene.statusOf("node-c"); got != memberDead {
		t.Fatalf("the status of the stopped member is %d, want memberDead", got)
	}
	scene.restart("node-c")
	waitUntil(t, 2*time.Second, "the member that came back is still marked dead: nothing redials it", func() bool {
		return scene.statusOf("node-c") == memberReachable
	})
	answers, err = scene.bucket("app").GetMany(testContext(t), ids, nil)
	if err != nil {
		t.Fatal(err)
	}
	wantAnswersInOrder(t, ids, answers)
	if got := scene.idsAt("node-c"); !sameIDs(got, ofC) {
		t.Fatalf("after it came back node-c received %d keys, want the 10 it owns", len(got))
	}
}

// TestCloseStopsTheBackgroundGoroutine: Close ends the background goroutine even while its
// redial is in flight against an address that accepts and never answers, and nothing dials
// afterwards.
func TestCloseStopsTheBackgroundGoroutine(t *testing.T) {
	scene := newRouteScene(t)
	scene.client.redialEvery = 50 * time.Millisecond
	scene.stop("node-c")
	ids := interleave(scene.keysOwnedBy("app", "node-a", 10), scene.keysOwnedBy("app", "node-c", 10))
	if _, err := scene.bucket("app").GetMany(testContext(t), ids, nil); err != nil {
		t.Fatal(err)
	}
	// A listener on node-c's address that accepts and then says nothing: the redial's TLS
	// handshake waits on it.
	silent, err := net.Listen("tcp", scene.members["node-c"].addr)
	if err != nil {
		t.Fatal(err)
	}
	var accepted atomic.Int64
	var held sync.WaitGroup
	held.Add(1)
	go func() {
		defer held.Done()
		var conns []net.Conn
		defer func() {
			for _, conn := range conns {
				_ = conn.Close()
			}
		}()
		for {
			conn, err := silent.Accept()
			if err != nil {
				return
			}
			conns = append(conns, conn)
			accepted.Add(1)
		}
	}()
	t.Cleanup(func() {
		_ = silent.Close()
		held.Wait()
	})
	waitUntil(t, 2*time.Second, "the background goroutine never redialled the dead member", func() bool { return accepted.Load() > 0 })
	closed := make(chan struct{})
	go func() { _ = scene.client.Close(); close(closed) }()
	select {
	case <-closed:
	case <-time.After(time.Second):
		t.Fatal("Close did not return within 1 s while a background redial was in flight")
	}
	before := accepted.Load()
	time.Sleep(300 * time.Millisecond) // six redial periods
	if after := accepted.Load(); after != before {
		t.Fatalf("%d dials after Close, want none", after-before)
	}
}

// TestAClientThatNeverSplitsStartsNoGoroutine: the background goroutine starts with the first
// view, so a Client that only makes admin calls and small get-many calls never pays for it.
func TestAClientThatNeverSplitsStartsNoGoroutine(t *testing.T) {
	scene := newRouteScene(t)
	for range 50 {
		if _, err := scene.client.DescribeBucket(testContext(t), "app", sceneBucket); err != nil {
			t.Fatal(err)
		}
	}
	ids := scene.keysOwnedBy("app", "node-c", getManySplitMin-1)
	if _, err := scene.bucket("app").GetMany(testContext(t), ids, nil); err != nil {
		t.Fatal(err)
	}
	if scene.client.watchStarted.Load() {
		t.Fatal("a Client that never fetched a view started its background goroutine")
	}
	if _, err := scene.bucket("app").GetMany(testContext(t), scene.keysOwnedBy("app", "node-c", getManySplitMin), nil); err != nil {
		t.Fatal(err)
	}
	if !scene.client.watchStarted.Load() {
		t.Fatal("the first get-many that fetched a view did not start the background goroutine")
	}
}

// TestTheViewIsPolledWithTheHeldNumbers: the background goroutine asks whether the view changed,
// sending the epoch and state_seq it holds, so a node whose view matches answers "unchanged"
// without the table.
func TestTheViewIsPolledWithTheHeldNumbers(t *testing.T) {
	scene := newRouteScene(t)
	scene.client.pollEvery = 100 * time.Millisecond
	if _, err := scene.bucket("app").GetMany(testContext(t), scene.keysOwnedBy("app", "node-a", getManySplitMin), nil); err != nil {
		t.Fatal(err)
	}
	held := hoarddbwire.RingTopologyRequest{Epoch: 4, StateSeq: 9}
	waitUntil(t, time.Second, "the dialled node saw no topology request carrying the held epoch 4 and state_seq 9", func() bool {
		return slices.Contains(scene.topologyAsked("node-a"), held)
	})
	if view := scene.client.view.Load(); view == nil || view.topology.Epoch != 4 || view.topology.StateSeq != 9 {
		t.Fatal("an unchanged answer replaced or dropped the held view")
	}
}

// TestANotOwnerAnswerRefreshesTheViewAtOnce: a NOT_OWNER answer says the view is old now, so the
// Client asks again at once instead of waiting for the two-minute poll.
func TestANotOwnerAnswerRefreshesTheViewAtOnce(t *testing.T) {
	scene := newRouteScene(t) // pollEvery stays at two minutes
	ofC := scene.keysOwnedBy("app", "node-c", getManySplitMin)
	fake := scene.members["node-c"].fake
	fake.answer = func(_ int, read ringwire.RingRead, _ ringwire.RingPrologue) ringwire.RingAnswer {
		if decodeID(read.EncID) == ofC[0] {
			return ringwire.RingAnswer{Error: &ringwire.RingError{Code: ringwire.CodeNotOwner, Message: "this node does not own the slot"}}
		}
		return fake.found(read)
	}
	answers, err := scene.bucket("app").GetMany(testContext(t), ofC, nil)
	if err != nil {
		t.Fatal(err)
	}
	var refusal *Error
	if !errors.As(answers[0].Err, &refusal) || refusal.Code != ringwire.CodeNotOwner {
		t.Fatalf("the key the member refused NOT_OWNER came back as %v, want the refusal as it came", answers[0].Err)
	}
	waitUntil(t, time.Second, "the dialled node saw no second topology request after a NOT_OWNER answer", func() bool {
		return len(scene.topologyAsked("node-a")) >= 2
	})
}

// TestAnOlderViewDoesNotReplaceTheHeldOne: a node that lags behind the cluster must not roll the
// Client's view back.
func TestAnOlderViewDoesNotReplaceTheHeldOne(t *testing.T) {
	held := &Topology{Epoch: 4, StateSeq: 9}
	rows := []struct {
		epoch, stateSeq int64
		want            bool
	}{{4, 9, true}, {4, 10, true}, {5, 0, true}, {4, 8, false}, {3, 99, false}}
	for _, row := range rows {
		if got := notOlder(&Topology{Epoch: row.epoch, StateSeq: row.stateSeq}, held); got != row.want {
			t.Errorf("a view of epoch %d state_seq %d against the held 4 and 9: replaces %v, want %v", row.epoch, row.stateSeq, got, row.want)
		}
	}
	scene := newRouteScene(t)
	first := scene.client.routingView(testContext(t))
	older := *first.topology
	older.StateSeq = 8
	scene.client.replaceView(&older)
	if scene.client.view.Load() != first {
		t.Fatal("a view with a lower state_seq replaced the held one")
	}
}

// TestAPoolWhoseMemberLeftIsClosed: the connections to a member that left the cluster are closed
// and its pool is forgotten when the view that no longer lists it arrives; the pool Dial opened is
// kept whatever the view says, because every un-routed call goes out on it.
func TestAPoolWhoseMemberLeftIsClosed(t *testing.T) {
	scene := newRouteScene(t)
	if _, err := scene.bucket("app").GetMany(testContext(t), scene.keysOwnedBy("app", "node-c", getManySplitMin), nil); err != nil {
		t.Fatal(err)
	}
	first := scene.client.view.Load()
	left := first.pools["node-c"]
	if !left.links[0].up() {
		t.Fatal("the get-many opened no connection to node-c")
	}
	smaller := *first.topology
	smaller.StateSeq = 10
	smaller.Members = nil
	for _, member := range first.topology.Members {
		if member.ID == "node-b" { // node-a, the dialled node, and node-c both leave
			smaller.Members = append(smaller.Members, member)
		}
	}
	scene.client.replaceView(&smaller)
	now := scene.client.view.Load()
	if now == first || now.pools["node-c"] != nil || now.pools["node-b"] == nil {
		t.Fatalf("the new view was not stored with the pools of its members only: %v", now.pools)
	}
	if left.links[0].up() {
		t.Fatal("the connection to the member that left is still open")
	}
	scene.client.poolsLock.Lock()
	_, kept := scene.client.pools[poolKey(left.addr)]
	_, home := scene.client.pools[poolKey(scene.client.home.addr)]
	scene.client.poolsLock.Unlock()
	if kept {
		t.Fatal("the pool of the member that left is still in Client.pools")
	}
	if !home || !scene.client.home.links[0].up() {
		t.Fatal("the pool Dial opened was closed or forgotten because its member left the view")
	}
}
