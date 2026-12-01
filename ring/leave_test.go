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
	"fmt"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-go/hoarddbwire"
)

// topologyWithout is the scene's view one state_seq later with the members gone removed: what the
// poll brings back after they left the cluster. The slot ranking still names them, as the
// fixture's does, so a key they owned has a copy set whose first name has no pool.
func (s *routeScene) topologyWithout(held *Topology, gone ...string) *Topology {
	smaller := *held
	smaller.StateSeq = held.StateSeq + 1
	smaller.Members = nil
	for _, member := range held.Members {
		if !contains(gone, member.ID) {
			smaller.Members = append(smaller.Members, member)
		}
	}
	return &smaller
}

func contains(list []string, want string) bool {
	for _, entry := range list {
		if entry == want {
			return true
		}
	}
	return false
}

// holdKeyed makes memberID park every lone keyed frame, unanswered, until the test ends, and
// returns a channel that gets one value per frame that arrived.
func (s *routeScene) holdKeyed(memberID string) <-chan struct{} {
	arrived := make(chan struct{}, 16)
	parked := make(chan struct{})
	s.t.Cleanup(sync.OnceFunc(func() { close(parked) })) // before the server's cleanup, which waits for its handlers
	s.members[memberID].setOnKeyed(func(*fakeConn, hoarddbwire.Frame) bool {
		arrived <- struct{}{}
		<-parked
		return true
	})
	return arrived
}

// TestAnInFlightCallOnAMemberThatLeftIsNotReportedAsAClosedClient: when a new view no longer lists
// a member, the Client closes its connections to it. A call waiting on one of them is not told
// "the client is closed": the Client is open. A write is told what happened and that it may have
// been applied, with the request id to retry under; a read is sent once more to another node.
func TestAnInFlightCallOnAMemberThatLeftIsNotReportedAsAClosedClient(t *testing.T) {
	t.Run("a write", func(t *testing.T) {
		scene := newRouteScene(t)
		arrived := scene.holdKeyed("node-c")
		id := scene.keysOwnedBy("app", "node-c", 1)[0]
		requestID := scene.client.NextRequestID()
		returned := make(chan error, 1)
		go func() {
			_, err := scene.bucket("app").Insert(testContext(t), id, Doc{"Name": "Ada"}, WithRequestID(requestID))
			returned <- err
		}()
		select {
		case <-arrived:
		case <-time.After(5 * time.Second):
			t.Fatal("the write never arrived at its owner")
		}
		scene.client.replaceView(scene.topologyWithout(scene.client.view.Load().topology, "node-c"))
		var err error
		select {
		case err = <-returned:
		case <-time.After(5 * time.Second):
			t.Fatal("the write waiting on the member that left never returned")
		}
		if err == nil || errors.Is(err, errClosed) {
			t.Fatalf("the write returned %v, want an error that is not \"the client is closed\"", err)
		}
		for _, want := range []string{"node-c", "left the cluster", "may or may not have applied", fmt.Sprintf("WithRequestID(%x)", requestID)} {
			if !strings.Contains(err.Error(), want) {
				t.Errorf("the write's error does not say %q: %v", want, err)
			}
		}
		if errors.Is(err, errNotSent) {
			t.Errorf("a write that had arrived at the member matches errNotSent: %v", err)
		}
		if got := scene.loneTotal(); got != 1 {
			t.Fatalf("the members received the write %d times between them, want 1: its outcome is unknown, so it is not sent again", got)
		}
	})
	t.Run("a read", func(t *testing.T) {
		scene := newRouteScene(t)
		arrived := scene.holdKeyed("node-c")
		id := scene.keysOwnedBy("app", "node-c", 1)[0]
		returned := make(chan error, 1)
		go func() {
			_, err := scene.bucket("app").Get(testContext(t), id)
			returned <- err
		}()
		select {
		case <-arrived:
		case <-time.After(5 * time.Second):
			t.Fatal("the read never arrived at its owner")
		}
		scene.client.replaceView(scene.topologyWithout(scene.client.view.Load().topology, "node-c"))
		select {
		case err := <-returned:
			wantFakeRefusal(t, err) // node-a's answer to the second send
		case <-time.After(5 * time.Second):
			t.Fatal("the read waiting on the member that left never returned")
		}
		if c, a := scene.loneAt("node-c"), scene.loneAt("node-a"); c != 1 || a != 1 {
			t.Fatalf("node-c received the read %d times and node-a %d times, want once each", c, a)
		}
	})
}

// TestACallRoutedToAMemberJustBeforeItLeftGoesToTheNextNode: a call can pick a member's pool from
// the view an instant before a newer view closes that pool. Nothing of it was written, so it is
// "not sent" and goes to the next node, a write as well as a read and a get-many frame; it is
// never the caller's problem. The race is staged by putting the old view back after the new one
// closed the pool.
func TestACallRoutedToAMemberJustBeforeItLeftGoesToTheNextNode(t *testing.T) {
	stage := func(t *testing.T) (*routeScene, *memberPool) {
		scene := newRouteScene(t)
		scene.client.redialEvery, scene.client.pollEvery = time.Hour, time.Hour // the staged view must stay
		old := scene.client.routingView(testContext(t))
		left := old.pools["node-c"]
		scene.client.replaceView(scene.topologyWithout(old.topology, "node-c"))
		scene.client.view.Store(old) // a call that read the view before it was replaced
		return scene, left
	}
	t.Run("the pool itself", func(t *testing.T) {
		scene, left := stage(t)
		_, err := scene.client.callAt(testContext(t), left, hoarddbwire.OpRingAdmin, scene.client.NextRequestID(), []byte("ping"))
		if !errors.Is(err, errNotSent) || errors.Is(err, errClosed) {
			t.Fatalf("a call on the pool of a member that left: %v, want errNotSent and not \"the client is closed\"", err)
		}
		if !strings.Contains(err.Error(), "node-c") || !strings.Contains(err.Error(), "left the cluster") {
			t.Fatalf("the error does not name the member and say it left the cluster: %v", err)
		}
	})
	t.Run("a lone write", func(t *testing.T) {
		scene, _ := stage(t)
		_, err := scene.bucket("app").Insert(testContext(t), scene.keysOwnedBy("app", "node-c", 1)[0], Doc{"Name": "Ada"})
		wantFakeRefusal(t, err) // a node answered it
		if c, a := scene.loneAt("node-c"), scene.loneAt("node-a"); c != 0 || a != 1 {
			t.Fatalf("node-c received the write %d times and node-a %d times, want 0 and 1", c, a)
		}
	})
	t.Run("a get-many", func(t *testing.T) {
		scene, _ := stage(t)
		ofA, ofC := scene.keysOwnedBy("app", "node-a", 10), scene.keysOwnedBy("app", "node-c", 10)
		ids := interleave(ofA, ofC)
		answers, err := scene.bucket("app").GetMany(testContext(t), ids, nil)
		if err != nil {
			t.Fatalf("a get-many planned on a member that had just left failed: %v", err)
		}
		wantAnswersInOrder(t, ids, answers)
		if got := scene.idsAt("node-a"); !sameIDs(got, ids) {
			t.Fatalf("node-a received %d keys, want all 20: its own and those planned for the member that left", len(got))
		}
	})
}

// clientGoroutines is the stacks of the goroutines that are running a method of the driver's own
// types: a connection's reader, the background goroutine, a dial. The fakes' goroutines and the
// test's own are not among them.
func clientGoroutines() []string {
	buffer := make([]byte, 4<<20)
	dump := string(buffer[:runtime.Stack(buffer, true)])
	var found []string
	for _, stack := range strings.Split(dump, "\n\n") {
		for _, marker := range []string{"ring.(*link).", "ring.(*Client).", "ring.(*memberPool)."} {
			if strings.Contains(stack, marker) {
				found = append(found, stack)
				break
			}
		}
	}
	return found
}

// closeWithin closes the Client on its own goroutine and fails the test when Close has not
// returned within limit, so a Close that waits for a goroutine nothing will end fails here.
func closeWithin(t *testing.T, client *Client, limit time.Duration) {
	t.Helper()
	closed := make(chan error, 1)
	go func() { closed <- client.Close() }()
	select {
	case err := <-closed:
		if err != nil {
			t.Fatalf("Close: %v", err)
		}
	case <-time.After(limit):
		t.Fatalf("Close had not returned after %v; the driver's goroutines still running:\n%s", limit, strings.Join(clientGoroutines(), "\n\n"))
	}
}

// TestCloseLeavesNoGoroutineAfterAReplacedViewAndALeavingMember: Close ends every goroutine the
// Client started, also the ones a Client collects over a long life: the reader of a connection
// to a member that later left the cluster, readers of connections opened after the view was
// replaced, and the background goroutine while it polls. (Close during a redial in flight is
// TestCloseStopsTheBackgroundGoroutine.)
func TestCloseLeavesNoGoroutineAfterAReplacedViewAndALeavingMember(t *testing.T) {
	if leftover := clientGoroutines(); len(leftover) != 0 {
		t.Fatalf("an earlier test left %d of the driver's goroutines running, so this test cannot count its own:\n%s", len(leftover), strings.Join(leftover, "\n\n"))
	}
	scene := newRouteSceneWith(t, func(_ *routeScene, opts *Options) { opts.PoolSize = 4 })
	scene.client.redialEvery, scene.client.pollEvery = 20*time.Millisecond, 20*time.Millisecond
	ids := interleave(scene.keysOwnedBy("app", "node-a", 20), scene.keysOwnedBy("app", "node-c", 20))
	get := func() {
		t.Helper()
		answers, err := scene.bucket("app").GetMany(testContext(t), ids, nil)
		if err != nil {
			t.Fatal(err)
		}
		wantAnswersInOrder(t, ids, answers)
	}
	get() // connections to node-a and node-c, the view, the background goroutine
	first := scene.client.view.Load()
	if !first.pools["node-c"].links[0].up() {
		t.Fatal("the get-many opened no connection to node-c")
	}
	scene.client.replaceView(scene.topologyWithout(first.topology, "node-c")) // node-c leaves: its pool is retired
	get()
	scene.client.replaceView(scene.topologyWithout(first.topology)) // and comes back, with a new pool
	get()
	if now := scene.client.view.Load(); now.pools["node-c"] == first.pools["node-c"] || !now.pools["node-c"].links[0].up() {
		t.Fatal("the member that came back has no new pool with a connection up")
	}
	waitUntil(t, 2*time.Second, "the background goroutine never polled the view", func() bool { return len(scene.topologyAsked("node-a")) >= 3 })
	if len(clientGoroutines()) == 0 {
		t.Fatal("no goroutine of the driver is running before Close: the test would prove nothing")
	}
	closeWithin(t, scene.client, 2*time.Second)
	var leftover []string
	deadline := time.Now().Add(2 * time.Second)
	for {
		if leftover = clientGoroutines(); len(leftover) == 0 || time.Now().After(deadline) {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if len(leftover) != 0 {
		t.Fatalf("%d of the driver's goroutines are still running 2 s after Close:\n%s", len(leftover), strings.Join(leftover, "\n\n"))
	}
}
