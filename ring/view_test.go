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
	"sync"
	"testing"
	"time"
)

// TestTheViewIsFetchedOnceAndDialsNothing: the Client fetches the view it routes with once, from
// the dialled node, and building it opens no connection: a member's first connection is paid for
// by the first request routed to it.
func TestTheViewIsFetchedOnceAndDialsNothing(t *testing.T) {
	scene := newRouteScene(t)
	first := scene.client.routingView(testContext(t))
	if first == nil {
		t.Fatal("routingView returned no view from a node that answers the topology request")
	}
	if again := scene.client.routingView(testContext(t)); again != first {
		t.Fatal("the second routingView built another view, want the one that is held")
	}
	if asked := scene.topologyAsked("node-a"); len(asked) != 1 {
		t.Fatalf("the dialled node saw %d topology requests, want 1", len(asked))
	}
	if first.topology.Epoch != 4 || first.topology.StateSeq != 9 {
		t.Fatalf("the held view is epoch %d state_seq %d, want 4 and 9", first.topology.Epoch, first.topology.StateSeq)
	}
	for _, id := range []string{"node-a", "node-b", "node-c"} {
		if first.pools[id] == nil {
			t.Fatalf("the view holds no pool for %s", id)
		}
	}
	for _, id := range []string{"node-b", "node-c"} {
		if got := scene.loginsAt(id); got != 0 {
			t.Fatalf("%s saw %d logins while the view was built, want 0", id, got)
		}
	}
}

// TestTheDialledAddressSharesItsMembersPool: the member the Client was dialled at is routed to
// over the pool Dial opened, also when the member publishes that address in another spelling, so
// one node never costs two pools for one host and port.
func TestTheDialledAddressSharesItsMembersPool(t *testing.T) {
	scene := newRouteScene(t)
	view := scene.client.routingView(testContext(t))
	if view == nil {
		t.Fatal("no view")
	}
	if view.pools["node-a"] != scene.client.home {
		t.Fatal("the dialled node's member has its own pool, want the pool Dial opened")
	}
	if view.pools["node-c"] == scene.client.home {
		t.Fatal("another member shares the dialled node's pool")
	}
	// Two spellings of one host and port are one pool: the name's case, and the default port.
	if scene.client.poolFor("Node-D.Example") != scene.client.poolFor("node-d.example:7433") {
		t.Fatal("two spellings of one host and port have two pools")
	}
}

// TestAFailedViewFetchIsNotRetriedAtOnce: a dialled node that refuses the topology request is not
// asked again by every call; the calls go un-routed until viewRetryEvery has passed.
func TestAFailedViewFetchIsNotRetriedAtOnce(t *testing.T) {
	scene := newRouteScene(t)
	scene.members["node-a"].refuseTopology.Store(true)
	for call := 1; call <= 2; call++ {
		if view := scene.client.routingView(testContext(t)); view != nil {
			t.Fatalf("call %d: routingView returned a view from a node that refused the topology request", call)
		}
	}
	if asked := scene.topologyAsked("node-a"); len(asked) != 1 {
		t.Fatalf("the dialled node saw %d topology requests, want 1: a failed fetch waits %v before the next", len(asked), viewRetryEvery)
	}
}

// TestACancelledViewFetchDoesNotTurnRoutingOff: the first fetch runs under the context of the
// call that happened to ask first. When that caller gives up, the node did not fail: holding the
// retry time for it sent every other caller's request through the dialled node for
// viewRetryEvery, on a cluster whose routing works.
func TestACancelledViewFetchDoesNotTurnRoutingOff(t *testing.T) {
	scene := newRouteScene(t)
	scene.members["node-a"].holdTopology.Store(true)
	ctx, cancel := context.WithCancel(testContext(t))
	fetched := make(chan *routeView, 1)
	go func() { fetched <- scene.client.routingView(ctx) }()
	deadline := time.Now().Add(5 * time.Second)
	for len(scene.topologyAsked("node-a")) == 0 {
		if time.Now().After(deadline) {
			t.Fatal("the topology request never reached the dialled node")
		}
		time.Sleep(time.Millisecond)
	}
	cancel()
	if view := <-fetched; view != nil {
		t.Fatal("a cancelled fetch returned a view")
	}
	scene.members["node-a"].holdTopology.Store(false)
	if view := scene.client.routingView(testContext(t)); view == nil {
		t.Fatalf("the next caller got no view: one caller's cancelled fetch turned routing off for %v", viewRetryEvery)
	}
}

// TestConcurrentReplaceViewNeverStoresTheOlder: the background poll and a claim's synchronous
// poll both call replaceView (BUG-1123). Whatever order two racing calls run in, the newer view
// is the one held at the end.
func TestConcurrentReplaceViewNeverStoresTheOlder(t *testing.T) {
	scene := newRouteScene(t)
	first := scene.client.routingView(testContext(t))
	for round := 0; round < 200; round++ {
		older, newer := *first.topology, *first.topology
		older.StateSeq, newer.StateSeq = int64(100+2*round), int64(101+2*round)
		var wg sync.WaitGroup
		wg.Add(2)
		go func() { defer wg.Done(); scene.client.replaceView(&newer) }()
		go func() { defer wg.Done(); scene.client.replaceView(&older) }()
		wg.Wait()
		if got := scene.client.view.Load().topology.StateSeq; got != newer.StateSeq {
			t.Fatalf("round %d: the held view has state_seq %d, want the newer %d", round, got, newer.StateSeq)
		}
	}
}
