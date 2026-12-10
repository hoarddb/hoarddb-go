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
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-bson/bson"
	ringwire "github.com/hoarddb/hoarddb-wire"

	"github.com/hoarddb/hoarddb-go/hoarddbwire"
)

// The scene's fakes refuse every lone keyed request INVALID_ARGUMENT after counting it. That is
// enough for these tests: they assert where a request arrived, and how often.

// wantFakeRefusal checks that err is the refusal the scene's fake answers a lone request with:
// the request arrived and was answered by a node.
func wantFakeRefusal(t *testing.T, err error) {
	t.Helper()
	var refusal *Error
	if !errors.As(err, &refusal) || refusal.Code != ringwire.CodeInvalidArgument {
		t.Fatalf("the call returned %v, want the fake's INVALID_ARGUMENT refusal", err)
	}
}

// TestALoneReadGoesToItsOwner: a lone read is sent to the node that owns the document, not to
// the dialled node to be forwarded.
func TestALoneReadGoesToItsOwner(t *testing.T) {
	scene := newRouteScene(t)
	id := scene.keysOwnedBy("app", "node-c", 1)[0]
	_, err := scene.bucket("app").Get(testContext(t), id)
	wantFakeRefusal(t, err)
	if c, a := scene.loneAt("node-c"), scene.loneAt("node-a"); c != 1 || a != 0 {
		t.Fatalf("the owner node-c received %d lone requests and the dialled node-a %d, want 1 and 0", c, a)
	}
}

// TestALoneWriteGoesToItsOwner: a lone write is sent to the node that owns the document.
func TestALoneWriteGoesToItsOwner(t *testing.T) {
	scene := newRouteScene(t)
	id := scene.keysOwnedBy("app", "node-c", 1)[0]
	_, err := scene.bucket("app").Insert(testContext(t), id, Doc{"Name": "Ada"})
	wantFakeRefusal(t, err)
	if c, a := scene.loneAt("node-c"), scene.loneAt("node-a"); c != 1 || a != 0 {
		t.Fatalf("the owner node-c received %d lone requests and the dialled node-a %d, want 1 and 0", c, a)
	}
}

// TestALoneCallWithNoViewGoesToTheDialledNode: a Client that cannot fetch the view sends its lone
// calls to the dialled node, as it did before it routed.
func TestALoneCallWithNoViewGoesToTheDialledNode(t *testing.T) {
	scene := newRouteScene(t)
	scene.members["node-a"].refuseTopology.Store(true)
	id := scene.keysOwnedBy("app", "node-c", 1)[0]
	_, err := scene.bucket("app").Get(testContext(t), id)
	wantFakeRefusal(t, err)
	if c, a := scene.loneAt("node-c"), scene.loneAt("node-a"); c != 0 || a != 1 {
		t.Fatalf("node-c received %d lone requests and the dialled node-a %d, want 0 and 1", c, a)
	}
}

// TestABatchedWriteGoesToItsOwnerAsABatchFrame: a write queued on a batch is not a lone call: it
// travels in a batch frame, and the frame goes to the node that owns the write.
func TestABatchedWriteGoesToItsOwnerAsABatchFrame(t *testing.T) {
	scene := newRouteScene(t)
	id := scene.keysOwnedBy("app", "node-c", 1)[0]
	batch := scene.client.NewBatch()
	if _, err := scene.bucket("app").In(batch).Insert(testContext(t), id, Doc{"Name": "Ada"}); err != nil {
		t.Fatal(err)
	}
	if _, err := batch.Send(testContext(t)); err == nil {
		t.Fatal("the scene refuses a batch frame, yet Send reported success")
	}
	if a, c := scene.members["node-a"].batches.Load(), scene.members["node-c"].batches.Load(); a != 0 || c != 1 {
		t.Fatalf("the dialled node-a received %d batch frames and the owner node-c %d, want 0 and 1", a, c)
	}
	if got := scene.loneTotal(); got != 0 {
		t.Fatalf("a batched write was sent as %d lone requests", got)
	}
}

// TestErrNotSentMarksTheNoByteFailures: the failures that left no byte of the request on any
// connection match errNotSent, so a request may be sent elsewhere after them, write or not; a
// failure after a byte may have left does not.
func TestErrNotSentMarksTheNoByteFailures(t *testing.T) {
	frame := hoarddbwire.Frame{Op: hoarddbwire.OpRingAdmin, ID: [16]byte{1}, Payload: []byte("x")}

	expired, cancel := context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
	defer cancel()
	waiting, _ := pipeLink(t)
	if err := waiting.write(expired, frame); !errors.Is(err, errNotSent) {
		t.Fatalf("a write whose deadline had passed before it started: %v, want errNotSent", err)
	}

	client := dialFake(t, pingServer(t))
	_, err := client.callAt(testContext(t), client.poolFor(closedAddress(t)), hoarddbwire.OpRingAdmin, client.NextRequestID(), []byte("ping"))
	if !errors.Is(err, errNotSent) {
		t.Fatalf("a call whose dial was refused: %v, want errNotSent", err)
	}

	tooLarge := hoarddbwire.Frame{Op: hoarddbwire.OpRingAdmin, ID: [16]byte{2}, Payload: make([]byte, hoarddbwire.MaxPayload+1)}
	if err := waiting.write(testContext(t), tooLarge); !errors.Is(err, errNotSent) || !errors.Is(err, hoarddbwire.ErrFrameTooLarge) {
		t.Fatalf("a frame over the size limit: %v, want errNotSent and ErrFrameTooLarge", err)
	}

	broken, serverEnd := pipeLink(t)
	_ = serverEnd.Close() // the write itself fails: bytes may have left
	if err := broken.write(testContext(t), frame); err == nil || errors.Is(err, errNotSent) {
		t.Fatalf("a write that failed on the socket: %v, want an error that does not match errNotSent", err)
	}
}

// closeOnKeyed makes the member close the connection, without an answer, under every lone keyed
// frame it receives: the request arrived, and the caller cannot know what became of it.
func closeOnKeyed(member *sceneMember) {
	member.setOnKeyed(func(conn *fakeConn, _ hoarddbwire.Frame) bool {
		_ = conn.raw.Close()
		return true
	})
}

// TestALoneWriteGoesToTheNextCopyWhenItsOwnerIsDead: a write whose owner this client cannot dial
// was never sent, so it goes, once, to the next node of the copy set: the node the cluster
// promotes when it marks the owner down. (In the fixture that node is node-a, as a copy or, where
// the second copy is the down node-b, as the dialled node.)
func TestALoneWriteGoesToTheNextCopyWhenItsOwnerIsDead(t *testing.T) {
	scene := newRouteScene(t)
	scene.stop("node-c")
	id := scene.keysOwnedBy("app", "node-c", 1)[0]
	_, err := scene.bucket("app").Insert(testContext(t), id, Doc{"Name": "Ada"})
	wantFakeRefusal(t, err)
	if a, total := scene.loneAt("node-a"), scene.loneTotal(); a != 1 || total != 1 {
		t.Fatalf("node-a received the write %d times and all members %d times, want once, at node-a", a, total)
	}
	if got := scene.statusOf("node-c"); got != memberDead {
		t.Fatalf("the status of the owner that refused the dial is %d, want memberDead", got)
	}
}

// TestALoneWriteAtRF1GoesThroughTheDialledNodeWhenItsOwnerIsDead: at RF 1 there is no next copy;
// the write goes to the dialled node, which forwards it or refuses it.
func TestALoneWriteAtRF1GoesThroughTheDialledNodeWhenItsOwnerIsDead(t *testing.T) {
	scene := newRouteScene(t)
	scene.stop("node-c")
	id := scene.keysOwnedBy("logs", "node-c", 1)[0]
	_, err := scene.bucket("logs").Insert(testContext(t), id, Doc{"Name": "Ada"})
	wantFakeRefusal(t, err)
	if a, total := scene.loneAt("node-a"), scene.loneTotal(); a != 1 || total != 1 {
		t.Fatalf("the dialled node received the write %d times and all members %d times, want once, at the dialled node", a, total)
	}
}

// TestALoneReadWhoseConnectionEndedIsSentOnceMore: a read may be repeated, so it is sent once
// more, to another node.
func TestALoneReadWhoseConnectionEndedIsSentOnceMore(t *testing.T) {
	scene := newRouteScene(t)
	closeOnKeyed(scene.members["node-c"])
	id := scene.keysOwnedBy("app", "node-c", 1)[0]
	_, err := scene.bucket("app").Get(testContext(t), id)
	wantFakeRefusal(t, err) // node-a's answer to the second send
	if c, a := scene.loneAt("node-c"), scene.loneAt("node-a"); c != 1 || a != 1 {
		t.Fatalf("node-c received the read %d times and node-a %d times, want once each", c, a)
	}
}

// TestALoneCallIsNeverSentThreeTimes: the second send is the last, whatever happens to it.
func TestALoneCallIsNeverSentThreeTimes(t *testing.T) {
	scene := newRouteScene(t)
	for _, member := range scene.members {
		closeOnKeyed(member)
	}
	id := scene.keysOwnedBy("app", "node-c", 1)[0]
	if _, err := scene.bucket("app").Get(testContext(t), id); err == nil {
		t.Fatal("a read every send of which lost its connection reported success")
	}
	if got := scene.loneTotal(); got != 2 {
		t.Fatalf("the members received the read %d times between them, want 2", got)
	}
}

// TestEverySendOfOneCallCarriesTheSameRequestID: a call has one request id, drawn once, and every
// send of it, to whichever node, carries it.
func TestEverySendOfOneCallCarriesTheSameRequestID(t *testing.T) {
	scene := newRouteScene(t)
	scene.stop("node-c")
	id := scene.keysOwnedBy("app", "node-c", 1)[0]
	requestID := scene.client.NextRequestID()
	_, err := scene.bucket("app").Insert(testContext(t), id, Doc{"Name": "Ada"}, WithRequestID(requestID))
	wantFakeRefusal(t, err)
	if got := scene.keyedIDs("node-a"); len(got) != 1 || got[0] != requestID {
		t.Fatalf("the write sent after its owner's dial failed carried the ids %x, want the caller's %x", got, requestID)
	}

	resent := newRouteScene(t)
	closeOnKeyed(resent.members["node-c"])
	_, err = resent.bucket("app").Get(testContext(t), resent.keysOwnedBy("app", "node-c", 1)[0])
	wantFakeRefusal(t, err)
	first, second := resent.keyedIDs("node-c"), resent.keyedIDs("node-a")
	if len(first) != 1 || len(second) != 1 || first[0] != second[0] {
		t.Fatalf("the two sends of one read carried the ids %x and %x, want the same id", first, second)
	}
}

// countDialsTo replaces the stopped member by a listener on its address that counts each
// connection and closes it at once: every dial to the member fails fast and is counted.
func (s *routeScene) countDialsTo(memberID string) *atomic.Int64 {
	s.t.Helper()
	listener, err := net.Listen("tcp", s.members[memberID].addr)
	if err != nil {
		s.t.Fatal(err)
	}
	dials := &atomic.Int64{}
	var accepting sync.WaitGroup
	accepting.Add(1)
	go func() {
		defer accepting.Done()
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			dials.Add(1)
			_ = conn.Close()
		}
	}()
	s.t.Cleanup(func() {
		_ = listener.Close()
		accepting.Wait()
	})
	return dials
}

// TestLoneCallsDoNotDialAMemberMarkedDead: once a member is marked dead in this client's view, a
// lone call for a document it owns goes straight to the next node. It makes no dial to the dead
// member and waits out no redial backoff: the price of a dead node is paid by the first call
// that meets it and by the background goroutine, not by every call after.
func TestLoneCallsDoNotDialAMemberMarkedDead(t *testing.T) {
	scene := newRouteScene(t)
	scene.client.redialEvery = time.Hour // the background redial would be counted too
	scene.stop("node-c")
	dials := scene.countDialsTo("node-c")
	ids := scene.keysOwnedBy("app", "node-c", 21)
	_, err := scene.bucket("app").Insert(testContext(t), ids[0], Doc{"Name": "Ada"})
	wantFakeRefusal(t, err)
	if got := scene.statusOf("node-c"); got != memberDead {
		t.Fatalf("after the first call met the dead owner its status is %d, want memberDead", got)
	}
	afterFirst := dials.Load()
	if afterFirst != 1 {
		t.Fatalf("the first call dialled the dead owner %d times, want once", afterFirst)
	}
	started := time.Now()
	for _, id := range ids[1:] {
		_, err := scene.bucket("app").Insert(testContext(t), id, Doc{"Name": "Ada"})
		wantFakeRefusal(t, err)
	}
	took := time.Since(started)
	if got := dials.Load() - afterFirst; got != 0 {
		t.Fatalf("20 lone calls for documents of a member marked dead dialled it %d times, want 0", got)
	}
	if took > time.Second {
		t.Fatalf("20 lone calls took %v, want them to go straight to the next node without waiting for a redial", took)
	}
	if a, total := scene.loneAt("node-a"), scene.loneTotal(); a != 21 || total != 21 {
		t.Fatalf("node-a received %d of the 21 writes and all members %d, want 21 and 21", a, total)
	}
}

// staleViewScene is the routing scene after database fresh (RF 1) was created: every member now
// answers the topology request with a view that lists it, at state_seq 10, while the Client still
// holds the view of state_seq 9, which does not. It returns the scene and a document id of fresh
// whose owner, by the new view, is node-c.
func staleViewScene(t *testing.T) (*routeScene, string) {
	t.Helper()
	scene := newRouteScene(t)
	if scene.client.routingView(testContext(t)) == nil {
		t.Fatal("the Client fetched no view")
	}
	var reply hoarddbwire.RingTopologyReply
	if err := bson.Unmarshal(topologyFixtureBytes(t, "topology-three-members.bin"), &reply); err != nil {
		t.Fatal(err)
	}
	reply.StateSeq = 10
	reply.Databases = append(reply.Databases, hoarddbwire.RingDatabase{Name: "fresh", ID: 99, RF: 1})
	fresh, err := bson.Marshal(reply)
	if err != nil {
		t.Fatal(err)
	}
	decoded, err := hoarddbwire.DecodeRingTopology(fresh)
	if err != nil {
		t.Fatalf("decoding the view that lists fresh: %v", err)
	}
	for _, member := range scene.members {
		member.setFixture(fresh)
	}
	scene.topology = topologyOf(decoded)
	return scene, scene.keysOwnedBy("fresh", "node-c", 1)[0]
}

// claimIn sends one lone claim of the document id of the scene's bucket in database under
// requestID, as Bucket.Claim does after it has the bucket's header.
func claimIn(t *testing.T, scene *routeScene, database, id string, requestID [16]byte) error {
	t.Helper()
	encoded, err := hoarddbwire.EncodeStringID(id)
	if err != nil {
		t.Fatal(err)
	}
	request := ringwire.RingKeyedRequest{Op: ringwire.Op{Class: ringwire.OpClaim, EncID: encoded, Count: 1, Fields: []ringwire.FieldOp{{FieldID: 1}}}}
	body, err := ringwire.EncodeRingKeyed(request)
	if err != nil {
		t.Fatal(err)
	}
	var trail outcomeTrail
	_, err = scene.client.callKeyed(testContext(t), scene.bucket(database), request, requestID, body, &trail)
	return err
}

// TestClaimResendsAfterNotOwnerFromAStaleView (BUG-1123): a claim routed by a view that does not
// list its database goes to the dialled node, which does not forward a claim and refuses it
// NOT_OWNER ("Nothing was written"). The driver fetches the view at once and sends the claim
// once more, under the same request id, to the owner the new view names.
func TestClaimResendsAfterNotOwnerFromAStaleView(t *testing.T) {
	scene, id := staleViewScene(t)
	scene.refuseKeyed("node-a", ringwire.CodeNotOwner, -1)
	scene.refuseKeyed("node-c", ringwire.CodeNotOwner, 0)
	requestID := scene.client.NextRequestID()
	if err := claimIn(t, scene, "fresh", id, requestID); err != nil {
		t.Fatalf("the claim returned %v, want the lease from the owner node-c", err)
	}
	a, c := scene.keyedIDs("node-a"), scene.keyedIDs("node-c")
	if len(a) != 1 || len(c) != 1 || scene.loneTotal() != 2 {
		t.Fatalf("the dialled node-a received %d sends and the owner node-c %d (all members %d), want one each", len(a), len(c), scene.loneTotal())
	}
	if a[0] != requestID || c[0] != requestID {
		t.Fatalf("the two sends carried the ids %x and %x, want the caller's %x on both", a[0], c[0], requestID)
	}
}

// TestASecondNotOwnerOfAClaimIsReturned (BUG-1123): the resend after a NOT_OWNER is the only
// one. When the owner the fresh view names refuses NOT_OWNER too, that refusal is returned.
func TestASecondNotOwnerOfAClaimIsReturned(t *testing.T) {
	scene, id := staleViewScene(t)
	scene.refuseKeyed("node-a", ringwire.CodeNotOwner, -1)
	scene.refuseKeyed("node-c", ringwire.CodeNotOwner, -1)
	err := claimIn(t, scene, "fresh", id, scene.client.NextRequestID())
	var refusal *Error
	if !errors.As(err, &refusal) || refusal.Code != ringwire.CodeNotOwner {
		t.Fatalf("the claim returned %v, want the second NOT_OWNER refusal", err)
	}
	if got := scene.loneTotal(); got != 2 {
		t.Fatalf("the members received the claim %d times between them, want 2", got)
	}
}
