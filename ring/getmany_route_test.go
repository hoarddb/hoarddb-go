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
	mathrand "math/rand/v2"
	"slices"
	"testing"
)

// interleave is a[0], b[0], a[1], b[1], ...: the keys of two owners mixed as a caller would
// send them. The lists have the same length.
func interleave(a, b []string) []string {
	mixed := make([]string, 0, len(a)+len(b))
	for index := range a {
		mixed = append(mixed, a[index], b[index])
	}
	return mixed
}

// wantAnswersInOrder checks that every key was found and that answer i is the document of ids[i].
func wantAnswersInOrder(t *testing.T, ids []string, answers []GetAnswer) {
	t.Helper()
	if len(answers) != len(ids) {
		t.Fatalf("%d answers for %d keys", len(answers), len(ids))
	}
	for index, answer := range answers {
		if answer.Err != nil || !answer.Found {
			t.Fatalf("key %d (%q): found %v, err %v", index, ids[index], answer.Found, answer.Err)
		}
		if got := docID(t, answer); got != ids[index] {
			t.Fatalf("answer %d is the document %q, want %q: the answers are not in request order", index, got, ids[index])
		}
	}
}

// sameIDs reports whether got holds exactly the ids of want, in any order.
func sameIDs(got, want []string) bool {
	got, want = slices.Clone(got), slices.Clone(want)
	slices.Sort(got)
	slices.Sort(want)
	return slices.Equal(got, want)
}

// TestGetManyIsSplitByOwner: a get-many of getManySplitMin keys or more is sent as one frame per
// owner, so every key is a local read on the node that gets it, and the answers still come back
// in the order the caller asked.
func TestGetManyIsSplitByOwner(t *testing.T) {
	scene := newRouteScene(t)
	ofA, ofC := scene.keysOwnedBy("app", "node-a", 10), scene.keysOwnedBy("app", "node-c", 10)
	ids := interleave(ofA, ofC)
	answers, err := scene.bucket("app").GetMany(testContext(t), ids, nil)
	if err != nil {
		t.Fatal(err)
	}
	wantAnswersInOrder(t, ids, answers)
	for member, want := range map[string][]string{"node-a": ofA, "node-c": ofC} {
		frames := scene.framesAt(member)
		if len(frames) != 1 {
			t.Fatalf("%s received %d get-many frames, want 1", member, len(frames))
		}
		if got := scene.idsAt(member); !slices.Equal(got, want) {
			t.Fatalf("%s received the keys %v, want exactly the 10 it owns in request order, %v", member, got, want)
		}
	}
	if frames := scene.framesAt("node-b"); len(frames) != 0 {
		t.Fatalf("node-b, which owns none of the keys, received %d frames", len(frames))
	}
}

// TestASmallGetManyIsOneFrameAndFetchesNoTopology: under getManySplitMin keys nothing changes for
// the caller: one frame to the dialled node, no topology request, no connection to another member.
func TestASmallGetManyIsOneFrameAndFetchesNoTopology(t *testing.T) {
	scene := newRouteScene(t)
	// A key node-c owns: were the call split, it would go to node-c, not the dialled node.
	ids := scene.keysOwnedBy("app", "node-c", getManySplitMin-1)
	if len(ids) != getManySplitMin-1 {
		t.Fatalf("the test sends %d keys, want one under getManySplitMin (%d)", len(ids), getManySplitMin)
	}
	answers, err := scene.bucket("app").GetMany(testContext(t), ids, nil)
	if err != nil {
		t.Fatal(err)
	}
	wantAnswersInOrder(t, ids, answers)
	if frames := scene.framesAt("node-a"); len(frames) != 1 || len(frames[0].Reads) != len(ids) {
		t.Fatalf("the dialled node received %d frames, want one frame of %d keys", len(frames), len(ids))
	}
	if asked := scene.topologyAsked("node-a"); len(asked) != 0 {
		t.Fatalf("a small get-many made %d topology requests, want 0", len(asked))
	}
	if got := scene.loginsAt("node-c"); got != 0 {
		t.Fatalf("a small get-many opened %d connections to node-c, want 0", got)
	}
}

// TestGetManyOfMoreThan255KeysPerOwnerIsCutPerOwner: the 255-key limit of a frame is applied to
// each owner's keys, after the split.
func TestGetManyOfMoreThan255KeysPerOwnerIsCutPerOwner(t *testing.T) {
	scene := newRouteScene(t)
	ofC, ofA := scene.keysOwnedBy("app", "node-c", 300), scene.keysOwnedBy("app", "node-a", 10)
	ids := slices.Concat(ofC, ofA)
	answers, err := scene.bucket("app").GetMany(testContext(t), ids, nil)
	if err != nil {
		t.Fatal(err)
	}
	wantAnswersInOrder(t, ids, answers)
	var sizes []int
	for _, frame := range scene.framesAt("node-c") {
		sizes = append(sizes, len(frame.Reads))
	}
	slices.Sort(sizes)
	if !slices.Equal(sizes, []int{45, 255}) {
		t.Fatalf("node-c received frames of %v keys, want one of 255 and one of 45", sizes)
	}
	if frames := scene.framesAt("node-a"); len(frames) != 1 || len(frames[0].Reads) != 10 {
		t.Fatalf("node-a received %d frames, want one frame of its 10 keys", len(frames))
	}
}

// TestAKeyOfADatabaseOutsideTheViewGoesToTheDialledNode: the view lists the databases the session
// may see. A key of any other database has no copy set the driver can compute, so the dialled
// node gets it and answers or refuses it as it always did.
func TestAKeyOfADatabaseOutsideTheViewGoesToTheDialledNode(t *testing.T) {
	scene := newRouteScene(t)
	ids := idList("outside", 20)
	answers, err := scene.bucket("elsewhere").GetMany(testContext(t), ids, nil)
	if err != nil {
		t.Fatal(err)
	}
	wantAnswersInOrder(t, ids, answers)
	if got := scene.idsAt("node-a"); !sameIDs(got, ids) {
		t.Fatalf("the dialled node received %d of the 20 keys of a database outside the view, want all", len(got))
	}
	if got := scene.loginsAt("node-c"); got != 0 {
		t.Fatalf("node-c saw %d logins for keys of a database the view does not list, want 0", got)
	}
}

// TestGetManyWithLocalSendsEachKeyToACopyHolder: a key sent with Local goes to a member that holds
// a copy of it, and the frame still says Local, so the copy may answer.
func TestGetManyWithLocalSendsEachKeyToACopyHolder(t *testing.T) {
	scene := newRouteScene(t)
	ids := interleave(scene.keysOwnedBy("app", "node-a", 10), scene.keysOwnedBy("app", "node-c", 10))
	bucket := scene.bucket("app")
	keys := make([]Key, len(ids))
	for index, id := range ids {
		keys[index] = Key{Bucket: bucket, ID: id, Local: true}
	}
	answers, err := scene.client.GetMany(testContext(t), keys)
	if err != nil {
		t.Fatal(err)
	}
	wantAnswersInOrder(t, ids, answers)
	arrived := 0
	for member := range scene.members {
		for _, frame := range scene.framesAt(member) {
			for _, read := range frame.Reads {
				arrived++
				id := decodeID(read.EncID)
				if !read.Options.Local {
					t.Fatalf("%q arrived at %s without Local", id, member)
				}
				holds := false
				for _, holder := range scene.topology.Copies("app", scene.slotOf("app", id)) {
					holds = holds || holder.ID == member
				}
				if !holds {
					t.Fatalf("%q arrived at %s, which holds no copy of it", id, member)
				}
			}
		}
	}
	if arrived != len(ids) {
		t.Fatalf("%d keys arrived at the members, want %d", arrived, len(ids))
	}
}

// TestGetManyRoutesAroundAMemberItCannotReach: an owner this client cannot dial is skipped. Its
// keys go to the next node of the copy set, or to the dialled node when the cluster marks that
// one down (the fixture's node-b), and the call succeeds.
func TestGetManyRoutesAroundAMemberItCannotReach(t *testing.T) {
	scene := newRouteScene(t)
	scene.stop("node-c")
	ofA, ofC := scene.keysOwnedBy("app", "node-a", 10), scene.keysOwnedBy("app", "node-c", 10)
	ids := interleave(ofA, ofC)
	answers, err := scene.bucket("app").GetMany(testContext(t), ids, nil)
	if err != nil {
		t.Fatalf("a get-many with one owner unreachable failed: %v", err)
	}
	wantAnswersInOrder(t, ids, answers)
	// Database app is at RF 2 on three members of which node-b is down, so the next usable copy
	// of a key node-c owns is node-a, and so is the dialled node.
	if got := scene.idsAt("node-a"); !sameIDs(got, ids) {
		t.Fatalf("node-a received %d keys, want all 20: its own and the 10 of the member that cannot be reached", len(got))
	}
	if got := scene.idsAt("node-b"); len(got) != 0 {
		t.Fatalf("node-b, which the cluster marks down, received %d keys", len(got))
	}
	if got := scene.statusOf("node-c"); got != memberDead {
		t.Fatalf("the status of the member that refused the dial is %d, want memberDead", got)
	}
}

// TestGetManyAtRF1GoesThroughTheDialledNodeWhenTheOwnerIsUnreachable: at RF 1 there is no next
// copy, and a key whose owner this client cannot dial still goes to the dialled node, which
// forwards it: an address this host cannot reach must not turn a working key into an error.
func TestGetManyAtRF1GoesThroughTheDialledNodeWhenTheOwnerIsUnreachable(t *testing.T) {
	scene := newRouteScene(t)
	scene.stop("node-c")
	ids := interleave(scene.keysOwnedBy("logs", "node-a", 10), scene.keysOwnedBy("logs", "node-c", 10))
	answers, err := scene.bucket("logs").GetMany(testContext(t), ids, nil)
	if err != nil {
		t.Fatalf("a get-many at RF 1 with one owner unreachable failed: %v", err)
	}
	wantAnswersInOrder(t, ids, answers)
	if got := scene.idsAt("node-a"); !sameIDs(got, ids) {
		t.Fatalf("the dialled node received %d keys, want all 20", len(got))
	}
}

// TestAnUnpinnedMemberIsNotRoutedTo: a member whose key the options do not pin is not dialled
// twice, not marked dead, and its keys go through a node the client does trust.
func TestAnUnpinnedMemberIsNotRoutedTo(t *testing.T) {
	scene := newRouteSceneWith(t, func(scene *routeScene, opts *Options) {
		opts.Fingerprints = []string{scene.members["node-a"].server.fingerprint}
	})
	ids := interleave(scene.keysOwnedBy("app", "node-a", 10), scene.keysOwnedBy("app", "node-c", 10))
	for call := 1; call <= 2; call++ {
		answers, err := scene.bucket("app").GetMany(testContext(t), ids, nil)
		if err != nil {
			t.Fatalf("call %d: a get-many with an unpinned member failed: %v", call, err)
		}
		wantAnswersInOrder(t, ids, answers)
	}
	if got := scene.idsAt("node-a"); len(got) != 2*len(ids) {
		t.Fatalf("node-a received %d keys over two calls, want all %d", len(got), 2*len(ids))
	}
	if got := scene.statusOf("node-c"); got != memberUntrusted {
		t.Fatalf("the status of the unpinned member is %d, want memberUntrusted", got)
	}
	if got := scene.loginsAt("node-c"); got != 0 {
		t.Fatalf("the unpinned member saw %d logins, want 0: the password is never sent to a key that is not pinned", got)
	}
}

// TestAGetManyFrameWhoseConnectionEndedIsSentOnceMore: a get-many is a read, so a frame whose
// connection ended after it was sent is sent once more, to where the plan points without that
// member, instead of failing every key of the call.
func TestAGetManyFrameWhoseConnectionEndedIsSentOnceMore(t *testing.T) {
	scene := newRouteScene(t)
	dropped := scene.members["node-c"].dropConnectionOnGetMany(1)
	ofA, ofC := scene.keysOwnedBy("app", "node-a", 10), scene.keysOwnedBy("app", "node-c", 10)
	ids := interleave(ofA, ofC)
	answers, err := scene.bucket("app").GetMany(testContext(t), ids, nil)
	if err != nil {
		t.Fatalf("a get-many one of whose frames lost its connection failed: %v", err)
	}
	wantAnswersInOrder(t, ids, answers)
	if got := dropped.Load(); got != 1 {
		t.Fatalf("node-c dropped %d frames, want 1", got)
	}
	if got := scene.idsAt("node-c"); len(got) != 0 {
		t.Fatalf("the frame was sent to node-c again (%d keys), want it sent to another member", len(got))
	}
	if got := scene.idsAt("node-a"); !sameIDs(got, ids) {
		t.Fatalf("node-a received %d keys, want its own 10 and, once, the 10 of the frame that lost its connection", len(got))
	}
}

// TestAGetManyFrameIsNeverSentThreeTimes: the one resend is the last. When it fails too, the call
// fails with that error.
func TestAGetManyFrameIsNeverSentThreeTimes(t *testing.T) {
	scene := newRouteScene(t)
	droppedByC := scene.members["node-c"].dropEveryGetManyAndTally(t)
	droppedByA := scene.members["node-a"].dropEveryGetManyAndTally(t)
	ids := scene.keysOwnedBy("app", "node-c", 20)
	if _, err := scene.bucket("app").GetMany(testContext(t), ids, nil); err == nil {
		t.Fatal("a get-many every send of which lost its connection reported success")
	}
	// Counted by key: the resend may reach node-a as one frame or as two (keys whose copy set
	// holds node-a and keys that only the dialled node can take), and the second of two may find
	// the connection already dropped. What is fixed is that no key is read twice at one node, and
	// that node-c, which heard the first send, heard every key.
	for _, id := range ids {
		if c, a := droppedByC.sends(id), droppedByA.sends(id); c != 1 || a > 1 {
			t.Fatalf("key %q was read %d times at node-c and %d times at node-a, want once at node-c and at most once at node-a: a third send", id, c, a)
		}
	}
	if total := droppedByC.total() + droppedByA.total(); total > 2*len(ids) {
		t.Fatalf("the members saw %d reads for %d keys, want at most two sends of each", total, len(ids))
	}
	if droppedByA.total() == 0 {
		t.Fatal("node-a saw no read: the frame was not sent to another member after node-c lost its connection")
	}
}

// TestARandomGetManyReadsEveryKeyOnceAndAnswersInOrder: over random calls on the scene (1 to 600
// keys of two databases, the same id asked for several times, Local on some) every key comes back
// in its place with its own document, the members receive exactly as many reads as the call has
// keys, and no frame carries more than 255.
func TestARandomGetManyReadsEveryKeyOnceAndAnswersInOrder(t *testing.T) {
	scene := newRouteScene(t)
	random := mathrand.New(mathrand.NewPCG(48, 5))
	type candidate struct{ database, id string }
	var candidates []candidate
	for _, database := range []string{"app", "logs"} {
		for _, owner := range []string{"node-a", "node-c"} {
			for _, id := range scene.keysOwnedBy(database, owner, 60) {
				candidates = append(candidates, candidate{database, id})
			}
		}
	}
	buckets := map[string]*Bucket{"app": scene.bucket("app"), "logs": scene.bucket("logs")}
	received := func() (reads, largest int) {
		for member := range scene.members {
			for _, frame := range scene.framesAt(member) {
				reads += len(frame.Reads)
				largest = max(largest, len(frame.Reads))
			}
		}
		return reads, largest
	}
	for round := range 40 {
		keys := make([]Key, 1+random.IntN(600))
		for index := range keys {
			pick := candidates[random.IntN(len(candidates))] // 240 candidates, so ids repeat within a call
			keys[index] = Key{Bucket: buckets[pick.database], ID: pick.id, Local: random.IntN(3) == 0}
		}
		before, _ := received()
		answers, err := scene.client.GetMany(testContext(t), keys)
		if err != nil {
			t.Fatalf("round %d (%d keys): %v", round, len(keys), err)
		}
		if len(answers) != len(keys) {
			t.Fatalf("round %d: %d answers for %d keys", round, len(answers), len(keys))
		}
		for index, answer := range answers {
			if answer.Err != nil || !answer.Found || docID(t, answer) != keys[index].ID {
				t.Fatalf("round %d: answer %d of %d is found=%v err=%v, want the document %q", round, index, len(keys), answer.Found, answer.Err, keys[index].ID)
			}
		}
		after, largest := received()
		if after-before != len(keys) {
			t.Fatalf("round %d: the members received %d reads for a call of %d keys, want each key read exactly once", round, after-before, len(keys))
		}
		if largest > getManyFrameKeys {
			t.Fatalf("round %d: a frame of %d reads, want at most %d", round, largest, getManyFrameKeys)
		}
	}
}
