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
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	ringwire "github.com/hoarddb/hoarddb-wire"

	"github.com/hoarddb/hoarddb-go/hoarddbwire"
)

// followersKinds are the kinds of the vector row "ring admin: create a global index".
var followersKinds = []GlobalIndexKind{
	{Bucket: "Follow", Components: []IndexComponent{{Field: "To"}, {Field: "At", Desc: true}}},
	{Bucket: "Like", Components: []IndexComponent{{Field: "Target"}, {Field: "At", Desc: true}}},
}

// TestCreateGlobalIndexSendsTheVectorsRequest: the kinds go out as the server's own encoder writes them,
// and the answer carries the state and every kind with its fields and directions.
func TestCreateGlobalIndexSendsTheVectorsRequest(t *testing.T) {
	var got GlobalIndexInfo
	checkAdminExchange(t, "ring admin: create a global index", func(ctx context.Context, client *Client) error {
		var err error
		got, err = client.CreateGlobalIndex(ctx, "social", "FollowersOf", followersKinds)
		return err
	})
	want := GlobalIndexInfo{Database: "social", Name: "FollowersOf", State: "ready", Kinds: followersKinds}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("CreateGlobalIndex answered %+v, want %+v", got, want)
	}
}

// TestAGlobalIndexStillBuildingIsSentOnceAndSaysToCallAgain: a server that used its build time answers
// UNAVAILABLE. The driver sends one frame, keeps the server's words, declares the outcome unknown as it
// does for every admin write, and does not tell the caller to read the state back first, because
// the same call again is what finishes the index.
//
// Against: create_global_index in adminRepeats, or missing from adminWrites, or the general advice.
func TestAGlobalIndexStillBuildingIsSentOnceAndSaysToCallAgain(t *testing.T) {
	const building = `Global index "FollowersOf" in "social" is still building: 4,096 of 16,384 slots of 2 buckets are indexed`
	var frames atomic.Int32
	server := startFakeServer(t, func(conn *fakeConn, frame hoarddbwire.Frame) {
		frames.Add(1)
		conn.refuse(frame, ringwire.CodeUnavailable, building)
	})
	_, err := dialFake(t, server).CreateGlobalIndex(testContext(t), "social", "FollowersOf", followersKinds)
	var refusal *Error
	if !errors.As(err, &refusal) || refusal.Code != ringwire.CodeUnavailable || !strings.Contains(err.Error(), building) {
		t.Fatalf("CreateGlobalIndex answered %v, want the server's UNAVAILABLE", err)
	}
	if !IsUnknownOutcome(err) {
		t.Error("IsUnknownOutcome is false for a create that may have changed the cluster")
	}
	if !strings.Contains(err.Error(), "Call CreateGlobalIndex again with the same arguments") || strings.Contains(err.Error(), "Read the cluster's state back") {
		t.Errorf("the error does not say that the same call goes on: %v", err)
	}
	if sent := frames.Load(); sent != 1 {
		t.Errorf("the driver sent %d frames, want 1", sent)
	}
}

// TestCreateGlobalIndexWaitsForTheServersBuildTime: with no deadline of its own the call waits the time a
// server builds for on top of RequestTimeout, so an answer slower than RequestTimeout still arrives.
//
// Against: bounding the call by RequestTimeout alone.
func TestCreateGlobalIndexWaitsForTheServersBuildTime(t *testing.T) {
	_, response := membershipVector(t, "ring admin: create a global index")
	server := startFakeServer(t, func(conn *fakeConn, frame hoarddbwire.Frame) {
		time.Sleep(900 * time.Millisecond)
		conn.reply(frame, response)
	})
	options := server.options()
	options.RequestTimeout = 300 * time.Millisecond
	client, err := Dial(testContext(t), options)
	if err != nil {
		t.Fatal(err)
	}
	closeAtCleanup(t, client)
	if _, err := client.CreateGlobalIndex(context.Background(), "social", "FollowersOf", followersKinds); err != nil {
		t.Fatalf("an answer after RequestTimeout and inside the build time was lost: %v", err)
	}
}

// TestALostCreateGlobalIndexSaysToCallAgain: a create with no answer is an unknown outcome, and the advice is
// the same as after a build that did not finish.
func TestALostCreateGlobalIndexSaysToCallAgain(t *testing.T) {
	server := startFakeServer(t, func(*fakeConn, hoarddbwire.Frame) {})
	client := dialFake(t, server)
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	_, err := client.CreateGlobalIndex(ctx, "social", "FollowersOf", followersKinds)
	if !IsUnknownOutcome(err) || !strings.Contains(err.Error(), "Call CreateGlobalIndex again with the same arguments") {
		t.Errorf("a create with no answer ended as %v, want an unknown outcome that says to call again", err)
	}
}

// TestAGlobalIndexWithNoKindIsRefusedBeforeItIsSent: the refusal names the statement to write.
func TestAGlobalIndexWithNoKindIsRefusedBeforeItIsSent(t *testing.T) {
	var frames atomic.Int32
	server := startFakeServer(t, func(conn *fakeConn, frame hoarddbwire.Frame) { frames.Add(1) })
	_, err := dialFake(t, server).CreateGlobalIndex(testContext(t), "social", "FollowersOf", nil)
	if err == nil || !strings.Contains(err.Error(), "an index spans 1 to 8 buckets") {
		t.Errorf("no kinds answered %v, want a refusal that says how many an index spans", err)
	}
	if sent := frames.Load(); sent != 0 {
		t.Errorf("%d frames were sent for a request the driver refuses", sent)
	}
}
