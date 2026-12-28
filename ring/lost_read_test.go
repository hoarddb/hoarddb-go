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
	"sync/atomic"
	"testing"

	"github.com/hoarddb/hoarddb-go/hoarddbwire"
)

// losingServer closes the connection under the first losses requests, without an answer, and
// answers the later ones with a payload no codec reads. seen counts the requests.
func losingServer(t *testing.T, losses int64) (server *fakeServer, seen *atomic.Int64) {
	t.Helper()
	seen = &atomic.Int64{}
	return startFakeServer(t, func(conn *fakeConn, frame hoarddbwire.Frame) {
		if seen.Add(1) <= losses {
			_ = conn.raw.Close()
			return
		}
		conn.reply(frame, []byte("answered"))
	}), seen
}

func readShowDatabases(ctx context.Context, client *Client) error {
	_, err := client.ShowDatabases(ctx, PageRequest{})
	return err
}

// TestAReadWhoseConnectionEndedIsSentOnceMore: a read that is not keyed (a show, a list, a count)
// is sent again once, on a connection dialled after the first one ended.
func TestAReadWhoseConnectionEndedIsSentOnceMore(t *testing.T) {
	server, seen := losingServer(t, 1)
	client := dialWith(t, server.options())
	payload, err := client.callRead(testContext(t), hoarddbwire.OpRingList, client.NextRequestID(), []byte("list"))
	if err != nil || string(payload) != "answered" {
		t.Fatalf("the read returned %q, %v; want the answer to its second send", payload, err)
	}
	if seen.Load() != 2 {
		t.Fatalf("the server saw %d frames, want 2", seen.Load())
	}
}

// TestAReadLostTwiceIsNotSentAThirdTime bounds the second send for a real verb, and with it shows
// that ShowDatabases takes this path.
func TestAReadLostTwiceIsNotSentAThirdTime(t *testing.T) {
	server, seen := losingServer(t, 100)
	client := dialWith(t, server.options())
	if err := readShowDatabases(testContext(t), client); !endedAfterSend(err) {
		t.Fatalf("the call returned %v, want the failure of its connection", err)
	}
	if seen.Load() != 2 {
		t.Fatalf("the server saw %d frames, want 2", seen.Load())
	}
}

// TestALostReadIsNotSentAgainWithNoResend: NoResend is one frame per request.
func TestALostReadIsNotSentAgainWithNoResend(t *testing.T) {
	server, seen := losingServer(t, 100)
	options := server.options()
	options.NoResend = true
	client := dialWith(t, options)
	if err := readShowDatabases(testContext(t), client); err == nil {
		t.Fatal("the call succeeded against a connection that was closed")
	}
	if seen.Load() != 1 {
		t.Fatalf("the server saw %d frames, want 1", seen.Load())
	}
}

// TestALostReadPassesOverTheOtherDeadConnections: when every connection of the pool ended
// together, the second send goes to the link that was just redialled, not to another ended one.
func TestALostReadPassesOverTheOtherDeadConnections(t *testing.T) {
	var logins atomic.Int64
	var lost atomic.Int64
	server := startFakeServer(t, func(conn *fakeConn, frame hoarddbwire.Frame) {
		// The connections of the first two logins are the ended ones.
		if conn.login <= 2 {
			lost.Add(1)
			_ = conn.raw.Close()
			return
		}
		conn.reply(frame, []byte("answered"))
	})
	server.refuseAuth = func(conn *fakeConn, _ hoarddbwire.Frame) bool {
		conn.login = logins.Add(1)
		return false
	}
	options := server.options()
	options.PoolSize = 2
	client := dialWith(t, options)
	if err := client.home.links[1].redial(testContext(t)); err != nil {
		t.Fatal(err)
	}
	payload, err := client.callRead(testContext(t), hoarddbwire.OpRingList, client.NextRequestID(), []byte("list"))
	if err != nil || string(payload) != "answered" {
		t.Fatalf("the read returned %q, %v; want the answer from a new connection", payload, err)
	}
	if lost.Load() != 1 {
		t.Fatalf("%d sends went to ended connections, want 1", lost.Load())
	}
}
