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
	"strings"
	"sync/atomic"
	"testing"
	"time"

	ringwire "github.com/hoarddb/hoarddb-wire"

	"github.com/hoarddb/hoarddb-go/hoarddbwire"
)

// TestCreateDatabaseBufferedSendsDurabilityAndTypesTheReply: the create request names durability buffered
// and the reply's durability comes back in DatabaseInfo.
func TestCreateDatabaseBufferedSendsDurabilityAndTypesTheReply(t *testing.T) {
	server := startFakeServer(t, func(conn *fakeConn, frame hoarddbwire.Frame) {
		request, err := ringwire.DecodeRingAdmin(frame.Payload)
		if err != nil || request.Cmd != ringwire.AdminCreateDatabase || request.Name != "load" || request.Durability != "buffered" {
			t.Errorf("the request was %+v, %v", request, err)
			return
		}
		adminReplyFrame(t, conn, frame, ringwire.RingAdminReply{Cmd: request.Cmd, DatabaseID: 5, RF: 1, Storage: "disk", Durability: "buffered"})
	})
	client, err := Dial(testContext(t), server.options())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = client.Close() }()
	got, err := client.CreateDatabaseBuffered(testContext(t), "load", 0, "")
	if err != nil {
		t.Fatal(err)
	}
	if want := (DatabaseInfo{ID: 5, RF: 1, Storage: "disk", Durability: "buffered"}); got != want {
		t.Fatalf("CreateDatabaseBuffered gave %+v, want %+v", got, want)
	}
}

// TestSyncDatabaseSendsOnlyTheDatabase: sync_database carries the database and the reply gives the synced count.
func TestSyncDatabaseSendsOnlyTheDatabase(t *testing.T) {
	server := startFakeServer(t, func(conn *fakeConn, frame hoarddbwire.Frame) {
		request, err := ringwire.DecodeRingAdmin(frame.Payload)
		if err != nil || request.Cmd != ringwire.AdminSyncDatabase || request.Database != "load" {
			t.Errorf("the request was %+v, %v", request, err)
			return
		}
		adminReplyFrame(t, conn, frame, ringwire.RingAdminReply{Cmd: request.Cmd, DatabaseID: 5, SyncedNodes: 3})
	})
	client, err := Dial(testContext(t), server.options())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = client.Close() }()
	got, err := client.SyncDatabase(testContext(t), "load")
	if err != nil {
		t.Fatal(err)
	}
	if want := (DatabaseSync{ID: 5, SyncedNodes: 3}); got != want {
		t.Fatalf("SyncDatabase gave %+v, want %+v", got, want)
	}
}

// TestAlterDatabaseDurableSendsDurabilityAndIsSentOnce: the alter names durability durable and no rf, and an
// UNAVAILABLE refusal comes back as the server's *Error after one send.
func TestAlterDatabaseDurableSendsDurabilityAndIsSentOnce(t *testing.T) {
	var sent atomic.Int32
	server := startFakeServer(t, func(conn *fakeConn, frame hoarddbwire.Frame) {
		sent.Add(1)
		request, err := ringwire.DecodeRingAdmin(frame.Payload)
		if err != nil || request.Cmd != ringwire.AdminAlterDatabase || request.Durability != "durable" || request.RF != nil {
			t.Errorf("the request was %+v, %v", request, err)
			return
		}
		if sent.Load() == 1 {
			adminReplyFrame(t, conn, frame, ringwire.RingAdminReply{Cmd: request.Cmd, DatabaseID: 5, RF: 1, WasRF: 1, CopiesReady: 1, CopiesTotal: 1, Durability: "durable", SyncedNodes: 3})
			return
		}
		conn.refuse(frame, ringwire.CodeUnavailable, "the log of node-b could not be confirmed")
	})
	client, err := Dial(testContext(t), server.options())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = client.Close() }()
	got, err := client.AlterDatabaseDurable(testContext(t), "load")
	if err != nil {
		t.Fatal(err)
	}
	if want := (DatabaseSync{ID: 5, SyncedNodes: 3}); got != want {
		t.Fatalf("AlterDatabaseDurable gave %+v, want %+v", got, want)
	}
	_, err = client.AlterDatabaseDurable(testContext(t), "load")
	var refusal *Error
	if !errors.As(err, &refusal) || !strings.Contains(refusal.Message, "node-b") {
		t.Fatalf("the refusal came back as %v", err)
	}
	if sent.Load() != 2 {
		t.Fatalf("%d requests were sent, want 2 (one per call)", sent.Load())
	}
}

const (
	unconfirmedText = "sync_database load: node-b did not confirm that its log is on disk (no answer in time; the node you asked waits up to 30 s for each member), so writes acknowledged to load on node-b are not confirmed durable. Nothing was lost by asking."
	logFailedText   = "sync_database load: the log of node-b failed an fsync (disk full) and refuses every write until node-b restarts. Writes acknowledged to buffered databases on node-b after log sequence 4 may be lost. Restart node-b, then reload what was written to load since its last confirmed sync from its source."
)

// TestAlterDatabaseDurableLetsTheServersUnavailablePassUnwrapped: the alter to durable is idempotent, so the
// server's "did not confirm that its log is on disk" refusal reaches the caller as the server wrote it, not behind "may or may not have been applied".
// Against: classing the command as a write whose UNAVAILABLE is an unknown outcome.
func TestAlterDatabaseDurableLetsTheServersUnavailablePassUnwrapped(t *testing.T) {
	var sent atomic.Int32
	server := startFakeServer(t, func(conn *fakeConn, frame hoarddbwire.Frame) {
		sent.Add(1)
		conn.refuse(frame, ringwire.CodeUnavailable, unconfirmedText)
	})
	client, err := Dial(testContext(t), server.options())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = client.Close() }()
	_, err = client.AlterDatabaseDurable(testContext(t), "load")
	var refusal *Error
	if !errors.As(err, &refusal) || refusal.Code != ringwire.CodeUnavailable || !strings.Contains(refusal.Message, "Nothing was lost by asking") {
		t.Fatalf("the refusal came back as %v", err)
	}
	if IsUnknownOutcome(err) || strings.Contains(err.Error(), "may or may not") {
		t.Errorf("the alter to durable was declared an unknown outcome: %v", err)
	}
	if sent.Load() != 1 {
		t.Errorf("%d requests were sent, want 1", sent.Load())
	}
}

// TestSyncDatabaseDoesNotRepeatAFailedLog: a member whose log failed refuses every write until it restarts, so the call returns
// its text after one send instead of repeating until the deadline.
// Against: repeating every UNAVAILABLE of sync_database.
func TestSyncDatabaseDoesNotRepeatAFailedLog(t *testing.T) {
	var sent atomic.Int32
	server := startFakeServer(t, func(conn *fakeConn, frame hoarddbwire.Frame) {
		sent.Add(1)
		conn.refuse(frame, ringwire.CodeUnavailable, logFailedText)
	})
	client, err := Dial(testContext(t), server.options())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = client.Close() }()
	_, err = client.SyncDatabase(testContext(t), "load")
	var refusal *Error
	if !errors.As(err, &refusal) || !strings.Contains(refusal.Message, "Restart node-b") {
		t.Fatalf("the refusal came back as %v", err)
	}
	if sent.Load() != 1 {
		t.Errorf("%d requests were sent, want 1", sent.Load())
	}
}

// TestSyncDatabaseRepeatsAnUnconfirmedMemberUntilItAnswers: an unconfirmed member clears when it is back, so the call
// is sent again under the same request id and returns the answer that follows.
func TestSyncDatabaseRepeatsAnUnconfirmedMemberUntilItAnswers(t *testing.T) {
	var sent atomic.Int32
	server := startFakeServer(t, func(conn *fakeConn, frame hoarddbwire.Frame) {
		if sent.Add(1) == 1 {
			conn.refuse(frame, ringwire.CodeUnavailable, unconfirmedText)
			return
		}
		adminReplyFrame(t, conn, frame, ringwire.RingAdminReply{Cmd: ringwire.AdminSyncDatabase, DatabaseID: 5, SyncedNodes: 3})
	})
	client, err := Dial(testContext(t), server.options())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = client.Close() }()
	got, err := client.SyncDatabase(testContext(t), "load")
	if err != nil || got.SyncedNodes != 3 || sent.Load() != 2 {
		t.Fatalf("SyncDatabase gave %+v, %v after %d sends, want the second answer", got, err, sent.Load())
	}
}

// TestSyncDatabaseCallDeadlineLeavesRoomForTheServersBound: with no deadline of its own the call waits the
// server's per-member bound on top of RequestTimeout, so an answer that takes longer than RequestTimeout
// is the server's answer and not a deadline error.
// Against: bounding a sync by RequestTimeout alone.
func TestSyncDatabaseCallDeadlineLeavesRoomForTheServersBound(t *testing.T) {
	server := startFakeServer(t, func(conn *fakeConn, frame hoarddbwire.Frame) {
		time.Sleep(600 * time.Millisecond)
		adminReplyFrame(t, conn, frame, ringwire.RingAdminReply{Cmd: ringwire.AdminSyncDatabase, DatabaseID: 5, SyncedNodes: 3})
	})
	options := server.options()
	options.RequestTimeout = 300 * time.Millisecond
	client, err := Dial(context.Background(), options)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = client.Close() }()
	got, err := client.SyncDatabase(context.Background(), "load")
	if err != nil || got.SyncedNodes != 3 {
		t.Fatalf("SyncDatabase gave %+v, %v, want the server's answer after 600 ms", got, err)
	}
}
