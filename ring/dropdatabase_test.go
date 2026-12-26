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
	"sync/atomic"
	"testing"

	ringwire "github.com/hoarddb/hoarddb-wire"

	"github.com/hoarddb/hoarddb-go/hoarddbwire"
)

// TestDropDatabaseSendsTheNameAndItsConfirm: the request is the database and the caller's
// confirm, and the result carries the id and both kept counts the server answered.
func TestDropDatabaseSendsTheNameAndItsConfirm(t *testing.T) {
	var sent atomic.Pointer[ringwire.RingAdminRequest]
	server := startFakeServer(t, func(conn *fakeConn, frame hoarddbwire.Frame) {
		request, err := ringwire.DecodeRingAdmin(frame.Payload)
		if err != nil {
			t.Error(err)
			return
		}
		sent.Store(&request)
		adminReplyFrame(t, conn, frame, ringwire.RingAdminReply{Cmd: request.Cmd, DatabaseID: 9, State: "dropping", GrantsKept: 3, LoginsKept: 2})
	})
	client, err := Dial(testContext(t), server.options())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = client.Close() }()
	dropped, err := client.DropDatabase(testContext(t), "app", "app")
	if err != nil {
		t.Fatal(err)
	}
	if want := (DropDatabaseResult{DatabaseID: 9, GrantsKept: 3, LoginsKept: 2}); dropped != want {
		t.Errorf("DropDatabase answered %+v, want %+v", dropped, want)
	}
	request := sent.Load()
	if request == nil {
		t.Fatal("no drop_database was sent")
	}
	if want := (ringwire.RingAdminRequest{Cmd: ringwire.AdminDropDatabase, Database: "app", Confirm: "app"}); request.Cmd != want.Cmd || request.Database != want.Database || request.Confirm != want.Confirm {
		t.Errorf("the request was cmd %q database %q confirm %q, want %q %q %q", request.Cmd, request.Database, request.Confirm, want.Cmd, want.Database, want.Confirm)
	}
}

// TestDropDatabaseConfirmIsTheCallersName: a drop whose confirm is not the database's name is
// refused and sends nothing; the right confirm sends one drop.
func TestDropDatabaseConfirmIsTheCallersName(t *testing.T) {
	var drops atomic.Int64
	server := startFakeServer(t, func(conn *fakeConn, frame hoarddbwire.Frame) {
		request, err := ringwire.DecodeRingAdmin(frame.Payload)
		if err != nil {
			t.Error(err)
			return
		}
		if request.Cmd == ringwire.AdminDropDatabase {
			drops.Add(1)
		}
		adminReplyFrame(t, conn, frame, ringwire.RingAdminReply{Cmd: request.Cmd, DatabaseID: 9, State: "dropping"})
	})
	client, err := Dial(testContext(t), server.options())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = client.Close() }()
	for _, wrong := range []string{"", "App", "apps"} {
		if _, err := client.DropDatabase(testContext(t), "app", wrong); err == nil {
			t.Errorf("DropDatabase with confirm %q was not refused", wrong)
		}
	}
	if got := drops.Load(); got != 0 {
		t.Fatalf("%d drop(s) were sent with a wrong confirm", got)
	}
	if _, err := client.DropDatabase(testContext(t), "app", "app"); err != nil {
		t.Errorf("DropDatabase with the right confirm: %v", err)
	}
	if got := drops.Load(); got != 1 {
		t.Errorf("DropDatabase with the right confirm sent %d drop(s), want 1", got)
	}
}

// TestDropDatabaseForgetsTheHeadersOfItsBuckets: after a drop the next call on a bucket of that
// database describes it again instead of sending the header of a bucket that went away, and a
// bucket of the same name in another database keeps its header.
func TestDropDatabaseForgetsTheHeadersOfItsBuckets(t *testing.T) {
	var describes atomic.Int64
	server := startFakeServer(t, func(conn *fakeConn, frame hoarddbwire.Frame) {
		if frame.Op == hoarddbwire.OpRingKeyed {
			payload, err := ringwire.EncodeRingReply(ringwire.RingReply{WriteOutcome: "applied"})
			if err != nil {
				t.Error(err)
				return
			}
			conn.reply(frame, payload)
			return
		}
		request, err := ringwire.DecodeRingAdmin(frame.Payload)
		if err != nil {
			t.Error(err)
			return
		}
		if request.Cmd == ringwire.AdminDropDatabase {
			adminReplyFrame(t, conn, frame, ringwire.RingAdminReply{Cmd: request.Cmd, DatabaseID: 9, State: "dropping"})
			return
		}
		describes.Add(1)
		adminReplyFrame(t, conn, frame, ringwire.RingAdminReply{Cmd: request.Cmd, BucketID: 77, State: "active",
			DeclVersion: 1, Fields: userFields()})
	})
	client, err := Dial(testContext(t), server.options())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = client.Close() }()
	dropped, kept := client.Bucket("db", "User"), client.Bucket("db2", "User")
	for _, bucket := range []*Bucket{dropped, kept} {
		if _, err := bucket.Info(testContext(t)); err != nil { // caches the header
			t.Fatal(err)
		}
	}
	if _, err := client.DropDatabase(testContext(t), "db", "db"); err != nil {
		t.Fatal(err)
	}
	if _, err := kept.Insert(testContext(t), "ada", Doc{"Name": "Ada"}); err != nil {
		t.Fatal(err)
	}
	if got := describes.Load(); got != 2 {
		t.Fatalf("%d describe(s) went out, want 2: a drop of db must leave the header of db2's bucket cached", got)
	}
	if _, err := dropped.Insert(testContext(t), "ada", Doc{"Name": "Ada"}); err != nil {
		t.Fatal(err)
	}
	if got := describes.Load(); got != 3 {
		t.Fatalf("%d describe(s) went out, want 3: the drop must forget the headers of the database's buckets, so the next call describes again", got)
	}
}
