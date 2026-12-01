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
	"strings"
	"sync/atomic"
	"testing"

	ringwire "github.com/hoarddb/hoarddb-wire"

	"github.com/hoarddb/hoarddb-go/hoarddbwire"
)

// TestAlterDatabaseSendsTheRequestAndTypesTheReply: A2. The request is alter_database with the database and the
// factor and nothing else; the reply comes back typed, with the factor before the change and the copy progress.
func TestAlterDatabaseSendsTheRequestAndTypesTheReply(t *testing.T) {
	var sent atomic.Int32
	server := startFakeServer(t, func(conn *fakeConn, frame hoarddbwire.Frame) {
		sent.Add(1)
		request, err := ringwire.DecodeRingAdmin(frame.Payload)
		if err != nil || request.Cmd != ringwire.AdminAlterDatabase || request.Database != "app" || request.RF == nil || *request.RF != 3 {
			t.Errorf("the request was %+v, %v", request, err)
			return
		}
		adminReplyFrame(t, conn, frame, ringwire.RingAdminReply{Cmd: request.Cmd, DatabaseID: 7, RF: 3, WasRF: 1, CopiesReady: 2, CopiesTotal: 16384})
	})
	client, err := Dial(testContext(t), server.options())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = client.Close() }()
	got, err := client.AlterDatabase(testContext(t), "app", 3)
	if err != nil {
		t.Fatal(err)
	}
	if want := (DatabaseAlter{ID: 7, RF: 3, WasRF: 1, CopiesReady: 2, CopiesTotal: 16384}); got != want {
		t.Fatalf("AlterDatabase gave %+v, want %+v", got, want)
	}
	if sent.Load() != 1 {
		t.Fatalf("%d requests were sent", sent.Load())
	}
}

// TestAlterDatabaseRefusalIsTheServersAndIsNotResent: the server owns the rules, so its refusal comes back as
// its *Error, once.
func TestAlterDatabaseRefusalIsTheServersAndIsNotResent(t *testing.T) {
	var sent atomic.Int32
	server := startFakeServer(t, func(conn *fakeConn, frame hoarddbwire.Frame) {
		sent.Add(1)
		conn.refuse(frame, ringwire.CodeInvalidArgument, "alter_database: the cluster has 1 voter and a replication factor of 3 needs 3")
	})
	client, err := Dial(testContext(t), server.options())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = client.Close() }()
	_, err = client.AlterDatabase(testContext(t), "app", 3)
	var refusal *Error
	if !errors.As(err, &refusal) || refusal.Code != ringwire.CodeInvalidArgument || !strings.Contains(refusal.Message, "needs 3") {
		t.Fatalf("the refusal came back as %v", err)
	}
	if sent.Load() != 1 {
		t.Fatalf("%d requests were sent, want 1", sent.Load())
	}
}

// TestDescribeDatabaseReturnsTheCopyProgress: a database still copying, with none ready, gives CopiesTotal and a
// zero CopiesReady; one the server reports no progress for gives zeros.
func TestDescribeDatabaseReturnsTheCopyProgress(t *testing.T) {
	progress := true
	server := startFakeServer(t, func(conn *fakeConn, frame hoarddbwire.Frame) {
		reply := ringwire.RingAdminReply{Cmd: ringwire.AdminDescribeDatabase, Name: "app", DatabaseID: 1, RF: 3, Storage: ringwire.AdminStorageDisk,
			Buckets: []ringwire.RingAdminListed{{Name: "User", BucketID: 0x1f4a2c9b7de30015, State: "active"}}}
		if progress {
			reply.CopiesTotal = 24576
		}
		adminReplyFrame(t, conn, frame, reply)
	})
	client, err := Dial(testContext(t), server.options())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = client.Close() }()
	got, err := client.DescribeDatabase(testContext(t), "app", PageRequest{})
	if err != nil || got.CopiesReady != 0 || got.CopiesTotal != 24576 {
		t.Fatalf("a copying database described as %+v, %v", got, err)
	}
	progress = false
	got, err = client.DescribeDatabase(testContext(t), "app", PageRequest{})
	if err != nil || got.CopiesReady != 0 || got.CopiesTotal != 0 {
		t.Fatalf("a database with no progress described as %+v, %v", got, err)
	}
}
