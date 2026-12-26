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
	"sync/atomic"
	"testing"
	"time"

	ringwire "github.com/hoarddb/hoarddb-wire"

	"github.com/hoarddb/hoarddb-go/hoarddbwire"
)

// TestCreateDatabaseWithEncryptionSendsTheMember: the create names encryption and the storage
// word, and Encrypted is what the server answers, not what was asked.
func TestCreateDatabaseWithEncryptionSendsTheMember(t *testing.T) {
	server := startFakeServer(t, func(conn *fakeConn, frame hoarddbwire.Frame) {
		request, err := ringwire.DecodeRingAdmin(frame.Payload)
		if err != nil || request.Cmd != ringwire.AdminCreateDatabase || request.Name != "vault" || !request.Encryption || request.Storage != "memory" || request.RF == nil || *request.RF != 2 {
			t.Errorf("the request was %+v, %v; want create_database vault with rf 2, storage memory and encryption", request, err)
			return
		}
		adminReplyFrame(t, conn, frame, ringwire.RingAdminReply{Cmd: request.Cmd, DatabaseID: 3, RF: 2, Storage: "memory", Encryption: true})
	})
	client, err := Dial(testContext(t), server.options())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = client.Close() }()
	got, err := client.CreateDatabaseWithEncryption(testContext(t), "vault", 2, "memory")
	if err != nil {
		t.Fatal(err)
	}
	if want := (DatabaseInfo{ID: 3, RF: 2, Storage: "memory", Encrypted: true}); got != want {
		t.Fatalf("CreateDatabaseWithEncryption gave %+v, want %+v", got, want)
	}
}

// TestTheOtherCreatesNeverAskForEncryption: CreateDatabase, CreateDatabaseWithStorage and
// CreateDatabaseBuffered send the document they sent before, so a server that does not know the
// member is never shown it, and their answer says not encrypted.
func TestTheOtherCreatesNeverAskForEncryption(t *testing.T) {
	var asked atomic.Int32
	server := startFakeServer(t, func(conn *fakeConn, frame hoarddbwire.Frame) {
		request, err := ringwire.DecodeRingAdmin(frame.Payload)
		if err != nil {
			t.Errorf("the request did not decode: %v", err)
			return
		}
		if request.Encryption {
			asked.Add(1)
		}
		adminReplyFrame(t, conn, frame, ringwire.RingAdminReply{Cmd: request.Cmd, DatabaseID: 4, RF: 1, Storage: "disk", Durability: request.Durability})
	})
	client, err := Dial(testContext(t), server.options())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = client.Close() }()
	creates := map[string]func() (DatabaseInfo, error){
		"CreateDatabase": func() (DatabaseInfo, error) { return client.CreateDatabase(testContext(t), "app", 0) },
		"CreateDatabaseWithStorage": func() (DatabaseInfo, error) {
			return client.CreateDatabaseWithStorage(testContext(t), "app", 0, "disk")
		},
		"CreateDatabaseBuffered": func() (DatabaseInfo, error) { return client.CreateDatabaseBuffered(testContext(t), "app", 0, "") },
	}
	for name, create := range creates {
		created, err := create()
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		if created.Encrypted {
			t.Errorf("%s answered Encrypted for a database the server did not call encrypted", name)
		}
	}
	if asked.Load() != 0 {
		t.Fatalf("%d creates named encryption, want none", asked.Load())
	}
}

// TestAnEncryptedCreateSentAgainStillAsksForEncryption: a create refused at admission is sent
// again, and the second send is the same request. A resend that dropped the member would create
// the database unencrypted, which cannot be undone.
func TestAnEncryptedCreateSentAgainStillAsksForEncryption(t *testing.T) {
	var sent, encrypted atomic.Int32
	server := startFakeServer(t, func(conn *fakeConn, frame hoarddbwire.Frame) {
		request, err := ringwire.DecodeRingAdmin(frame.Payload)
		if err != nil {
			t.Errorf("the request did not decode: %v", err)
			return
		}
		if request.Encryption {
			encrypted.Add(1)
		}
		if sent.Add(1) == 1 {
			conn.refuse(frame, ringwire.CodeNoQuorum, "no quorum for now")
			return
		}
		adminReplyFrame(t, conn, frame, ringwire.RingAdminReply{Cmd: request.Cmd, DatabaseID: 3, RF: 1, Storage: "disk", Encryption: true})
	})
	client, err := Dial(testContext(t), server.options())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = client.Close() }()
	client.retryWait = func(int) time.Duration { return 0 }
	created, err := client.CreateDatabaseWithEncryption(testContext(t), "vault", 0, "")
	if err != nil || !created.Encrypted {
		t.Fatalf("the create returned %+v, %v; want an encrypted database after one resend", created, err)
	}
	if sent.Load() != 2 || encrypted.Load() != 2 {
		t.Fatalf("%d sends, %d of them naming encryption; want 2 and 2", sent.Load(), encrypted.Load())
	}
}

// TestDescribeAndShowCarryTheEncryptedMark: DescribeDatabase and each ShowDatabases row say
// whether the database is encrypted, and a database the server does not mark is not.
func TestDescribeAndShowCarryTheEncryptedMark(t *testing.T) {
	server := startFakeServer(t, func(conn *fakeConn, frame hoarddbwire.Frame) {
		request, err := ringwire.DecodeRingAdmin(frame.Payload)
		if err != nil {
			t.Errorf("the request did not decode: %v", err)
			return
		}
		switch request.Cmd {
		case ringwire.AdminDescribeDatabase:
			adminReplyFrame(t, conn, frame, ringwire.RingAdminReply{Cmd: request.Cmd, Name: request.Database, DatabaseID: 3, RF: 1, Storage: "disk",
				Encryption: request.Database == "vault", Buckets: []ringwire.RingAdminListed{}})
		case ringwire.AdminShowDatabases:
			adminReplyFrame(t, conn, frame, ringwire.RingAdminReply{Cmd: request.Cmd, Databases: []ringwire.RingAdminDatabase{
				{Name: "app", DatabaseID: 1, RF: 2}, {Name: "vault", DatabaseID: 3, RF: 1, Encryption: true}}})
		default:
			t.Errorf("the fake was asked %s", request.Cmd)
		}
	})
	client, err := Dial(testContext(t), server.options())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = client.Close() }()
	for name, want := range map[string]bool{"vault": true, "app": false} {
		described, err := client.DescribeDatabase(testContext(t), name, PageRequest{})
		if err != nil {
			t.Fatal(err)
		}
		if described.Encrypted != want {
			t.Errorf("DescribeDatabase(%s).Encrypted = %v, want %v", name, described.Encrypted, want)
		}
	}
	page, err := client.ShowDatabases(testContext(t), PageRequest{})
	if err != nil {
		t.Fatal(err)
	}
	want := []DatabaseSummary{{Name: "app", ID: 1, RF: 2}, {Name: "vault", ID: 3, RF: 1, Encrypted: true}}
	if len(page.Databases) != 2 || page.Databases[0] != want[0] || page.Databases[1] != want[1] {
		t.Fatalf("ShowDatabases gave %+v, want %+v", page.Databases, want)
	}
}

// encryptionCodes are the two refusals of an encrypted database that no later send gets past.
var encryptionCodes = []ringwire.Code{ringwire.CodeEncryptionKeyLost, ringwire.CodeValueUnreadable}

// TestTheEncryptionCodesAreNeverSentAgain: a read, a write that repeats to the same effect and a
// write that applies again are each sent once when the owner answers ENCRYPTION_KEY_LOST or
// VALUE_UNREADABLE. The refusal comes back as the server wrote it: it is not a miss, and it is
// not an unknown outcome, because nothing was read or written.
func TestTheEncryptionCodesAreNeverSentAgain(t *testing.T) {
	calls := map[string]func(ctx context.Context, scene *routeScene, id string) error{
		"get": func(ctx context.Context, scene *routeScene, id string) error {
			_, err := scene.bucket("app").Get(ctx, id)
			return err
		},
		"insert": func(ctx context.Context, scene *routeScene, id string) error {
			_, err := scene.bucket("app").Insert(ctx, id, Doc{"Name": "Ada"})
			return err
		},
		"push": func(ctx context.Context, scene *routeScene, id string) error {
			_, err := scene.bucket("app").Push(ctx, id, "Purchases", Doc{"title": "book"})
			return err
		},
	}
	for _, code := range encryptionCodes {
		for name, call := range calls {
			t.Run(code.String()+"/"+name, func(t *testing.T) {
				scene := newRouteScene(t)
				scene.client.retryWait = func(int) time.Duration { return 0 }
				scene.refuseKeyed("node-c", code, -1)
				err := call(testContext(t), scene, scene.keysOwnedBy("app", "node-c", 1)[0])
				wantRefusal(t, err, code)
				if errors.Is(err, ErrNotFound) {
					t.Errorf("%v reads as a miss: a caller would take the document for absent", err)
				}
				if IsUnknownOutcome(err) {
					t.Errorf("%v is declared an unknown outcome: the node read or wrote nothing", err)
				}
				if sends := len(scene.keyedIDs("node-c")); sends != 1 {
					t.Fatalf("the owner received %d frames, want 1: %s does not clear by itself", sends, code)
				}
			})
		}
	}
}

// TestAnAdminCommandIsNotSentAgainOnAnEncryptionCode: describe_database, a read the driver
// repeats until its deadline on a refusal that passes, is sent once on either code.
func TestAnAdminCommandIsNotSentAgainOnAnEncryptionCode(t *testing.T) {
	for _, code := range encryptionCodes {
		t.Run(code.String(), func(t *testing.T) {
			var sent atomic.Int32
			server := startFakeServer(t, func(conn *fakeConn, frame hoarddbwire.Frame) {
				sent.Add(1)
				conn.refuse(frame, code, "the scene refuses this request for now")
			})
			client, err := Dial(testContext(t), server.options())
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = client.Close() }()
			client.retryWait = func(int) time.Duration { return 0 }
			_, err = client.DescribeDatabase(testContext(t), "vault", PageRequest{})
			wantRefusal(t, err, code)
			if sent.Load() != 1 {
				t.Fatalf("describe_database was sent %d times, want 1", sent.Load())
			}
		})
	}
}

// TestAMissingKeyIsWaitedOut: a node that does not hold a database's key yet answers UNAVAILABLE
// and says nothing was written. That passes when the node has fetched the key, so a read and a
// write that would apply again are both sent again under the call's request id until answered.
func TestAMissingKeyIsWaitedOut(t *testing.T) {
	t.Run("a read", func(t *testing.T) {
		scene := newRouteScene(t)
		scene.client.retryWait = func(int) time.Duration { return 0 }
		scene.scriptKeyed("node-c", "not_applied", "not_applied")
		if _, err := scene.bucket("app").Get(testContext(t), scene.keysOwnedBy("app", "node-c", 1)[0]); err != nil {
			t.Fatalf("refused twice and then answered, the get returned %v, want the document", err)
		}
		if sends := len(scene.keyedIDs("node-c")); sends != 3 {
			t.Fatalf("the owner received %d frames, want 3: two refusals and the answer", sends)
		}
	})
	t.Run("a push", func(t *testing.T) {
		scene := newRouteScene(t)
		scene.client.retryWait = func(int) time.Duration { return 0 }
		scene.scriptKeyed("node-c", "not_applied", "not_applied")
		requestID := scene.client.NextRequestID()
		id := scene.keysOwnedBy("app", "node-c", 1)[0]
		if _, err := scene.bucket("app").Push(testContext(t), id, "Purchases", Doc{"title": "book"}, WithRequestID(requestID)); err != nil {
			t.Fatalf("refused twice and then answered, the push returned %v, want success", err)
		}
		ids := scene.keyedIDs("node-c")
		if len(ids) != 3 || ids[0] != requestID || ids[1] != requestID || ids[2] != requestID {
			t.Fatalf("the sends carried %x, want the call's request id %x three times", ids, requestID)
		}
	})
}
