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
	"bytes"
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	ringwire "github.com/hoarddb/hoarddb-wire"

	"github.com/hoarddb/hoarddb-go/hoarddbwire"
)

// vectorSnapshot is the session id every dump row of the vectors carries.
var vectorSnapshot = [16]byte{0x9f, 0x2c, 0x51, 0xe0, 0x07, 0xbd, 0x4a, 0x88, 0xb1, 0x36, 0x0d, 0x74, 0xca, 0x15, 0xee, 0x63}

// dumpClient is a client of a fake node that records each frame but a describe, which it answers with
// the header the vectors' keyed rows name, and answers every other frame with answer.
func dumpClient(t *testing.T, answer func(conn *fakeConn, frame hoarddbwire.Frame)) (*Client, chan []byte) {
	t.Helper()
	header, err := ringwire.EncodeRingAdminReply(ringwire.RingAdminReply{Cmd: ringwire.AdminDescribeBucket, BucketID: 0x1f4a2c9b7de30015, State: "active",
		DeclVersion: 1, SchemaVersionSeen: 1, Fields: []ringwire.RingAdminReplyField{{ID: 1, Name: "Name", Type: "string"}, {ID: 4, Name: "Members", Type: "hashStore"}}})
	if err != nil {
		t.Fatal(err)
	}
	sent := make(chan []byte, 16)
	server := startFakeServer(t, func(conn *fakeConn, frame hoarddbwire.Frame) {
		if request, err := ringwire.DecodeRingAdmin(frame.Payload); err == nil && request.Cmd == ringwire.AdminDescribeBucket {
			conn.reply(frame, header)
			return
		}
		sent <- frame.Payload
		answer(conn, frame)
	})
	client, err := Dial(testContext(t), server.options())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = client.Close() })
	return client, sent
}

// TestTheDumpSessionCallsSendTheVectorBytes: open, keep and close send the bytes of the vector rows and
// return what the server answered.
func TestTheDumpSessionCallsSendTheVectorBytes(t *testing.T) {
	open := func(databases []string) func(context.Context, *Client) error {
		return func(ctx context.Context, client *Client) error {
			got, err := client.OpenDumpSnapshot(ctx, databases)
			if want := (DumpSnapshot{ID: vectorSnapshot, Epoch: 4, Nodes: 3, Expires: time.Hour, Idle: time.Minute}); err == nil && got != want {
				t.Errorf("OpenDumpSnapshot returned %+v, want %+v", got, want)
			}
			return err
		}
	}
	for _, c := range []struct {
		vector string
		call   func(context.Context, *Client) error
	}{
		{"ring admin: open a dump snapshot of every database", open(nil)},
		{"ring admin: open a dump snapshot of two databases", open([]string{"app", "billing"})},
		{"ring admin: keep a dump snapshot alive", func(ctx context.Context, client *Client) error {
			expires, err := client.KeepDumpSnapshot(ctx, vectorSnapshot)
			if err == nil && expires != 59*time.Minute {
				t.Errorf("KeepDumpSnapshot returned %s, want 59m", expires)
			}
			return err
		}},
		{"ring admin: close a dump snapshot", func(ctx context.Context, client *Client) error {
			nodes, err := client.CloseDumpSnapshot(ctx, vectorSnapshot)
			if err == nil && nodes != 3 {
				t.Errorf("CloseDumpSnapshot returned %d nodes, want 3", nodes)
			}
			return err
		}},
	} {
		wantRequest, response := membershipVector(t, c.vector)
		client, sent := dumpClient(t, func(conn *fakeConn, frame hoarddbwire.Frame) { conn.reply(frame, response) })
		if err := c.call(testContext(t), client); err != nil {
			t.Errorf("%s: %v", c.vector, err)
			continue
		}
		if request := <-sent; !bytes.Equal(request, wantRequest) {
			t.Errorf("%s: the driver sent %x, want the vector's %x", c.vector, request, wantRequest)
		}
	}
}

// snapshotReads are the five reads a snapshot serves, as calls.
func snapshotReads(bucket *SnapshotBucket) map[string]func(context.Context) error {
	return map[string]func(context.Context) error{
		"List":       func(ctx context.Context) error { _, err := bucket.List(ctx, nil, PageRequest{}); return err },
		"Get":        func(ctx context.Context) error { _, err := bucket.Get(ctx, "ada"); return err },
		"GetFields":  func(ctx context.Context) error { _, err := bucket.GetFields(ctx, "ada", []string{"Name"}); return err },
		"StoreList":  func(ctx context.Context) error { _, err := bucket.StoreList(ctx, "ada", "Members", 2, nil); return err },
		"StoreCount": func(ctx context.Context) error { _, err := bucket.StoreCount(ctx, "ada", "Members"); return err },
	}
}

// snapshotOf is the snapshot a list or keyed request names.
func snapshotOf(t *testing.T, payload []byte) [16]byte {
	t.Helper()
	if list, err := ringwire.DecodeRingList(payload); err == nil {
		return list.Options.Snapshot
	}
	keyed, err := ringwire.DecodeRingKeyed(payload)
	if err != nil {
		t.Fatalf("the request is neither a list nor a keyed read: %v", err)
	}
	return keyed.Read.Options.Snapshot
}

// TestEveryReadOfASnapshotBucketNamesTheSnapshot, and a read whose snapshot ended is sent once and comes
// back as SNAPSHOT_ENDED, never as a miss: a dump that took it for one would leave the document out.
func TestEveryReadOfASnapshotBucketNamesTheSnapshot(t *testing.T) {
	client, sent := dumpClient(t, func(conn *fakeConn, frame hoarddbwire.Frame) {
		conn.refuse(frame, ringwire.CodeSnapshotEnded, "dump snapshot 9f2c51e0 is no longer held by node node-b: it was closed. Nothing was read. Run the dump again.")
	})
	for name, read := range snapshotReads(client.Bucket("app", "User").Through(vectorSnapshot)) {
		err := read(testContext(t))
		var refused *Error
		if !errors.As(err, &refused) || refused.Code != ringwire.CodeSnapshotEnded || errors.Is(err, ErrNotFound) {
			t.Errorf("%s of an ended snapshot returned %v, want SNAPSHOT_ENDED", name, err)
		}
		if got := snapshotOf(t, <-sent); got != vectorSnapshot {
			t.Errorf("%s named snapshot %x, want %x", name, got, vectorSnapshot)
		}
		if len(sent) != 0 {
			t.Errorf("%s was sent %d more times, want once", name, len(sent))
		}
	}
}

// TestAnAllZeroSnapshotIsRefusedBeforeItIsSent: an all-zero id is a read without a snapshot on the wire,
// so a caller that lost its session id would copy the current data and call it a snapshot.
func TestAnAllZeroSnapshotIsRefusedBeforeItIsSent(t *testing.T) {
	client, sent := dumpClient(t, func(conn *fakeConn, frame hoarddbwire.Frame) { conn.reply(frame, nil) })
	for name, read := range snapshotReads(client.Bucket("app", "User").Through([16]byte{})) {
		if err := read(testContext(t)); err == nil || !strings.Contains(err.Error(), "OpenDumpSnapshot") {
			t.Errorf("%s through an all-zero snapshot returned %v, want a refusal that names OpenDumpSnapshot", name, err)
		}
	}
	if len(sent) != 0 {
		t.Errorf("%d reads were sent, want none", len(sent))
	}
}
