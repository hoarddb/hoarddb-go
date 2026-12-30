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

package hoarddb_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-go/internal/servertest"
	"github.com/hoarddb/hoarddb-go/ring"
)

// TestALapsedClaimIsSeenByTheNextClaimOnly is the trap the skill describes: after a worker dies, its
// element is not counted, listed, peeked or popped, however long ago the claim lapsed, and the next
// claim takes it.
func TestALapsedClaimIsSeenByTheNextClaimOnly(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	scene := &ringScene{ctx: ctx, server: servertest.Start(t, servertest.Options{})}
	client, err := ringDial(t, scene, scene.server.Password)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = client.Close() }()
	if _, err := client.CreateDatabase(ctx, "app", 0); err != nil {
		t.Fatal(err)
	}
	if _, err := client.CreateBucket(ctx, "app", "User", []ring.FieldDecl{{Name: "Jobs", Type: "fifoStore"}}); err != nil {
		t.Fatal(err)
	}
	ada := client.Bucket("app", "User").Entity("ada")
	if _, err := ada.Insert(ctx, ring.Doc{}); err != nil {
		t.Fatal(err)
	}
	jobs := ada.Store("Jobs")
	if _, err := jobs.Push(ctx, ringLabelled("a")); err != nil {
		t.Fatal(err)
	}
	lease, err := jobs.Claim(ctx, 1)
	if err != nil || ringLabels(lease.Elements) != "a" {
		t.Fatalf("Claim: %+v, %v", lease, err)
	}
	const shortest = time.Second // the shortest lease the server takes
	if change, err := jobs.Extend(ctx, lease.ID, shortest.Milliseconds()); err != nil || !change.Live {
		t.Fatalf("Extend: %+v, %v", change, err)
	}
	time.Sleep(shortest + 500*time.Millisecond)

	if read, err := jobs.LeaseGet(ctx, lease.ID); err != nil || read.Found {
		t.Fatalf("the claim has not lapsed yet: %+v, %v", read, err)
	}
	if count, err := jobs.Count(ctx); err != nil || count != 0 {
		t.Errorf("Count after the claim lapsed: %d, %v; want 0", count, err)
	}
	if page, err := jobs.List(ctx, 10, nil); err != nil || len(page.Elements) != 0 {
		t.Errorf("List after the claim lapsed: %+v, %v; want nothing", page, err)
	}
	if next, err := jobs.Peek(ctx, 10); err != nil || len(next) != 0 {
		t.Errorf("Peek after the claim lapsed: %v, %v; want nothing", next, err)
	}
	if popped, err := jobs.Pop(ctx); !errors.Is(err, ring.ErrNotFound) {
		t.Errorf("Pop after the claim lapsed: %v, %v; want ErrNotFound", popped, err)
	}
	if again, err := jobs.Claim(ctx, 1); err != nil || ringLabels(again.Elements) != "a" {
		t.Errorf("the next Claim: %+v, %v; want the element of the lapsed one", again, err)
	}
}
