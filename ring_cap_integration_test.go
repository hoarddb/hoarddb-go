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
	"fmt"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-go/internal/servertest"
	"github.com/hoarddb/hoarddb-go/ring"
)

// TestManyClientsStayUsable runs a server whose per-source cap is 4. The first four Clients
// dial and answer a call, every dial past the cap returns ring.ErrTooManyConnections with the
// fix in it, and a Client whose server was killed and restarted answers its next call by
// redialling. The default cap (64) is the same code path with a larger number.
func TestManyClientsStayUsable(t *testing.T) {
	if os.Getenv("HOARDDB_SERVER_BIN") == "" {
		t.Skip("HOARDDB_SERVER_BIN is not set: run scripts/fetch-server.sh and export HOARDDB_SERVER_BIN=$(scripts/fetch-server.sh)")
	}
	const cap = 4
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	server := servertest.Start(t, servertest.Options{Env: map[string]string{"HOARDDB_TCP_MAX_CONNS_PER_IP": "4"}})
	options := ring.Options{Addr: server.Address, User: server.User, Password: server.Password, Fingerprint: server.Fingerprint}

	var clients []*ring.Client
	for i := 0; i < cap; i++ {
		client, err := ring.Dial(ctx, options)
		if err != nil {
			t.Fatalf("dial %d of %d: %v", i+1, cap, err)
		}
		t.Cleanup(func() { _ = client.Close() })
		clients = append(clients, client)
	}
	for i, client := range clients {
		if _, err := client.ShowDatabases(ctx, ring.PageRequest{}); err != nil {
			t.Fatalf("client %d did not answer after all %d were open: %v", i+1, cap, err)
		}
	}
	for i := 0; i < 3; i++ {
		extra, err := ring.Dial(ctx, options)
		if err == nil {
			_ = extra.Close()
			t.Fatalf("dial %d past the cap succeeded", cap+i+1)
		}
		if !errors.Is(err, ring.ErrTooManyConnections) {
			t.Fatalf("dial past the cap: %v, want ring.ErrTooManyConnections", err)
		}
	}

	server.Kill()
	if _, err := clients[0].ShowDatabases(ctx, ring.PageRequest{}); err == nil {
		t.Fatal("a call on a killed server succeeded")
	}
	server.Restart(t)
	if _, err := clients[0].ShowDatabases(ctx, ring.PageRequest{}); err != nil {
		t.Fatalf("the Client did not redial the restarted server: %v", err)
	}
}

// TestADefaultClientServes32GoroutinesOnFourConnections is check 4 of the client-side routing build: one ring
// node admits four connections from a source, and one Client whose pool wants eight (ring.Options.PoolSize 0 is
// 8) serves 32 goroutines of Get without an error. The pool opens a connection only while every open one has a
// request waiting, and a growth dial the server refuses for the cap is dropped in favour of a connection that is
// up (ring/pool.go:memberPool.acquire), so the cap costs the Client nothing but the pool staying at four.
//
// The driver exposes no count of open connections — ring/pool.go:memberPool.openLinks is unexported and no
// public verb returns it — so the connection count is not asserted here: it is the server's cap that holds it at
// four, and the errors this test counts are what a Client that let the cap break its calls would return.
func TestADefaultClientServes32GoroutinesOnFourConnections(t *testing.T) {
	if os.Getenv("HOARDDB_SERVER_BIN") == "" {
		t.Skip("HOARDDB_SERVER_BIN is not set: run scripts/fetch-server.sh and export HOARDDB_SERVER_BIN=$(scripts/fetch-server.sh)")
	}
	const (
		cap        = 4
		goroutines = 32
		calls      = 200
		documents  = 8
		mine       = goroutines * calls
	)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	server := servertest.Start(t, servertest.Options{Env: map[string]string{
		"HOARDDB_CLUSTER_ENABLED":      "1",
		"HOARDDB_NODE_ID":              "ring-cap-default",
		"HOARDDB_TCP_MAX_CONNS_PER_IP": fmt.Sprint(cap),
	}})
	client, err := ring.Dial(ctx, ring.Options{Addr: server.Address, User: server.User, Password: server.Password, Fingerprint: server.Fingerprint})
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	t.Cleanup(func() { _ = client.Close() })
	if _, err := client.CreateDatabase(ctx, "capdefault", 0); err != nil {
		t.Fatalf("creating the database: %v", err)
	}
	if _, err := client.CreateBucket(ctx, "capdefault", "User", []ring.FieldDecl{{Name: "Name", Type: "string"}}); err != nil {
		t.Fatalf("creating the bucket: %v", err)
	}
	users := client.Bucket("capdefault", "User")
	for n := range documents {
		if _, err := users.Insert(ctx, fmt.Sprintf("u%d", n), ring.Doc{"Name": fmt.Sprintf("user %d", n)}); err != nil {
			t.Fatalf("inserting document %d: %v", n, err)
		}
	}

	var answered, failed atomic.Int64
	firstFailure := make(chan error, 1)
	var running sync.WaitGroup
	for worker := range goroutines {
		running.Add(1)
		go func() {
			defer running.Done()
			for call := range calls {
				if _, err := users.Get(ctx, fmt.Sprintf("u%d", (worker+call)%documents)); err != nil {
					failed.Add(1)
					select {
					case firstFailure <- fmt.Errorf("worker %d, call %d: %w", worker, call, err):
					default:
					}
					continue
				}
				answered.Add(1)
			}
		}()
	}
	running.Wait()

	if failed.Load() != 0 {
		t.Fatalf("%d of %d calls failed on a Client at the default pool over a server capping the source at %d connections; the first was: %v", failed.Load(), mine, cap, <-firstFailure)
	}
	if got := answered.Load(); got != mine {
		t.Fatalf("%d of %d calls were answered", got, mine)
	}
}
