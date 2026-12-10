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
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-go/hoarddbwire"
)

// blackHole ends the connection client holds to server and replaces the server by a listener on
// the same address that accepts and never says a word: a dial to it hangs in the TLS handshake
// until something gives up.
func blackHole(t *testing.T, client *Client, server *fakeServer) {
	t.Helper()
	addr := server.addr()
	first := client.home.links[0]
	first.state.Lock()
	conn := first.conn
	first.state.Unlock()
	if err := server.listener.Close(); err != nil {
		t.Fatal(err)
	}
	_ = conn.Close()
	waitUntil(t, 2*time.Second, "the connection the test closed is still up", func() bool { return !first.up() })
	hole, err := net.Listen("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	var held sync.WaitGroup
	held.Add(1)
	go func() {
		defer held.Done()
		var conns []net.Conn
		defer func() {
			for _, accepted := range conns {
				_ = accepted.Close()
			}
		}()
		for {
			accepted, err := hole.Accept()
			if err != nil {
				return
			}
			conns = append(conns, accepted)
		}
	}()
	t.Cleanup(func() {
		_ = hole.Close()
		held.Wait()
	})
}

// wantWithin runs call, which is given a context with no deadline, and fails the test when it has
// not returned an error within limit. The call runs on its own goroutine so that a call that never
// returns fails this test and not the whole run.
func wantWithin(t *testing.T, limit time.Duration, what string, call func(ctx context.Context) error) error {
	t.Helper()
	returned := make(chan error, 1)
	started := time.Now()
	go func() { returned <- call(context.Background()) }()
	select {
	case err := <-returned:
		if err == nil {
			t.Fatalf("%s reported success", what)
		}
		t.Logf("%s returned after %v: %v", what, time.Since(started).Round(time.Millisecond), err)
		return err
	case <-time.After(limit):
		t.Fatalf("%s had not returned after %v", what, limit)
		return nil
	}
}

// TestRequestTimeoutBoundsTheAcquireDial: Options.RequestTimeout bounds the whole of a request
// whose context has no deadline, the dial it has to make first included. Before, the timeout was
// applied only once a connection was there, so against a node that had stopped answering an admin
// call, a get-many and a batch waited out the 5 s dial timeout, and a call on a slot the server
// had refused for its connection limit waited out the 30 s hold.
func TestRequestTimeoutBoundsTheAcquireDial(t *testing.T) {
	const requestTimeout, limit = 300 * time.Millisecond, time.Second
	holed := func(t *testing.T) (*Client, *Bucket) {
		_, server := newGetManyFake(t, "User")
		opts := server.options()
		opts.RequestTimeout = requestTimeout
		client := dialWith(t, opts)
		users := client.Bucket("app", "User")
		if _, err := users.Info(testContext(t)); err != nil { // the header is cached: the calls below send one frame
			t.Fatal(err)
		}
		blackHole(t, client, server)
		return client, users
	}
	t.Run("an admin call", func(t *testing.T) {
		client, _ := holed(t)
		err := wantWithin(t, limit, "DescribeBucket against a node that stopped answering", func(ctx context.Context) error {
			_, err := client.DescribeBucket(ctx, "app", "User")
			return err
		})
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("DescribeBucket against a node that stopped answering: %v, want context.DeadlineExceeded", err)
		}
	})
	t.Run("a get-many", func(t *testing.T) {
		_, users := holed(t)
		err := wantWithin(t, limit, "GetMany against a node that stopped answering", func(ctx context.Context) error {
			_, err := users.GetMany(ctx, idList("u", 3), nil)
			return err
		})
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("GetMany against a node that stopped answering: %v, want context.DeadlineExceeded", err)
		}
	})
	t.Run("a get-many that would be routed", func(t *testing.T) {
		_, users := holed(t)
		err := wantWithin(t, limit, "GetMany of 20 keys against a node that stopped answering", func(ctx context.Context) error {
			_, err := users.GetMany(ctx, idList("u", 20), nil)
			return err
		})
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("GetMany of 20 keys against a node that stopped answering: %v, want context.DeadlineExceeded", err)
		}
	})
	t.Run("a batch", func(t *testing.T) {
		client, users := holed(t)
		batch := client.NewBatch()
		if _, err := users.In(batch).Insert(testContext(t), "ada", Doc{"Name": "Ada"}); err != nil {
			t.Fatal(err)
		}
		err := wantWithin(t, limit, "Batch.Send against a node that stopped answering", func(ctx context.Context) error {
			_, err := batch.Send(ctx)
			return err
		})
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("Batch.Send against a node that stopped answering: %v, want context.DeadlineExceeded", err)
		}
	})
	t.Run("a slot held at the server's connection limit", func(t *testing.T) {
		var logins atomic.Int64
		server := pingServer(t)
		server.refuseAuth = func(conn *fakeConn, frame hoarddbwire.Frame) bool {
			if logins.Add(1) == 1 {
				return false
			}
			refuseWithCap(t, conn, frame)
			return true
		}
		opts := server.options()
		opts.RequestTimeout = requestTimeout
		client := dialWith(t, opts)
		if _, err := ping(t, client, "die"); err == nil {
			t.Fatal("the call whose connection the server closed reported success")
		}
		for attempt := 1; attempt <= 2; attempt++ { // the first is refused by the dial, the second meets the held slot
			err := wantWithin(t, limit, "a call with no deadline against a full server", func(ctx context.Context) error {
				_, err := client.call(ctx, hoarddbwire.OpRingAdmin, client.NextRequestID(), []byte("full"))
				return err
			})
			if !errors.Is(err, ErrTooManyConnections) {
				t.Fatalf("attempt %d against a full server: %v, want ErrTooManyConnections", attempt, err)
			}
		}
	})
}
