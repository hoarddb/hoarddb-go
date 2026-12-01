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
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-bson/bson"

	"github.com/hoarddb/hoarddb-go/hoarddbwire"
)

// TestDialRefusesANegativePoolSize: a pool size below zero is a mistake in the options, not a
// node that is down, so Dial refuses it before it opens a connection or sends a login, and
// names the option and the values that work.
func TestDialRefusesANegativePoolSize(t *testing.T) {
	var logins atomic.Int64
	server := pingServer(t)
	server.onAuth = func(hoarddbwire.Frame) { logins.Add(1) }
	opts := server.options()
	opts.PoolSize = -1
	if _, err := Dial(testContext(t), opts); err == nil {
		t.Fatal("Dial accepted Options.PoolSize -1")
	} else if !strings.Contains(err.Error(), "Options.PoolSize") {
		t.Fatalf("the refusal does not name Options.PoolSize: %v", err)
	}
	if got := logins.Load(); got != 0 {
		t.Fatalf("the fake server saw %d login(s) for a client Dial refused, want 0", got)
	}
}

// dialWith connects with opts and closes the client when the test ends.
func dialWith(t *testing.T, opts Options) *Client {
	t.Helper()
	client, err := Dial(testContext(t), opts)
	if err != nil {
		t.Fatal(err)
	}
	closeAtCleanup(t, client)
	return client
}

// slowPingServer answers every request with "ok" after delay, so one connection carries one
// reply at a time: the pipelined requests waiting behind it are what makes a link busy.
func slowPingServer(t *testing.T, delay time.Duration) *fakeServer {
	t.Helper()
	return startFakeServer(t, func(conn *fakeConn, frame hoarddbwire.Frame) {
		time.Sleep(delay)
		conn.reply(frame, []byte("ok"))
	})
}

// hammer sends five pings from each of 32 goroutines at once, so a pool grows only if a call
// that arrives while the open connections are busy is what opens the next one.
func hammer(t *testing.T, client *Client) {
	t.Helper()
	const callers, pingsEach = 32, 5
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	var running sync.WaitGroup
	failures := make(chan error, callers)
	for range callers {
		running.Add(1)
		go func() {
			defer running.Done()
			for range pingsEach {
				if _, err := client.call(ctx, hoarddbwire.OpRingAdmin, client.NextRequestID(), []byte("ping")); err != nil {
					failures <- err
					return
				}
			}
		}()
	}
	running.Wait()
	close(failures)
	for err := range failures {
		t.Fatalf("a ping under the pool's load failed: %v", err)
	}
}

// TestASaturatedClientOpensMoreThanOneConnection: a Client whose open connections all have a
// request waiting opens another, up to Options.PoolSize, so one slow connection does not
// queue every request of the Client behind it.
func TestASaturatedClientOpensMoreThanOneConnection(t *testing.T) {
	var logins atomic.Int64
	server := slowPingServer(t, 20*time.Millisecond)
	server.onAuth = func(hoarddbwire.Frame) { logins.Add(1) }
	opts := server.options()
	opts.PoolSize = 4
	client := dialWith(t, opts)
	hammer(t, client)
	if got := logins.Load(); got < 2 || got > 4 {
		t.Fatalf("%d logins, want between 2 and 4 (Options.PoolSize 4): a Client whose one connection is busy must open another", got)
	}
}

// TestAnIdleClientKeepsOneConnection: a connection opens only when it is needed, so a Client
// that sends one request at a time keeps the one connection Dial opened, whatever PoolSize says.
func TestAnIdleClientKeepsOneConnection(t *testing.T) {
	var logins atomic.Int64
	server := pingServer(t)
	server.onAuth = func(hoarddbwire.Frame) { logins.Add(1) }
	opts := server.options()
	opts.PoolSize = 8
	client := dialWith(t, opts)
	for range 20 {
		if _, err := ping(t, client, "one after another"); err != nil {
			t.Fatalf("an idle ping failed: %v", err)
		}
	}
	if got := logins.Load(); got != 1 {
		t.Fatalf("%d logins, want 1: an idle Client must not open connections it has no request for", got)
	}
}

// capRefusalPayload is the transport error frame a server sends when a source address holds
// as many connections as it admits: the frame TestRefusedDialNamesTheCapAndTheFix answers a
// login with.
func capRefusalPayload(t *testing.T) []byte {
	t.Helper()
	payload, err := bson.Marshal(bson.D{{Key: "code", Value: int32(0x0D)},
		{Key: "message", Value: "connection limit for 127.0.0.1 reached (64, HOARDDB_TCP_MAX_CONNS_PER_IP); retry shortly"}})
	if err != nil {
		t.Fatal(err)
	}
	return payload
}

// refuseWithCap answers a login with the server's per-address connection limit refusal.
func refuseWithCap(t *testing.T, conn *fakeConn, frame hoarddbwire.Frame) {
	conn.send(hoarddbwire.Frame{Op: hoarddbwire.OpError, ID: frame.ID, Payload: capRefusalPayload(t)})
}

// TestAPoolAtTheServersCapKeepsServingAndStopsDialling: a pool that meets the server's
// per-address connection limit keeps serving on the connections it has, and the slots the
// server refused are held instead of being dialled again on the redial ladder.
func TestAPoolAtTheServersCapKeepsServingAndStopsDialling(t *testing.T) {
	var logins atomic.Int64
	server := slowPingServer(t, 5*time.Millisecond)
	server.refuseAuth = func(conn *fakeConn, frame hoarddbwire.Frame) bool {
		if logins.Add(1) <= 2 {
			return false
		}
		refuseWithCap(t, conn, frame)
		return true
	}
	opts := server.options()
	opts.PoolSize = 8
	client := dialWith(t, opts)

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	failures := make(chan error, 32)
	stop := time.Now().Add(300 * time.Millisecond)
	var running sync.WaitGroup
	for range 32 {
		running.Add(1)
		go func() {
			defer running.Done()
			for time.Now().Before(stop) {
				if _, err := client.call(ctx, hoarddbwire.OpRingAdmin, client.NextRequestID(), []byte("ping")); err != nil {
					failures <- err
					return
				}
			}
		}()
	}
	running.Wait()
	close(failures)
	for err := range failures {
		t.Fatalf("a ping against a full server failed, want it to go out on a connection that is up: %v", err)
	}
	if got := logins.Load(); got > 8 {
		t.Fatalf("%d logins in 300 ms, want at most 8 (Options.PoolSize 8, 2 accepted): a slot the server refused for its cap must be held (capHold, %v), not retried on the redial ladder", got, capHold)
	}
}

// TestAFailedGrowthDialFallsBackToAnOpenConnection: a growth dial the server refuses (the
// connection is closed during the login) never fails a call while another connection of the
// pool is up, so the pool keeps serving on what it has.
func TestAFailedGrowthDialFallsBackToAnOpenConnection(t *testing.T) {
	var logins atomic.Int64
	server := slowPingServer(t, 20*time.Millisecond)
	server.refuseAuth = func(conn *fakeConn, frame hoarddbwire.Frame) bool {
		if logins.Add(1) == 1 {
			return false
		}
		_ = conn.raw.Close()
		return true
	}
	opts := server.options()
	opts.PoolSize = 4
	client := dialWith(t, opts)
	hammer(t, client)
	if got := logins.Load(); got < 2 {
		t.Fatalf("%d logins, want at least 2: the load never tried to grow the pool", got)
	}
}

// TestAPoolThatCannotGrowDoesNotQueueCallsBehindItsRedials: while one connection of the pool
// is up, a call never waits for another slot's dial or for its backoff; it goes out on the
// connection that is up. 160 pings at 20 ms each on one connection are about 3.2 s; queued
// behind the redial ladder of the slots that cannot open they took over 20 s.
func TestAPoolThatCannotGrowDoesNotQueueCallsBehindItsRedials(t *testing.T) {
	var logins atomic.Int64
	server := slowPingServer(t, 20*time.Millisecond)
	server.refuseAuth = func(conn *fakeConn, frame hoarddbwire.Frame) bool {
		if logins.Add(1) == 1 {
			return false
		}
		_ = conn.raw.Close()
		return true
	}
	opts := server.options()
	opts.PoolSize = 4
	client := dialWith(t, opts)
	started := time.Now()
	hammer(t, client)
	if took := time.Since(started); took > 10*time.Second {
		t.Fatalf("160 pings on a pool that cannot grow took %v, want about 3.2 s: a call must not wait for another slot's redial while a connection is up", took)
	}
}

// TestARequestIDInFlightIsRefusedOnAnyConnection: a request id is in flight for the whole
// Client, not per connection, so a second request with the same id is refused whichever
// connection the pool would have picked for it.
func TestARequestIDInFlightIsRefusedOnAnyConnection(t *testing.T) {
	held := make(chan struct{})
	release := sync.OnceFunc(func() { close(held) })
	lines := make(chan struct{}, 1)
	server := startFakeServer(t, func(conn *fakeConn, frame hoarddbwire.Frame) {
		lines <- struct{}{}
		<-held
		conn.reply(frame, []byte("ok"))
	})
	t.Cleanup(release) // before the fake server's own cleanup, which waits for the handler
	opts := server.options()
	opts.PoolSize = 2
	client := dialWith(t, opts)
	id := client.NextRequestID()
	first := make(chan error, 1)
	go func() {
		_, err := client.call(testContext(t), hoarddbwire.OpRingAdmin, id, []byte("first"))
		first <- err
	}()
	select {
	case <-lines:
	case <-time.After(5 * time.Second):
		t.Fatal("the first call never reached the fake server")
	}
	_, err := client.call(testContext(t), hoarddbwire.OpRingAdmin, id, []byte("same id"))
	if err == nil || !strings.Contains(err.Error(), "already in flight") {
		t.Fatalf("a second call with a request id in flight: %v, want a refusal naming it as already in flight", err)
	}
	release()
	if err := <-first; err != nil {
		t.Fatalf("the first call of the pair failed: %v", err)
	}
}

// TestAPoolIsKeptPerAddress: one pool per member address, made once and kept, so a Client
// that calls the same member twice holds one set of links for it; the pool Dial opened is the
// one for the address it dialled.
func TestAPoolIsKeptPerAddress(t *testing.T) {
	server := pingServer(t)
	client := dialFake(t, server)
	a, b := server.addr(), "127.0.0.1:1"
	pool := client.poolFor(a)
	if again := client.poolFor(a); again != pool {
		t.Fatalf("poolFor(%q) made a second pool for the same address", a)
	}
	if other := client.poolFor(b); other == pool {
		t.Fatalf("poolFor(%q) returned the pool of %q", b, a)
	} else if other.addr != b {
		t.Fatalf("the pool for %q is keyed at %q", b, other.addr)
	}
	if client.home.addr != server.addr() {
		t.Fatalf("the home pool is for %q, want the address the client was dialled at, %q", client.home.addr, server.addr())
	}
}
