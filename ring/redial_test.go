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

	"github.com/hoarddb/hoarddb-go/hoarddbwire"
	"github.com/hoarddb/hoarddb-go/internal/fakelogin"
)

// pingServer answers every request with "ok", except one whose payload is "die": the server
// closes that connection without answering.
func pingServer(t *testing.T) *fakeServer {
	t.Helper()
	return startFakeServer(t, func(conn *fakeConn, frame hoarddbwire.Frame) {
		if string(frame.Payload) == "die" {
			_ = conn.raw.Close()
			return
		}
		conn.reply(frame, []byte("ok"))
	})
}

func ping(t *testing.T, client *Client, word string) ([]byte, error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	return client.call(ctx, hoarddbwire.OpRingAdmin, client.NextRequestID(), []byte(word))
}

// TestEndedConnectionIsRedialled: the server ends the connection, the call in flight fails
// (it is never sent again), and the next call on the same Client dials again and succeeds.
func TestEndedConnectionIsRedialled(t *testing.T) {
	var logins atomic.Int64
	server := pingServer(t)
	server.onAuth = func(hoarddbwire.Frame) { logins.Add(1) }
	client := dialFake(t, server)
	if _, err := ping(t, client, "first"); err != nil {
		t.Fatal(err)
	}
	if _, err := ping(t, client, "die"); err == nil {
		t.Fatal("the call whose connection the server closed reported success")
	}
	reply, err := ping(t, client, "after")
	if err != nil {
		t.Fatalf("the call after the connection ended did not recover: %v", err)
	}
	if string(reply) != "ok" || logins.Load() != 2 {
		t.Fatalf("reply %q after %d logins, want ok after 2", reply, logins.Load())
	}
}

// TestARedialThatSucceedsAndThenEndsBacksOff: a login the server accepts is not proof that it
// serves. A server that accepts every login and then ends the connection without answering a
// single request would otherwise be dialled once per call, hundreds of times in half a second;
// such a connection waits out the redial ladder until one is answered.
func TestARedialThatSucceedsAndThenEndsBacksOff(t *testing.T) {
	var logins atomic.Int64
	server := startFakeServer(t, func(conn *fakeConn, frame hoarddbwire.Frame) {
		_ = conn.raw.Close() // accepted the login, then ended the connection without answering
	})
	server.onAuth = func(hoarddbwire.Frame) { logins.Add(1) }
	client := dialFake(t, server)
	stop := time.Now().Add(500 * time.Millisecond)
	for time.Now().Before(stop) {
		ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
		_, _ = client.call(ctx, hoarddbwire.OpRingAdmin, client.NextRequestID(), []byte("unanswered"))
		cancel()
	}
	if got := logins.Load(); got > 12 {
		t.Fatalf("%d logins in 500 ms, want at most 12: a connection that ended before it was answered must wait out the redial ladder (about 9 dials in 500 ms) instead of one per call", got)
	}
}

// TestAnAnsweredConnectionRedialsAtOnce: a connection the server has answered a request on is
// a node that serves, so when it ends the next call dials at once rather than waiting out a
// backoff it does not owe.
func TestAnAnsweredConnectionRedialsAtOnce(t *testing.T) {
	server := pingServer(t)
	client := dialFake(t, server)
	if _, err := ping(t, client, "answered"); err != nil {
		t.Fatalf("the first ping failed: %v", err)
	}
	if _, err := ping(t, client, "die"); err == nil {
		t.Fatal("the call whose connection the server closed reported success")
	}
	started := time.Now()
	if _, err := ping(t, client, "after"); err != nil {
		t.Fatalf("the call after an answered connection ended did not recover: %v", err)
	}
	if waited := time.Since(started); waited > 100*time.Millisecond {
		t.Fatalf("the call after an answered connection ended waited %v, want an immediate redial", waited)
	}
	chosen := client.home.links[0]
	chosen.state.Lock()
	backoff := chosen.backoff
	chosen.state.Unlock()
	if backoff != 0 {
		t.Fatalf("the backoff is %v after an answered connection ended, want 0", backoff)
	}
}

// TestAWriteThatNeverSentAByteDoesNotKillTheConnection: a writer whose deadline passes while
// it waits for the write lock sends nothing, so the connection stays usable.
func TestAWriteThatNeverSentAByteDoesNotKillTheConnection(t *testing.T) {
	server := pingServer(t)
	client := dialFake(t, server)
	client.home.links[0].writeLock.Lock()
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	frame := hoarddbwire.Frame{Op: hoarddbwire.OpRingAdmin, ID: client.NextRequestID(), Payload: []byte("late")}
	done := make(chan error, 1)
	go func() { done <- client.home.links[0].write(ctx, frame) }()
	time.Sleep(150 * time.Millisecond)
	client.home.links[0].writeLock.Unlock()
	if err := <-done; err == nil {
		t.Fatal("a write past its deadline reported success")
	}
	if reply, err := ping(t, client, "still"); err != nil || string(reply) != "ok" {
		t.Fatalf("the connection died with a write that sent nothing: %q, %v", reply, err)
	}
}

// TestRefusedDialNamesTheCapAndTheFix: past the per-source cap the server sends an
// OVERLOADED refusal; the driver's error names the env var and the ways out.
func TestRefusedDialNamesTheCapAndTheFix(t *testing.T) {
	server := pingServer(t)
	server.refuseAuth = func(conn *fakeConn, frame hoarddbwire.Frame) bool {
		conn.send(hoarddbwire.Frame{Op: hoarddbwire.OpError, Payload: capRefusalPayload(t)})
		return true
	}
	_, err := Dial(testContext(t), server.options())
	if err == nil {
		t.Fatal("Dial succeeded against a server that refused the connection")
	}
	if !errors.Is(err, ErrTooManyConnections) {
		t.Fatalf("the refusal is not ErrTooManyConnections: %v", err)
	}
	for _, want := range []string{"HOARDDB_TCP_MAX_CONNS_PER_IP", "Options.PoolSize", "share one Client", "raise", "connection limit for"} {
		if !strings.Contains(err.Error(), want) {
			t.Fatalf("the refusal does not mention %q: %v", want, err)
		}
	}
}

// TestACallAgainstAFullServerFailsAtOnce: a server that refuses every connection this host
// dials for its per-address limit makes a call fail at once with ErrTooManyConnections: the
// refused slot is held, so neither the first attempt (the dial is refused) nor the second one
// (its wait is longer than the caller's deadline) sits out the hold.
func TestACallAgainstAFullServerFailsAtOnce(t *testing.T) {
	var logins atomic.Int64
	server := pingServer(t)
	server.refuseAuth = func(conn *fakeConn, frame hoarddbwire.Frame) bool {
		if logins.Add(1) == 1 {
			return false
		}
		refuseWithCap(t, conn, frame)
		return true
	}
	client := dialFake(t, server) // PoolSize 1: the one slot Dial opened is the whole pool
	if _, err := ping(t, client, "die"); err == nil {
		t.Fatal("the call whose connection the server closed reported success")
	}
	for attempt := 1; attempt <= 2; attempt++ {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		started := time.Now()
		_, err := client.call(ctx, hoarddbwire.OpRingAdmin, client.NextRequestID(), []byte("full"))
		waited := time.Since(started)
		cancel()
		if !errors.Is(err, ErrTooManyConnections) {
			t.Fatalf("attempt %d against a full server: %v, want ErrTooManyConnections", attempt, err)
		}
		if waited > time.Second {
			t.Fatalf("attempt %d against a full server waited %v, want it to fail at once rather than wait out capHold (%v)", attempt, waited, capHold)
		}
	}
	if got := logins.Load(); got != 2 {
		t.Fatalf("%d logins, want 2: a slot the server refused for its cap is held, not dialled again", got)
	}
}

// TestRedialAuthFailureIsFinal: when the redial's login is rejected the call reports the
// rejection and the Client stops dialling.
func TestRedialAuthFailureIsFinal(t *testing.T) {
	var logins atomic.Int64
	server := pingServer(t)
	server.refuseAuth = func(conn *fakeConn, frame hoarddbwire.Frame) bool {
		if logins.Add(1) == 1 {
			return false
		}
		conn.authFail(frame, hoarddbwire.AuthFailCredentials, fakelogin.CredentialsText)
		return true
	}
	client := dialFake(t, server)
	if _, err := ping(t, client, "die"); err == nil {
		t.Fatal("the call whose connection the server closed reported success")
	}
	for range 3 {
		_, err := ping(t, client, "again")
		if err == nil || !strings.Contains(err.Error(), `"root"`) || !strings.Contains(err.Error(), "password") {
			t.Fatalf("want the rejected login named, got %v", err)
		}
	}
	if logins.Load() != 2 {
		t.Fatalf("%d logins, want 2: a rejected login must not be retried", logins.Load())
	}
}

// TestCloseStopsRedialing: Close during a redial releases the waiting call, and nothing dials
// after Close.
func TestCloseStopsRedialing(t *testing.T) {
	var logins atomic.Int64
	redialing := make(chan struct{})
	server := pingServer(t)
	server.refuseAuth = func(conn *fakeConn, frame hoarddbwire.Frame) bool {
		if logins.Add(1) == 2 {
			close(redialing)
			time.Sleep(2 * time.Second) // a login that does not answer in time
		}
		return false
	}
	client := dialFake(t, server)
	if _, err := ping(t, client, "die"); err == nil {
		t.Fatal("the call whose connection the server closed reported success")
	}
	result := make(chan error, 1)
	go func() { _, err := ping(t, client, "again"); result <- err }()
	select {
	case <-redialing:
	case <-time.After(3 * time.Second):
		t.Fatal("the call after the connection ended never dialled again")
	}
	closed := make(chan struct{})
	go func() { _ = client.Close(); close(closed) }()
	select {
	case <-closed:
	case <-time.After(time.Second):
		t.Fatal("Close did not return while a redial was in flight")
	}
	select {
	case err := <-result:
		if err == nil {
			t.Fatal("a call that was redialling when Close ran reported success")
		}
	case <-time.After(time.Second):
		t.Fatal("the call waiting on the redial was not released by Close")
	}
	before := logins.Load()
	if _, err := ping(t, client, "closed"); !errors.Is(err, errClosed) {
		t.Fatalf("a call after Close: %v, want errClosed", err)
	}
	if logins.Load() != before {
		t.Fatal("the client dialled after Close")
	}
}

// TestRedialBackoffDoublesToTheCapWithJitter: the wait after a failed redial starts at 10 ms,
// doubles, stops at 1 s and never falls below half of the step.
func TestRedialBackoffDoublesToTheCapWithJitter(t *testing.T) {
	l := &link{}
	step := redialBackoffMin
	for range 12 {
		before := time.Now()
		l.noteRedialFailure()
		wait := l.nextRedialAt.Sub(before)
		if l.backoff != step {
			t.Fatalf("backoff %v, want %v", l.backoff, step)
		}
		if wait < step/2 || wait > step+50*time.Millisecond {
			t.Fatalf("wait %v outside [%v, %v]", wait, step/2, step)
		}
		step = min(step*2, redialBackoffMax)
	}
}

// TestEndedConnectionsCallIsNotSentAgain: the request whose connection ended is not resent by
// the redial; the server sees it once.
func TestEndedConnectionsCallIsNotSentAgain(t *testing.T) {
	var dies atomic.Int64
	server := startFakeServer(t, func(conn *fakeConn, frame hoarddbwire.Frame) {
		if string(frame.Payload) == "die" {
			dies.Add(1)
			_ = conn.raw.Close()
			return
		}
		conn.reply(frame, []byte("ok"))
	})
	client := dialFake(t, server)
	if _, err := ping(t, client, "die"); err == nil {
		t.Fatal("the call whose connection the server closed reported success")
	}
	if _, err := ping(t, client, "after"); err != nil {
		t.Fatal(err)
	}
	if dies.Load() != 1 {
		t.Fatalf("the failed request reached the server %d times, want 1", dies.Load())
	}
}

// TestRedialCutOffByTheCallersDeadlineStartsNoBackoff: a redial the caller's own deadline
// ended says nothing about the server, so the next call may dial at once.
func TestRedialCutOffByTheCallersDeadlineStartsNoBackoff(t *testing.T) {
	var logins atomic.Int64
	server := pingServer(t)
	server.refuseAuth = func(conn *fakeConn, frame hoarddbwire.Frame) bool {
		if logins.Add(1) == 2 {
			time.Sleep(500 * time.Millisecond) // a login that answers after the caller gave up
		}
		return false
	}
	client := dialFake(t, server)
	// An answered connection ends at once, so the backoff below can only come from the redial
	// the short deadline cut off.
	if _, err := ping(t, client, "answered"); err != nil {
		t.Fatalf("the first ping failed: %v", err)
	}
	if _, err := ping(t, client, "die"); err == nil {
		t.Fatal("the call whose connection the server closed reported success")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	if _, err := client.call(ctx, hoarddbwire.OpRingAdmin, client.NextRequestID(), []byte("short")); err == nil {
		t.Fatal("a call whose deadline came during its redial reported success")
	}
	// The backoff lives under the link's state: it is what the pool reads to decide whether a
	// link may be dialled, so it is no longer guarded by redialLock alone.
	chosen := client.home.links[0]
	chosen.state.Lock()
	backoff, next := chosen.backoff, chosen.nextRedialAt
	chosen.state.Unlock()
	if backoff != 0 || !next.IsZero() {
		t.Fatalf("the caller's own deadline started a backoff of %v (next redial %v)", backoff, next)
	}
}

// deadlineOnly is a context whose deadline passes without its timer having fired yet: Deadline
// reports the instant and Err stays nil. A context.WithTimeout is in that state for the moment
// between its deadline and the run of its timer, which is when a socket armed with the same
// deadline reports its timeout.
type deadlineOnly struct {
	context.Context
	deadline time.Time
}

func (c deadlineOnly) Deadline() (time.Time, bool) { return c.deadline, true }

// TestALoginCutOffAtTheCallersDeadlineIsTheCallersEvenBeforeItsTimerFires: the login's socket
// carries the caller's deadline, and its timeout can arrive before the context's own timer marks
// the context done. That timeout is still the caller giving up, not the server failing: no backoff
// starts and the member is not marked dead. (It made
// TestRedialCutOffByTheCallersDeadlineStartsNoBackoff fail about 1 run in 50.)
func TestALoginCutOffAtTheCallersDeadlineIsTheCallersEvenBeforeItsTimerFires(t *testing.T) {
	var logins atomic.Int64
	server := pingServer(t)
	server.refuseAuth = func(conn *fakeConn, frame hoarddbwire.Frame) bool {
		if logins.Add(1) == 2 {
			time.Sleep(500 * time.Millisecond) // a login that answers after the caller's deadline
		}
		return false
	}
	client := dialFake(t, server)
	if _, err := ping(t, client, "answered"); err != nil {
		t.Fatalf("the first ping failed: %v", err)
	}
	if _, err := ping(t, client, "die"); err == nil {
		t.Fatal("the call whose connection the server closed reported success")
	}
	ctx := deadlineOnly{Context: context.Background(), deadline: time.Now().Add(100 * time.Millisecond)}
	done := make(chan error, 1)
	go func() {
		_, err := client.call(ctx, hoarddbwire.OpRingAdmin, client.NextRequestID(), []byte("short"))
		done <- err
	}()
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("a call whose login outlived its deadline reported success")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the call did not return after its login's socket deadline passed")
	}
	chosen := client.home.links[0]
	chosen.state.Lock()
	backoff, next := chosen.backoff, chosen.nextRedialAt
	chosen.state.Unlock()
	if backoff != 0 || !next.IsZero() {
		t.Fatalf("a login cut off at the caller's deadline started a backoff of %v (next redial %v)", backoff, next)
	}
	if status := client.home.status(); status != memberReachable {
		t.Fatalf("a login cut off at the caller's deadline marked the member %v, want reachable", status)
	}
}
