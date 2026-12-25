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
	"fmt"
	"net"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-go/hoarddbwire"
	"github.com/hoarddb/hoarddb-go/hoarddbwire/trust"
)

// TestClassifyDial: one function says what a failed dial means, by the error's type and never by
// its text, so the backoff, the member's status and the call all read the same answer.
func TestClassifyDial(t *testing.T) {
	refused := &net.OpError{Op: "dial", Net: "tcp", Err: syscall.ECONNREFUSED}
	rows := []struct {
		name      string
		err       error
		callerErr error
		want      dialFailure
	}{
		{"the caller's deadline cut the dial off", fmt.Errorf("ring: connecting to a:1: %w", context.DeadlineExceeded), context.DeadlineExceeded, dialCallerGaveUp},
		{"the login was rejected", fmt.Errorf("ring: a:1 rejected the login: %w", errAuthRejected), nil, dialRejected},
		{"a rejected login is final even when the caller also gave up", fmt.Errorf("ring: a:1 rejected the login: %w", errAuthRejected), context.Canceled, dialRejected},
		{"the server's per-address limit", fmt.Errorf("ring: a:1 refused this connection (%w)", ErrTooManyConnections), nil, dialCapped},
		{"a key that is not pinned", fmt.Errorf("ring: connecting to a:1: %w", &trust.MismatchError{}), nil, dialUntrusted},
		{"a server the known-servers file does not hold", fmt.Errorf("ring: connecting to a:1: %w", &trust.UnknownServerError{}), nil, dialUntrusted},
		{"a server whose recorded key changed", fmt.Errorf("ring: connecting to a:1: %w", &trust.KeyChangedError{}), nil, dialUntrusted},
		{"connection refused", fmt.Errorf("ring: connecting to a:1: %w", refused), nil, dialFailed},
		{"the dial's own timeout, with a caller still waiting", fmt.Errorf("ring: connecting to a:1: %w", context.DeadlineExceeded), nil, dialFailed},
	}
	for _, row := range rows {
		if got := classifyDial(row.err, row.callerErr); got != row.want {
			t.Errorf("%s: classifyDial = %d, want %d", row.name, got, row.want)
		}
	}
}

// closedAddress is an address nothing listens on: a listener that was opened and closed.
func closedAddress(t *testing.T) string {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := listener.Addr().String()
	if err := listener.Close(); err != nil {
		t.Fatal(err)
	}
	return addr
}

// TestAMemberWhoseDialFailsWithNoConnectionUpIsDead: a member is dead in this client's view
// when a dial to it failed and no connection to it is up, and is reachable again the moment a
// dial succeeds.
func TestAMemberWhoseDialFailsWithNoConnectionUpIsDead(t *testing.T) {
	client := dialFake(t, pingServer(t))
	pool := client.poolFor(closedAddress(t))
	if got := pool.status(); got != memberReachable {
		t.Fatalf("a member never dialled has status %d, want memberReachable", got)
	}
	if _, err := client.callAt(testContext(t), pool, hoarddbwire.OpRingAdmin, client.NextRequestID(), []byte("ping")); err == nil {
		t.Fatal("a call to an address nothing listens on reported success")
	}
	if got := pool.status(); got != memberDead {
		t.Fatalf("after a refused dial with no connection up the status is %d, want memberDead", got)
	}
	pool.noteConnected()
	if got := pool.status(); got != memberReachable {
		t.Fatalf("after a dial that succeeded the status is %d, want memberReachable", got)
	}
}

// TestAMemberAtTheCapIsCappedNotDead: a member that refuses this host for its per-address
// connection limit is up and full, which is not the same as down.
func TestAMemberAtTheCapIsCappedNotDead(t *testing.T) {
	home, full := pingServer(t), pingServer(t)
	full.refuseAuth = func(conn *fakeConn, frame hoarddbwire.Frame) bool {
		refuseWithCap(t, conn, frame)
		return true
	}
	opts := home.options()
	opts.Fingerprints = []string{full.fingerprint}
	client := dialWith(t, opts)
	pool := client.poolFor(full.addr())
	_, err := client.callAt(testContext(t), pool, hoarddbwire.OpRingAdmin, client.NextRequestID(), []byte("ping"))
	if !errors.Is(err, ErrTooManyConnections) {
		t.Fatalf("a call to a full member: %v, want ErrTooManyConnections", err)
	}
	if got := pool.status(); got != memberCapped {
		t.Fatalf("the status of a member at its cap is %d, want memberCapped", got)
	}
}

// TestAMemberThatFailsTheTrustCheckIsUntrusted: a member whose key the client's options do not
// pin is not down; it is one this client may not talk to, and its slot is held so the handshake
// is not repeated on the redial ladder.
func TestAMemberThatFailsTheTrustCheckIsUntrusted(t *testing.T) {
	home, stranger := pingServer(t), pingServer(t)
	client := dialFake(t, home) // pins home's fingerprint only
	pool := client.poolFor(stranger.addr())
	_, err := client.callAt(testContext(t), pool, hoarddbwire.OpRingAdmin, client.NextRequestID(), []byte("ping"))
	var mismatch *trust.MismatchError
	if !errors.As(err, &mismatch) {
		t.Fatalf("a call to a member whose key is not pinned: %v, want a trust.MismatchError", err)
	}
	if got := pool.status(); got != memberUntrusted {
		t.Fatalf("the status of a member that failed the trust check is %d, want memberUntrusted", got)
	}
	_, _, dialAt, _ := pool.links[0].load()
	if wait := time.Until(dialAt); wait < capHold-5*time.Second {
		t.Fatalf("the slot of an untrusted member may redial in %v, want it held for about %v", wait, capHold)
	}
}

// TestAFailedGrowthDialDoesNotMarkTheMember: a dial that fails while another connection to the
// member is up says the pool cannot grow, not that the member is gone.
func TestAFailedGrowthDialDoesNotMarkTheMember(t *testing.T) {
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
	if got := client.home.status(); got != memberReachable {
		t.Fatalf("a failed growth dial left the member with status %d, want memberReachable", got)
	}
}
