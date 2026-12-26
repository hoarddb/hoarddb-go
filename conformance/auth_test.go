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

package conformance_test

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-go/hoarddbwire"
	"github.com/hoarddb/hoarddb-go/internal/servertest"
	"github.com/hoarddb/hoarddb-go/ring"
)

// Conformance leg 8 (handbook/testing.md section 2): authentication against a
// real server. Every test starts its own server, because the failed-login
// limiter counts per source address (handbook/auth.md section 4), and puts a
// servertest.Proxy between the driver and the server, so it can count what the
// driver sent: connections, login exchanges and the proofs in them. The
// answers the proxy records are the server's own.

type authFixture struct {
	server *servertest.Server
	proxy  *servertest.Proxy
}

func startAuthServer(t *testing.T, env map[string]string) authFixture {
	t.Helper()
	server := servertest.Start(t, servertest.Options{Env: env})
	return authFixture{server: server, proxy: servertest.StartProxy(t, server)}
}

// dial opens a ring client through the proxy as user with password. Every call
// makes a Login of its own: a refused Login is never sent again, and these
// tests count what goes on the wire.
func (fixture authFixture) dial(ctx context.Context, user, password string, poolSize int) (*ring.Client, error) {
	return ring.Dial(ctx, ring.Options{Addr: fixture.proxy.Address, User: user, Password: password,
		Fingerprint: fixture.proxy.Fingerprint, PoolSize: poolSize})
}

func authContext(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	t.Cleanup(cancel)
	return ctx
}

// requireAttempts checks the AUTH frames the proxy saw on connection index.
func requireAttempts(t *testing.T, seen []servertest.Connection, index int, want ...servertest.AuthAttempt) {
	t.Helper()
	if index >= len(seen) {
		t.Fatalf("no connection %d: %s", index+1, servertest.Describe(seen))
	}
	got := seen[index].Auths
	if len(got) != len(want) {
		t.Fatalf("connection %d: want %d AUTH frame(s): %s", index+1, len(want), servertest.Describe(seen))
	}
	for position := range want {
		if got[position] != want[position] {
			t.Fatalf("connection %d, AUTH %d: got %+v, want %+v: %s", index+1, position+1, got[position], want[position], servertest.Describe(seen))
		}
	}
}

// exchangeAttempt is a login exchange run to its proof, answered answer.
func exchangeAttempt(answer hoarddbwire.Opcode, reason hoarddbwire.AuthFailReason) servertest.AuthAttempt {
	return servertest.AuthAttempt{Method: "exchange", OnFreshConnection: true, Proofs: 1, Answer: answer, Reason: reason}
}

// requireRefusedLogin checks a Dial was refused in the server's own words.
func requireRefusedLogin(t *testing.T, err error, wants ...string) {
	t.Helper()
	if err == nil {
		t.Fatal("Dial connected; want the login refused")
	}
	for _, want := range wants {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("the error must contain %q: %v", want, err)
		}
	}
}

// A wrong password is CREDENTIALS, the driver closes the connection whose one
// password attempt it spent, and the next attempt is a new connection, so the
// server never answers ALREADY_AUTHED.
func TestWrongPasswordIsCredentialsAndRedials(t *testing.T) {
	fixture := startAuthServer(t, nil)
	ctx := authContext(t)

	_, err := fixture.dial(ctx, fixture.server.User, "not-the-password", 1)
	requireRefusedLogin(t, err, "invalid username or password")
	if strings.Contains(err.Error(), "not-the-password") {
		t.Fatalf("the password appeared in the error: %v", err)
	}
	if closedBy := fixture.proxy.AwaitClosed(t, 0, 5*time.Second).ClosedBy; closedBy != "driver" {
		t.Errorf("the refused connection was closed by %q; the driver must close it itself", closedBy)
	}

	client, err := fixture.dial(ctx, fixture.server.User, fixture.server.Password, 1)
	if err != nil {
		t.Fatalf("the next attempt, with the right password: %v", err)
	}
	defer func() { _ = client.Close() }()

	seen := fixture.proxy.Connections()
	if len(seen) != 2 {
		t.Fatalf("want one connection per attempt: %s", servertest.Describe(seen))
	}
	requireAttempts(t, seen, 0, exchangeAttempt(hoarddbwire.OpAuthFail, hoarddbwire.AuthFailCredentials))
	requireAttempts(t, seen, 1, exchangeAttempt(hoarddbwire.OpAuthOK, 0))
	if most := servertest.ExchangesPerConnection(seen); most != 1 {
		t.Fatalf("a connection carried %d login exchanges: %s", most, servertest.Describe(seen))
	}
}

// RATE_LIMITED is not a credential failure, and a driver does not retry it
// (handbook/auth.md sections 1 and 4).
func TestRateLimitedIsNotRetried(t *testing.T) {
	const maxFails = 3
	fixture := startAuthServer(t, map[string]string{"HOARDDB_TCP_AUTH_MAX_FAILS": fmt.Sprint(maxFails)})
	ctx := authContext(t)

	for attempt := 1; attempt <= maxFails; attempt++ {
		_, err := fixture.dial(ctx, fixture.server.User, "not-the-password", 1)
		requireRefusedLogin(t, err, "invalid username or password")
	}

	_, err := fixture.dial(ctx, fixture.server.User, fixture.server.Password, 1)
	requireRefusedLogin(t, err, "too many failed logins from this address")

	seen := fixture.proxy.Connections()
	if len(seen) != maxFails+1 {
		t.Fatalf("want %d refused logins and exactly one attempt after them: %s", maxFails, servertest.Describe(seen))
	}
	// The limiter refuses the opening AUTH, before any challenge: no proof is
	// sent on that connection.
	requireAttempts(t, seen, maxFails, servertest.AuthAttempt{Method: "exchange", OnFreshConnection: true,
		Answer: hoarddbwire.OpAuthFail, Reason: hoarddbwire.AuthFailRateLimited})
}

// When a user is dropped the server closes the user's connections (handbook/wire.md
// section 8). The next call dials; the server challenges the unknown name with
// a salt that is not the one the client's keys were derived from, so the
// driver sends no proof and the call fails.
func TestDroppedUserLosesItsConnections(t *testing.T) {
	const poolSize = 2
	fixture := startAuthServer(t, nil)
	ctx := authContext(t)

	// The root client goes straight to the server, so the proxy sees only the
	// created user's connections.
	root, err := ring.Dial(ctx, ring.Options{Addr: fixture.server.Address, User: fixture.server.User,
		Password: fixture.server.Password, Fingerprint: fixture.server.Fingerprint, PoolSize: 1})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = root.Close() }()
	if _, err := root.CreateDatabase(ctx, "app", 0); err != nil {
		t.Fatalf("CreateDatabase app: %v", err)
	}
	users, err := root.ShowUsers(ctx)
	if err != nil {
		t.Fatal(err)
	}
	const name, password = "ada", "ada-password-9d2e41"
	if _, err := root.CreateUser(ctx, name, password, []ring.UserGrant{{Role: "reader", DB: "app"}}, users.DropSeq); err != nil {
		t.Fatalf("CreateUser %s: %v", name, err)
	}
	client, err := fixture.dial(ctx, name, password, poolSize)
	if err != nil {
		t.Fatalf("connecting as the created user: %v", err)
	}
	defer func() { _ = client.Close() }()
	read := func() error {
		_, err := client.DescribeDatabase(ctx, "app", ring.PageRequest{})
		return err
	}

	// Several calls at once, so the pool opens more than one connection for the
	// drop to close.
	var group sync.WaitGroup
	var reads atomic.Int32
	for range 2 * poolSize {
		group.Add(1)
		go func() {
			defer group.Done()
			if read() == nil {
				reads.Add(1)
			}
		}()
	}
	group.Wait()
	if int(reads.Load()) != 2*poolSize {
		t.Fatalf("%d of %d reads by the created user succeeded", reads.Load(), 2*poolSize)
	}
	open := fixture.proxy.Connections()
	if len(open) == 0 {
		t.Fatal("the created user's client opened no connection")
	}

	if _, err := root.DropUser(ctx, name, nil); err != nil {
		t.Fatalf("DropUser %s: %v", name, err)
	}

	for index := range open {
		if closedBy := fixture.proxy.AwaitClosed(t, index, 10*time.Second).ClosedBy; closedBy != "server" {
			t.Errorf("connection %d was closed by %q; the server must close a dropped user's connections", index+1, closedBy)
		}
	}

	// The proxy can see a connection close before the driver has read its end,
	// so the first call may be the one that finds it closed. Every call fails,
	// and one of them dials.
	var seen []servertest.Connection
	for deadline := time.Now().Add(10 * time.Second); ; time.Sleep(100 * time.Millisecond) {
		err := read()
		if err == nil {
			t.Fatal("a call after the drop succeeded; want the dropped user refused")
		}
		if errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("a call after the drop ran to its deadline: %v; want a refusal", err)
		}
		if seen = fixture.proxy.Connections(); len(seen) > len(open) {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("no call in 10 s after the drop dialled (the last one: %v): %s", err, servertest.Describe(seen))
		}
	}
	for _, connection := range seen[len(open):] {
		for _, attempt := range connection.Auths {
			if attempt.Proofs != 0 {
				t.Fatalf("a proof was sent to a salt the client's keys do not fit: %s", servertest.Describe(seen))
			}
		}
	}
}

// When every pooled connection is gone at once, a pool opening eight
// connections for 64 callers runs one exchange on each new connection, from
// the keys the first login derived: every exchange is answered AUTH_OK and no
// connection carries a second one (handbook/auth.md section 3).
func TestEveryRedialRunsOneExchange(t *testing.T) {
	const poolSize, callers, readsEach = 8, 64, 5
	fixture := startAuthServer(t, nil)
	ctx := authContext(t)
	client, err := fixture.dial(ctx, fixture.server.User, fixture.server.Password, poolSize)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = client.Close() }()
	fixture.proxy.DropAll()
	before := len(fixture.proxy.Connections())

	var group sync.WaitGroup
	var failed atomic.Int32
	for range callers {
		group.Add(1)
		go func() {
			defer group.Done()
			for range readsEach {
				if _, err := client.ShowDatabases(ctx, ring.PageRequest{}); err != nil {
					failed.Add(1)
				}
			}
		}()
	}
	group.Wait()
	if failed.Load() != 0 {
		t.Errorf("%d reads failed after the drop", failed.Load())
	}

	after := fixture.proxy.Connections()[before:]
	if len(after) == 0 || len(after) > poolSize {
		t.Fatalf("%d connections after the drop, want 1 to %d: %s", len(after), poolSize, servertest.Describe(after))
	}
	for index := range after {
		requireAttempts(t, after, index, exchangeAttempt(hoarddbwire.OpAuthOK, 0))
	}
}
