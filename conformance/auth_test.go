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

	hoarddb "github.com/hoarddb/hoarddb-go"
	"github.com/hoarddb/hoarddb-go/hoarddbwire"
	"github.com/hoarddb/hoarddb-go/internal/servertest"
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

// uri is a connection string through the proxy with the given password.
func (fixture authFixture) uri(password string) string {
	return fmt.Sprintf("hoarddb://%s:%s@%s/?fingerprint=%s", fixture.server.User, password, fixture.proxy.Address, fixture.proxy.Fingerprint)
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

func requireAuthFailure(t *testing.T, err error, reason hoarddb.AuthReason, wants ...string) {
	t.Helper()
	var failure *hoarddb.Error
	if !errors.Is(err, hoarddb.ErrAuthFailed) || !errors.As(err, &failure) || failure.Reason != reason {
		t.Fatalf("err = %v; want ErrAuthFailed with reason %v", err, reason)
	}
	for _, want := range wants {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("the error must contain %q: %v", want, err)
		}
	}
}

// A wrong password is CREDENTIALS, the driver closes the connection whose one
// password attempt it spent, and the next attempt is a new connection, so the
// server never answers ALREADY_AUTHED (failure 6 of handbook/build-go.md).
func TestWrongPasswordIsCredentialsAndRedials(t *testing.T) {
	fixture := startAuthServer(t, nil)
	ctx := authContext(t)

	_, err := hoarddb.Connect(ctx, fixture.uri("not-the-password"))
	requireAuthFailure(t, err, hoarddb.AuthReasonCredentials,
		"invalid username or password", `"admin"`, "does not retry")
	if strings.Contains(err.Error(), "not-the-password") {
		t.Fatalf("the password appeared in the error: %v", err)
	}
	if closedBy := fixture.proxy.AwaitClosed(t, 0, 5*time.Second).ClosedBy; closedBy != "driver" {
		t.Errorf("the refused connection was closed by %q; the driver must close it itself", closedBy)
	}

	client, err := hoarddb.Connect(ctx, fixture.uri(fixture.server.Password))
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

// RATE_LIMITED is not a credential failure, and a driver neither retries it nor
// tries the next host with it (handbook/auth.md sections 1 and 4).
func TestRateLimitedIsNotRetried(t *testing.T) {
	const maxFails = 3
	fixture := startAuthServer(t, map[string]string{"HOARDDB_TCP_AUTH_MAX_FAILS": fmt.Sprint(maxFails)})
	second := servertest.StartProxy(t, fixture.server)
	ctx := authContext(t)

	for attempt := 1; attempt <= maxFails; attempt++ {
		_, err := hoarddb.Connect(ctx, fixture.uri("not-the-password"))
		requireAuthFailure(t, err, hoarddb.AuthReasonCredentials)
	}

	// Two hosts: the second is the same server through another proxy, so a
	// driver that tried the next host would show up there.
	twoHosts := fmt.Sprintf("hoarddb://%s:%s@%s,%s/?fingerprint=%s&fingerprint=%s", fixture.server.User, fixture.server.Password,
		fixture.proxy.Address, second.Address, fixture.proxy.Fingerprint, second.Fingerprint)
	_, err := hoarddb.Connect(ctx, twoHosts)
	requireAuthFailure(t, err, hoarddb.AuthReasonRateLimited, "RATE_LIMITED", "too many failed logins from this address")

	seen := fixture.proxy.Connections()
	if len(seen) != maxFails+1 {
		t.Fatalf("want %d refused logins and exactly one attempt after them: %s", maxFails, servertest.Describe(seen))
	}
	// The limiter refuses the opening AUTH, before any challenge: no proof is
	// sent on that connection.
	requireAttempts(t, seen, maxFails, servertest.AuthAttempt{Method: "exchange", OnFreshConnection: true,
		Answer: hoarddbwire.OpAuthFail, Reason: hoarddbwire.AuthFailRateLimited})
	if other := second.Connections(); len(other) != 0 {
		t.Fatalf("RATE_LIMITED was retried on the next host: %s", servertest.Describe(other))
	}
}

// When a user is dropped the server closes the user's connections (handbook/wire.md
// section 8). The next call dials; the server challenges the unknown name with
// a salt that is not the one the client's keys were derived from, so the
// driver sends no proof (spec section 6.1) and the call fails.
func TestDroppedUserLosesItsConnections(t *testing.T) {
	const poolSize = 2
	fixture := startAuthServer(t, nil)
	ctx := authContext(t)

	// The driver has no user administration, so the hoarddb CLI creates the
	// second user and, below, drops it (servertest.CreateUser). The test is the
	// driver's behaviour afterwards.
	const name, password = "ada", "ada-password-9d2e41"
	fixture.server.CreateUser(t, name, password, "reader@app")
	uri := fmt.Sprintf("hoarddb://%s:%s@%s/?fingerprint=%s", name, password, fixture.proxy.Address, fixture.proxy.Fingerprint)
	client, err := hoarddb.Connect(ctx, uri, hoarddb.WithPoolSize(poolSize))
	if err != nil {
		t.Fatalf("connecting as the created user: %v", err)
	}
	defer func() { _ = client.Close() }()

	// Hold both pooled connections at once, so the drop has two to close.
	var group sync.WaitGroup
	var pings atomic.Int32
	for range 2 * poolSize {
		group.Add(1)
		go func() {
			defer group.Done()
			if client.Ping(ctx) == nil {
				pings.Add(1)
			}
		}()
	}
	group.Wait()
	if int(pings.Load()) != 2*poolSize {
		t.Fatalf("%d of %d pings by the created user succeeded", pings.Load(), 2*poolSize)
	}
	open := fixture.proxy.Connections()
	if len(open) == 0 {
		t.Fatal("the created user's client opened no connection")
	}

	fixture.server.DropUser(t, name)

	for index := range open {
		if closedBy := fixture.proxy.AwaitClosed(t, index, 10*time.Second).ClosedBy; closedBy != "server" {
			t.Errorf("connection %d was closed by %q; the server must close a dropped user's connections", index+1, closedBy)
		}
	}

	err = client.Ping(ctx)
	if !errors.Is(err, hoarddb.ErrUnavailable) && !errors.Is(err, hoarddb.ErrPasswordChanged) {
		t.Fatalf("a call after the drop: err = %v; want the foreign salt reported (UNAVAILABLE or PASSWORD_CHANGED)", err)
	}
	seen := fixture.proxy.Connections()
	if len(seen) == len(open) {
		t.Fatalf("the call after the drop dialled nothing: %s", servertest.Describe(seen))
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
	const poolSize, callers, pingsEach = 8, 64, 5
	fixture := startAuthServer(t, nil)
	ctx := authContext(t)
	client, err := hoarddb.Connect(ctx, fixture.uri(fixture.server.Password), hoarddb.WithPoolSize(poolSize))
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
			for range pingsEach {
				if client.Ping(ctx) != nil {
					failed.Add(1)
				}
			}
		}()
	}
	group.Wait()
	if failed.Load() != 0 {
		t.Errorf("%d pings failed after the drop", failed.Load())
	}

	after := fixture.proxy.Connections()[before:]
	if len(after) == 0 || len(after) > poolSize {
		t.Fatalf("%d connections after the drop, want 1 to %d: %s", len(after), poolSize, servertest.Describe(after))
	}
	for index := range after {
		requireAttempts(t, after, index, exchangeAttempt(hoarddbwire.OpAuthOK, 0))
	}
}
