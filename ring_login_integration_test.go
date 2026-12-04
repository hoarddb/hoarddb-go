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

// The login exchange of package ring against a real node in ring mode, the one
// HOARDDB_SERVER_BIN names (GAP-50 spec sections 4, 6.1 and 17 items 2 and 3).

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-go/hoarddbwire"
	"github.com/hoarddb/hoarddb-go/internal/servertest"
	"github.com/hoarddb/hoarddb-go/ring"
)

// startRingNode is a one-node cluster: the ring layout, the only one served.
func startRingNode(t *testing.T, id string) *servertest.Server {
	t.Helper()
	return servertest.Start(t, servertest.Options{Env: map[string]string{"HOARDDB_CLUSTER_ENABLED": "1", "HOARDDB_NODE_ID": id}})
}

func dialRingWith(ctx context.Context, server *servertest.Server, login *ring.Login, poolSize int) (*ring.Client, error) {
	return ring.Dial(ctx, ring.Options{Addr: server.Address, Login: login, Fingerprint: server.Fingerprint, PoolSize: poolSize})
}

// TestRingLoginSharesOneLoginAcrossPoolsOfARealNode: two Clients of one Login, eight connections
// each under 64 concurrent calls, all log in with the exchange; a wrong password is refused by
// the server's sentence and ends its Login, so a second Dial with it makes no round trip.
func TestRingLoginSharesOneLoginAcrossPoolsOfARealNode(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	server := startRingNode(t, "login-pool")
	login := ring.NewLogin(server.User, server.Password)
	var clients []*ring.Client
	for range 2 {
		client, err := dialRingWith(ctx, server, login, 8)
		if err != nil {
			t.Fatalf("Dial with a shared Login: %v", err)
		}
		t.Cleanup(func() { _ = client.Close() })
		clients = append(clients, client)
	}
	var running sync.WaitGroup
	failures := make(chan error, 64)
	for i := range 64 {
		running.Add(1)
		go func() {
			defer running.Done()
			for range 5 {
				if _, err := clients[i%2].ShowDatabases(ctx, ring.PageRequest{}); err != nil {
					failures <- err
					return
				}
			}
		}()
	}
	running.Wait()
	close(failures)
	for err := range failures {
		t.Fatalf("a call on a pool of the shared Login: %v", err)
	}

	wrong := ring.NewLogin(server.User, "not-the-password")
	_, err := dialRingWith(ctx, server, wrong, 1)
	if err == nil || !strings.Contains(err.Error(), "invalid username or password") {
		t.Fatalf("Dial with a wrong password: %v; want the server's CREDENTIALS sentence", err)
	}
	started := time.Now()
	if _, err := dialRingWith(ctx, server, wrong, 1); err == nil || !strings.Contains(err.Error(), "not sent again") {
		t.Fatalf("a second Dial with the refused Login: %v; want the refusal, not sent again", err)
	}
	if took := time.Since(started); took > 50*time.Millisecond {
		t.Fatalf("the second Dial with a refused Login took %v; it must return without a round trip", took)
	}
}

// TestRingLoginOfACreatedUserSurvivesARevocationAndEndsAtAPasswordChange: a user the driver
// creates (StoredKey and ServerKey, never the password) logs in; disabling and enabling it revokes
// its connections, and its next call is sent once more on a connection that logs in afresh
// (section 17 item 3); a new password ends its Login with ErrPasswordChanged within the 5 s grace,
// without deriving again, and a Login with the new password works.
func TestRingLoginOfACreatedUserSurvivesARevocationAndEndsAtAPasswordChange(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	server := startRingNode(t, "login-user")
	root, err := dialRingWith(ctx, server, ring.NewLogin(server.User, server.Password), 1)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = root.Close() })
	if _, err := root.CreateDatabase(ctx, "app", 0); err != nil {
		t.Fatalf("CreateDatabase app: %v", err)
	}
	users, err := root.ShowUsers(ctx)
	if err != nil {
		t.Fatal(err)
	}
	const first, second = "ada-first-password", "ada-second-password"
	if _, err := root.CreateUser(ctx, "ada", first, []ring.UserGrant{{Role: "reader", DB: "app"}}, users.DropSeq); err != nil {
		t.Fatalf("CreateUser with the two keys: %v", err)
	}
	ada, err := dialRingWith(ctx, server, ring.NewLogin("ada", first), 2)
	if err != nil {
		t.Fatalf("ada logs in: %v", err)
	}
	t.Cleanup(func() { _ = ada.Close() })
	read := func() error {
		_, err := ada.DescribeDatabase(ctx, "app", ring.PageRequest{})
		return err
	}
	if err := read(); err != nil {
		t.Fatalf("ada reads app: %v", err)
	}

	disabled, enabled := false, true
	if _, err := root.AlterUser(ctx, "ada", ring.UserChange{Enabled: &disabled}); err != nil {
		t.Fatal(err)
	}
	if _, err := root.AlterUser(ctx, "ada", ring.UserChange{Enabled: &enabled}); err != nil {
		t.Fatal(err)
	}
	if err := read(); err != nil {
		t.Fatalf("ada's read after her login was revoked and the account enabled again: %v; want it sent once more on a new connection", err)
	}

	newPassword := second
	if _, err := root.AlterUser(ctx, "ada", ring.UserChange{Password: &newPassword}); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(15 * time.Second)
	for {
		err := read()
		if errors.Is(err, ring.ErrPasswordChanged) {
			if !strings.Contains(err.Error(), `the password for user "ada" changed`) {
				t.Fatalf("ErrPasswordChanged reads %q; want it to name ada", err)
			}
			break
		}
		if err == nil {
			// A connection opened before the change answers until the server revokes it.
			time.Sleep(100 * time.Millisecond)
		}
		if time.Now().After(deadline) {
			t.Fatalf("ada's calls 15 s after her password changed: %v; want ErrPasswordChanged", err)
		}
		time.Sleep(200 * time.Millisecond)
	}
	fresh, err := dialRingWith(ctx, server, ring.NewLogin("ada", second), 1)
	if err != nil {
		t.Fatalf("a Login with the new password: %v", err)
	}
	_ = fresh.Close()
}

// TestRingCallAfterNotAuthenticatedIsResentOnce: a node refuses a request NOT_AUTHENTICATED (its
// connection's login was revoked); the driver discards that connection, logs in on a new one with
// a fresh exchange from the keys it holds, and sends the request once more, whose own answer the
// caller gets (spec section 17 item 3, review F9). The server closes a revoked session at once,
// so the refusal is reached on a real node only in a race; the proxy forces it.
func TestRingCallAfterNotAuthenticatedIsResentOnce(t *testing.T) {
	server := startRingNode(t, "not-authenticated")
	proxy := servertest.StartProxy(t, server)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	client, err := ring.Dial(ctx, ring.Options{Addr: proxy.Address, User: server.User, Password: server.Password,
		Fingerprint: proxy.Fingerprint, PoolSize: 1})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = client.Close() }()
	proxy.RefuseNextRequestUnauthenticated()

	if _, err := client.ShowDatabases(ctx, ring.PageRequest{}); err != nil {
		t.Fatalf("ShowDatabases after NOT_AUTHENTICATED: %v; want the resent request's own answer", err)
	}
	exchanges := proxy.Exchanges()
	if len(exchanges) != 2 || hoarddbwire.DecodeError(exchanges[0].Response.Payload).Code != hoarddbwire.CodeNotAuthenticated {
		t.Fatalf("want the request refused NOT_AUTHENTICATED, then sent once more: %d exchanges", len(exchanges))
	}
	if exchanges[0].Request.ID != exchanges[1].Request.ID {
		t.Fatal("the resend went out under another request id")
	}
	seen := proxy.Connections()
	if len(seen) != 2 || servertest.ExchangesPerConnection(seen) != 1 || seen[1].Auths[0].Answer != hoarddbwire.OpAuthOK {
		t.Fatalf("want the refused connection and a new one with its own exchange: %s", servertest.Describe(seen))
	}
	if closedBy := proxy.AwaitClosed(t, 0, 5*time.Second).ClosedBy; closedBy != "driver" {
		t.Errorf("the refused connection was closed by %q; the driver must discard it", closedBy)
	}
}
