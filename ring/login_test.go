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

// The login exchange as package ring speaks it (GAP-50 spec sections 4 and 6.1, section 17 items
// 2 and 3). The fakes run the server half from internal/fakelogin, which is written from the spec
// and not from the driver's client half, so a fake that logs a Client in is a second reading.

import (
	"bytes"
	"context"
	"encoding/base64"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-bson/bson"

	"github.com/hoarddb/hoarddb-go/hoarddbwire"
	"github.com/hoarddb/hoarddb-go/internal/fakelogin"
)

// countDerivations makes every Login this package makes until the test ends count its Argon2id
// derivations into the returned counter.
func countDerivations(t *testing.T) *atomic.Int32 {
	t.Helper()
	var runs atomic.Int32
	loginOnDerive = func() { runs.Add(1) }
	t.Cleanup(func() { loginOnDerive = nil })
	return &runs
}

// connections is how many connections the fake has accepted.
func (s *fakeServer) connections() int {
	s.connsLock.Lock()
	defer s.connsLock.Unlock()
	return len(s.conns)
}

// TestDialLogsInWithTheExchangeAndSendsNoPassword: the opening AUTH is a scram-argon2id
// client-first naming the user, and no frame the server reads carries the password.
func TestDialLogsInWithTheExchangeAndSendsNoPassword(t *testing.T) {
	var opening hoarddbwire.Frame
	var lock sync.Mutex
	server := pingServer(t)
	server.onAuth = func(frame hoarddbwire.Frame) {
		lock.Lock()
		opening = frame
		lock.Unlock()
	}
	client := dialFake(t, server)
	if _, err := ping(t, client, "after the login"); err != nil {
		t.Fatal(err)
	}
	lock.Lock()
	defer lock.Unlock()
	var request hoarddbwire.AuthExchangeRequest
	if err := bson.Unmarshal(opening.Payload, &request); err != nil {
		t.Fatal(err)
	}
	if request.Mechanism != "scram-argon2id" || !strings.HasPrefix(request.Message, "n,,n=root,r=") {
		t.Fatalf("the opening AUTH is %+v, want a scram-argon2id client-first for root", request)
	}
	if bytes.Contains(opening.Payload, []byte(fakePassword)) || bytes.Contains(opening.Payload, []byte("password")) {
		t.Fatal("the opening AUTH carries the password or a password member")
	}
	if client.opts.Password != "" {
		t.Fatal("the Client keeps the password in its options after the login; it must keep only the Login's keys")
	}
}

// TestALoginDerivesOncePerProcess: one Login shared by Clients of three members, each with a pool
// of eight under load, derives the account's keys once (M17).
func TestALoginDerivesOncePerProcess(t *testing.T) {
	derivations := countDerivations(t)
	login := NewLogin("root", fakePassword)
	var running sync.WaitGroup
	failures := make(chan error, 3*16)
	for range 3 {
		server := slowPingServer(t, time.Millisecond)
		opts := server.options()
		opts.User, opts.Password, opts.Login, opts.PoolSize = "", "", login, 8
		client := dialWith(t, opts)
		for range 16 {
			running.Add(1)
			go func() {
				defer running.Done()
				for range 20 {
					if _, err := client.call(testContext(t), hoarddbwire.OpRingAdmin, client.NextRequestID(), []byte("ping")); err != nil {
						failures <- err
						return
					}
				}
			}()
		}
	}
	running.Wait()
	close(failures)
	for err := range failures {
		t.Fatal(err)
	}
	if got := derivations.Load(); got != 1 {
		t.Fatalf("%d derivations for three Clients of one Login, want 1", got)
	}
}

// TestLoginAndPasswordTogetherAreRefused: a Login carries its own password, so Options that set
// both are refused before anything is dialled.
func TestLoginAndPasswordTogetherAreRefused(t *testing.T) {
	server := pingServer(t)
	opts := server.options()
	opts.Login = NewLogin("root", fakePassword)
	_, err := Dial(testContext(t), opts)
	if err == nil || !strings.Contains(err.Error(), "Options.Login") || !strings.Contains(err.Error(), "Options.Password") {
		t.Fatalf("Dial with both Login and Password: %v, want a refusal naming both", err)
	}
	if server.connections() != 0 {
		t.Fatal("Dial connected before refusing its options")
	}
	opts.Password, opts.User = "", "someone-else"
	if _, err := Dial(testContext(t), opts); err == nil || !strings.Contains(err.Error(), "someone-else") {
		t.Fatalf("Dial with a User other than the Login's: %v, want a refusal naming it", err)
	}
}

// TestAForgedServerFinalEndsTheLogin: an AUTH_OK whose server_final does not check ends the Login
// (M6): the Dial fails with ErrServerProofFailed, and a later Dial with the same Login fails the
// same way without connecting.
func TestAForgedServerFinalEndsTheLogin(t *testing.T) {
	server := pingServer(t)
	server.authOK = func(response *hoarddbwire.AuthResponse) {
		response.ServerFinal = "v=" + base64.StdEncoding.EncodeToString(make([]byte, 32))
	}
	opts := server.options()
	login := NewLogin("root", fakePassword)
	opts.User, opts.Password, opts.Login = "", "", login
	_, err := Dial(testContext(t), opts)
	if !errors.Is(err, ErrServerProofFailed) || !strings.Contains(err.Error(), "could not prove") {
		t.Fatalf("Dial against a forged server_final: %v, want ErrServerProofFailed", err)
	}
	before := server.connections()
	if _, err := Dial(testContext(t), opts); !errors.Is(err, ErrServerProofFailed) {
		t.Fatalf("a second Dial with the ended Login: %v, want ErrServerProofFailed", err)
	}
	if server.connections() != before {
		t.Fatal("a Dial with an ended Login connected; it must return the Login's error without a round trip")
	}
}

// TestAnAuthOKWithoutServerFinalEndsTheLogin: an AUTH_OK that proves nothing is not adopted (M7).
func TestAnAuthOKWithoutServerFinalEndsTheLogin(t *testing.T) {
	server := pingServer(t)
	server.authOK = func(response *hoarddbwire.AuthResponse) { response.ServerFinal = "" }
	_, err := Dial(testContext(t), server.options())
	if !errors.Is(err, ErrServerProofFailed) || !strings.Contains(err.Error(), "server_final") {
		t.Fatalf("Dial against an AUTH_OK without server_final: %v, want ErrServerProofFailed naming server_final", err)
	}
}

// TestARefusedLoginIsNotSentAgain: a CREDENTIALS refusal ends the Login; the next Dial with it
// returns the refusal without connecting, so a pool of 64 costs one refused proof, not 64.
func TestARefusedLoginIsNotSentAgain(t *testing.T) {
	server := pingServer(t)
	server.authFails = true
	opts := server.options()
	login := NewLogin("root", fakePassword)
	opts.User, opts.Password, opts.Login = "", "", login
	if _, err := Dial(testContext(t), opts); err == nil || !strings.Contains(err.Error(), "invalid username or password") {
		t.Fatalf("Dial against CREDENTIALS: %v, want the server's sentence", err)
	}
	before := server.connections()
	for range 3 {
		if _, err := Dial(testContext(t), opts); err == nil || !strings.Contains(err.Error(), "invalid username or password") {
			t.Fatalf("a Dial with the ended Login: %v", err)
		}
	}
	if server.connections() != before {
		t.Fatalf("%d connections after the Login ended, want %d", server.connections(), before)
	}
}

// TestARetiredReasonReadsAsUnknown: reasons 2 to 4 were the token refusals; a driver reads them as
// a reason it does not know, never as a token or credential failure.
func TestARetiredReasonReadsAsUnknown(t *testing.T) {
	server := pingServer(t)
	server.refuseAuth = func(conn *fakeConn, frame hoarddbwire.Frame) bool {
		conn.authFail(frame, 3, "an old refusal")
		return true
	}
	_, err := Dial(testContext(t), server.options())
	if err == nil || !strings.Contains(err.Error(), "UNKNOWN(3)") || strings.Contains(strings.ToLower(err.Error()), "token") {
		t.Fatalf("Dial against reason 3: %v, want UNKNOWN(3) and no word of tokens", err)
	}
}

// TestALaggingNodeFailsOneDialThenThePasswordChangedEndsTheLogin: a node that challenges with a
// salt other than the one the keys were derived at fails that dial only; the same salt from a
// second node ends the Login with ErrPasswordChanged, and no dial derives again (M27, spec 6.1).
func TestALaggingNodeFailsOneDialThenThePasswordChangedEndsTheLogin(t *testing.T) {
	derivations := countDerivations(t)
	login := NewLogin("root", fakePassword)
	current := pingServer(t)
	lagging, alsoLagging := pingServer(t), pingServer(t)
	other := fakelogin.ForSalt("root", fakePassword, []byte("another-salt-of-sixteen"))
	lagging.account, alsoLagging.account = other, other
	dial := func(server *fakeServer) error {
		opts := server.options()
		opts.User, opts.Password, opts.Login = "", "", login
		client, err := Dial(testContext(t), opts)
		if err == nil {
			closeAtCleanup(t, client)
		}
		return err
	}
	if err := dial(current); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		err := dial(lagging)
		if err == nil || errors.Is(err, ErrPasswordChanged) || !strings.Contains(err.Error(), "may not have applied") {
			t.Fatalf("a dial to a node with another salt, within the grace: %v, want one failed dial naming the lag", err)
		}
	}
	if err := dial(alsoLagging); !errors.Is(err, ErrPasswordChanged) ||
		!strings.Contains(err.Error(), `the password for user "root" changed; reconnect with the new password`) {
		t.Fatalf("the same salt from a second node: %v, want ErrPasswordChanged", err)
	}
	before := current.connections()
	if err := dial(current); !errors.Is(err, ErrPasswordChanged) {
		t.Fatalf("a dial after the Login ended: %v, want ErrPasswordChanged", err)
	}
	if current.connections() != before {
		t.Fatal("a dial after the Login ended connected")
	}
	if got := derivations.Load(); got != 1 {
		t.Fatalf("%d derivations, want 1: a foreign salt must never derive again", got)
	}
}

// notAuthenticatedPayload is the transport refusal a node answers a request with once the
// connection's login was revoked (the account was dropped, disabled or given a new password).
func notAuthenticatedPayload(t *testing.T) []byte {
	t.Helper()
	payload, err := bson.Marshal(bson.D{{Key: "code", Value: int32(0x0C)},
		{Key: "message", Value: "this connection's login is no longer valid: the account was dropped, disabled or given a new password; connect and log in again"}})
	if err != nil {
		t.Fatal(err)
	}
	return payload
}

// TestNotAuthenticatedRedialsWithAFreshExchangeAndResendsOnce: a pooled connection whose login the
// server revoked is discarded, a new one logs in with a fresh exchange from the kept keys, and the
// call is sent again once under its own request id (spec section 17 item 3).
func TestNotAuthenticatedRedialsWithAFreshExchangeAndResendsOnce(t *testing.T) {
	derivations := countDerivations(t)
	var logins, sends atomic.Int32
	var ids sync.Map
	server := startFakeServer(t, func(conn *fakeConn, frame hoarddbwire.Frame) {
		ids.Store(sends.Add(1), frame.ID)
		if sends.Load() == 1 {
			conn.send(hoarddbwire.Frame{Op: hoarddbwire.OpError, ID: frame.ID, Payload: notAuthenticatedPayload(t)})
			_ = conn.raw.Close()
			return
		}
		conn.reply(frame, []byte("ok"))
	})
	server.onAuth = func(hoarddbwire.Frame) { logins.Add(1) }
	client := dialFake(t, server)
	answer, err := ping(t, client, "read")
	if err != nil || string(answer) != "ok" {
		t.Fatalf("the call after NOT_AUTHENTICATED: %q, %v; want it answered on a new connection", answer, err)
	}
	if logins.Load() != 2 || sends.Load() != 2 {
		t.Fatalf("%d logins and %d sends, want 2 and 2", logins.Load(), sends.Load())
	}
	first, _ := ids.Load(int32(1))
	second, _ := ids.Load(int32(2))
	if first != second {
		t.Fatal("the resend went out under another request id")
	}
	if derivations.Load() != 1 {
		t.Fatalf("%d derivations, want 1: the redial logs in with the kept keys", derivations.Load())
	}
}

// TestASecondNotAuthenticatedIsReturned: the resend is made once; a second NOT_AUTHENTICATED
// reaches the caller with the server's sentence.
func TestASecondNotAuthenticatedIsReturned(t *testing.T) {
	var sends atomic.Int32
	server := startFakeServer(t, func(conn *fakeConn, frame hoarddbwire.Frame) {
		sends.Add(1)
		conn.send(hoarddbwire.Frame{Op: hoarddbwire.OpError, ID: frame.ID, Payload: notAuthenticatedPayload(t)})
		_ = conn.raw.Close()
	})
	client := dialFake(t, server)
	_, err := ping(t, client, "read")
	if err == nil || !strings.Contains(err.Error(), "no longer valid") {
		t.Fatalf("two NOT_AUTHENTICATED answers: %v, want the server's sentence", err)
	}
	if sends.Load() != 2 {
		t.Fatalf("%d sends, want 2: one resend and no more", sends.Load())
	}
}

// TestAnEndedLoginStopsEveryPoolOfTheClient: once a redial finds the Login ended, every call of
// the Client fails at once with that error and nothing dials.
func TestAnEndedLoginStopsEveryPoolOfTheClient(t *testing.T) {
	var logins atomic.Int32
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
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	for range 3 {
		if _, err := client.call(ctx, hoarddbwire.OpRingAdmin, client.NextRequestID(), []byte("again")); err == nil ||
			!strings.Contains(err.Error(), "invalid username or password") {
			t.Fatalf("a call after the refused redial: %v", err)
		}
	}
	if logins.Load() != 2 {
		t.Fatalf("%d logins, want 2", logins.Load())
	}
}
