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

package auth

import (
	"context"
	"errors"
	"fmt"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-go/hoarddbwire"
	"github.com/hoarddb/hoarddb-go/internal/codec"
)

const (
	testUser     = "ada"
	testPassword = "correct horse battery staple"
)

var epoch = time.Unix(1_800_000_000, 0)

// clock is a settable time source.
type clock struct{ now atomic.Int64 }

func newClock() *clock {
	c := &clock{}
	c.now.Store(epoch.UnixNano())
	return c
}
func (c *clock) Now() time.Time          { return time.Unix(0, c.now.Load()) }
func (c *clock) Advance(d time.Duration) { c.now.Add(int64(d)) }

func openOn(t *testing.T, login *Login, node *scramNode) (Info, error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	conn, greeting, err := login.Open(ctx, node.dial)
	if err == nil {
		if _, err := conn.Do(ctx, hoarddbwire.OpPing, nil, nil); err != nil {
			t.Errorf("the logged-in connection does not answer a PING: %v", err)
		}
		_ = conn.Close()
	}
	return greeting, err
}

func frameWith(t *testing.T, op hoarddbwire.Opcode, payload any) *hoarddbwire.Frame {
	t.Helper()
	encoded, err := codec.Marshal(payload)
	if err != nil {
		t.Fatal(err)
	}
	return &hoarddbwire.Frame{Op: op, Payload: encoded}
}

func authFailFrame(t *testing.T, reason hoarddbwire.AuthFailReason, message string) *hoarddbwire.Frame {
	t.Helper()
	return frameWith(t, hoarddbwire.OpAuthFail, map[string]any{"reason": int32(reason), "message": message})
}

func TestExchangeLogsInAndReportsTheServer(t *testing.T) {
	node := startScramNode(t, testUser, testPassword, saltOf(1))
	login, _ := newTestLogin(testUser, testPassword, nil)
	greeting, err := openOn(t, login, node)
	if err != nil {
		t.Fatal(err)
	}
	if greeting.ServerVersion != "fake-1.3" || greeting.ProtocolVersion != 1 || len(greeting.Capabilities) != 1 {
		t.Fatalf("greeting = %+v, want the AUTH_OK's fields", greeting)
	}
}

func TestUserWithCommaAndEqualsLogsIn(t *testing.T) {
	node := startScramNode(t, "ops,team=blue", testPassword, saltOf(1))
	login, _ := newTestLogin("ops,team=blue", testPassword, nil)
	if _, err := openOn(t, login, node); err != nil {
		t.Fatal(err)
	}
}

// TestSessionDerivesOncePerPool is M17: 64 connections to three nodes run one
// derivation between them. The derivation is held until every connection has
// its challenge, so all 64 meet a Login with no keys and wait for the one
// derivation.
func TestSessionDerivesOncePerPool(t *testing.T) {
	nodes := []*scramNode{
		startScramNode(t, testUser, testPassword, saltOf(1)),
		startScramNode(t, testUser, testPassword, saltOf(1)),
		startScramNode(t, testUser, testPassword, saltOf(1)),
	}
	login, counter := newTestLogin(testUser, testPassword, nil)
	login.derive = func(password, salt []byte, params Params) [keyLen]byte {
		deadline := time.Now().Add(5 * time.Second)
		for nodes[0].challenges.Load()+nodes[1].challenges.Load()+nodes[2].challenges.Load() < 64 && time.Now().Before(deadline) {
			time.Sleep(time.Millisecond)
		}
		return counter.derive(password, salt, params)
	}
	var group sync.WaitGroup
	failures := make(chan error, 64)
	for index := range 64 {
		group.Add(1)
		go func() {
			defer group.Done()
			if _, err := openOn(t, login, nodes[index%len(nodes)]); err != nil {
				failures <- err
			}
		}()
	}
	group.Wait()
	close(failures)
	for err := range failures {
		t.Error(err)
	}
	if runs := counter.runs.Load(); runs != 1 {
		t.Fatalf("64 connections to three nodes derived %d times, want once", runs)
	}
}

// TestSessionWipesPasswordAfterDerivation is M16: after the derivation the
// Login holds no password, and the bytes it held are zero.
func TestSessionWipesPasswordAfterDerivation(t *testing.T) {
	node := startScramNode(t, testUser, testPassword, saltOf(1))
	login, _ := newTestLogin(testUser, testPassword, nil)
	held := login.password
	if string(held) != testPassword {
		t.Fatalf("NewLogin holds %q, want a copy of the password", held)
	}
	if _, err := openOn(t, login, node); err != nil {
		t.Fatal(err)
	}
	login.mu.Lock()
	kept := login.password
	login.mu.Unlock()
	if kept != nil {
		t.Errorf("the Login still holds a password after deriving: %q", kept)
	}
	if strings.Trim(string(held), "\x00") != "" {
		t.Errorf("the password's bytes were not wiped: %q", held)
	}
	for _, rendered := range []string{fmt.Sprint(login), fmt.Sprintf("%+v", login), fmt.Sprintf("%#v", login),
		fmt.Sprint(LoginConfig{Username: testUser, Password: testPassword})} {
		if strings.Contains(rendered, testPassword) {
			t.Errorf("a formatted Login or LoginConfig shows the password: %s", rendered)
		}
	}
}

func TestEndedLoginWipesAPasswordNeverDerivedFrom(t *testing.T) {
	node := startScramNode(t, testUser, testPassword, saltOf(1))
	node.set(func(node *scramNode) {
		node.openingReply = authFailFrame(t, hoarddbwire.AuthFailProtocolMismatch, "server speaks protocol 2, client sent 1")
	})
	login, counter := newTestLogin(testUser, testPassword, nil)
	held := login.password
	if _, err := openOn(t, login, node); err == nil {
		t.Fatal("a PROTOCOL_MISMATCH logged in")
	}
	if login.password != nil || strings.Trim(string(held), "\x00") != "" || counter.runs.Load() != 0 {
		t.Fatalf("after an end before any derivation: password %q, held bytes %q, derivations %d; want nil, wiped, 0",
			login.password, held, counter.runs.Load())
	}
}

// TestForgedServerSignatureEndsSession is M6.
func TestForgedServerSignatureEndsSession(t *testing.T) {
	node := startScramNode(t, testUser, testPassword, saltOf(1))
	forged := "v=" + strings.Repeat("A", 43) + "="
	node.set(func(node *scramNode) {
		node.authOK = func(string) any {
			return hoarddbwire.AuthResponse{Success: true, ProtocolVersion: 1, ServerVersion: "fake-1.3", ServerFinal: forged}
		}
	})
	login, _ := newTestLogin(testUser, testPassword, nil)
	_, err := openOn(t, login, node)
	var proofFailed *ServerProofError
	if !errors.As(err, &proofFailed) {
		t.Fatalf("a forged server_final gave %v, want ServerProofError", err)
	}
	if !strings.Contains(err.Error(), "could not prove it holds the credential of user \"ada\"") {
		t.Errorf("text = %q", err)
	}
	requireEndedWithoutDial(t, login, node, err)
}

// TestAuthOKWithoutServerFinalEndsSession is M7.
func TestAuthOKWithoutServerFinalEndsSession(t *testing.T) {
	node := startScramNode(t, testUser, testPassword, saltOf(1))
	node.set(func(node *scramNode) {
		node.authOK = func(string) any {
			return hoarddbwire.AuthResponse{Success: true, ProtocolVersion: 1, ServerVersion: "fake-1.3"}
		}
	})
	login, _ := newTestLogin(testUser, testPassword, nil)
	_, err := openOn(t, login, node)
	var proofFailed *ServerProofError
	if !errors.As(err, &proofFailed) || !strings.Contains(err.Error(), "carries no server_final") {
		t.Fatalf("an AUTH_OK without server_final gave %v, want ServerProofError", err)
	}
	requireEndedWithoutDial(t, login, node, err)
}

// TestServerFinalVerifiedBeforeAuthOKFieldsAdopted is M26: the reply's other
// fields are not read until server-final checks, so a forged reply whose other
// fields do not even decode is reported as the failed proof it is.
func TestServerFinalVerifiedBeforeAuthOKFieldsAdopted(t *testing.T) {
	node := startScramNode(t, testUser, testPassword, saltOf(1))
	forged := "v=" + strings.Repeat("B", 43) + "="
	node.set(func(node *scramNode) {
		node.authOK = func(string) any {
			return map[string]any{"success": true, "server_version": "fake-1.3", "capabilities": "not-a-list", "server_final": forged}
		}
	})
	login, _ := newTestLogin(testUser, testPassword, nil)
	_, err := openOn(t, login, node)
	var proofFailed *ServerProofError
	if !errors.As(err, &proofFailed) {
		t.Fatalf("a forged AUTH_OK with an undecodable field gave %v, want ServerProofError: the reply was read before its proof", err)
	}
}

// TestClientRefusesChallengeOutsideWindow is M18: nothing is derived or sent.
func TestClientRefusesChallengeOutsideWindow(t *testing.T) {
	for name, override := range map[string]func(clientNonce string) string{
		"memory 1 GiB": func(clientNonce string) string {
			return "r=" + clientNonce + strings.Repeat("s", 32) + ",s=AQEBAQEBAQEBAQEBAQEBAQ==,i=3,k=1048576,l=4"
		},
		"one pass": func(clientNonce string) string {
			return "r=" + clientNonce + strings.Repeat("s", 32) + ",s=AQEBAQEBAQEBAQEBAQEBAQ==,i=1,k=65536,l=4"
		},
		"eight-byte salt": func(clientNonce string) string {
			return "r=" + clientNonce + strings.Repeat("s", 32) + ",s=AQEBAQEBAQE=,i=3,k=65536,l=4"
		},
	} {
		t.Run(name, func(t *testing.T) {
			node := startScramNode(t, testUser, testPassword, saltOf(1))
			node.set(func(node *scramNode) { node.challengeOverride = override })
			login, counter := newTestLogin(testUser, testPassword, nil)
			_, err := openOn(t, login, node)
			var refused *ChallengeRefusedError
			if !errors.As(err, &refused) || !strings.Contains(err.Error(), "outside the work this driver derives at") {
				t.Fatalf("got %v, want ChallengeRefusedError naming the window", err)
			}
			if counter.runs.Load() != 0 || node.proofs.Load() != 0 {
				t.Fatalf("derived %d times and sent %d proofs, want none", counter.runs.Load(), node.proofs.Load())
			}
		})
	}
}

// TestRefusesForeignNoncePrefix is M25 at the session: a challenge whose nonce
// does not extend the client's is answered with nothing.
func TestRefusesForeignNoncePrefix(t *testing.T) {
	node := startScramNode(t, testUser, testPassword, saltOf(1))
	node.set(func(node *scramNode) {
		node.challengeOverride = func(string) string {
			return "r=" + strings.Repeat("x", 64) + ",s=AQEBAQEBAQEBAQEBAQEBAQ==,i=3,k=65536,l=4"
		}
	})
	login, counter := newTestLogin(testUser, testPassword, nil)
	_, err := openOn(t, login, node)
	var refused *ChallengeRefusedError
	if !errors.As(err, &refused) || !strings.Contains(err.Error(), "does not start with the nonce this client sent") {
		t.Fatalf("got %v, want ChallengeRefusedError for the nonce", err)
	}
	if counter.runs.Load() != 0 || node.proofs.Load() != 0 {
		t.Fatalf("derived %d times and sent %d proofs, want none", counter.runs.Load(), node.proofs.Load())
	}
	if _, err := openOn(t, login, startScramNode(t, testUser, testPassword, saltOf(1))); err != nil {
		t.Fatalf("a refused challenge ended the login: %v", err)
	}
}

// TestLaggingNodeSaltDoesNotEndSession is M27: a node that has not applied the
// password change fails its own dial and nothing else, within the grace.
func TestLaggingNodeSaltDoesNotEndSession(t *testing.T) {
	current := startScramNode(t, testUser, testPassword, saltOf(2))
	lagging := startScramNode(t, testUser, "the old password", saltOf(1))
	now := newClock()
	login, counter := newTestLogin(testUser, testPassword, now.Now)
	if _, err := openOn(t, login, current); err != nil {
		t.Fatal(err)
	}
	for _, step := range []time.Duration{0, 4*time.Second + 999*time.Millisecond} {
		now.now.Store(epoch.Add(step).UnixNano())
		_, err := openOn(t, login, lagging)
		var lag *LaggingNodeError
		if !errors.As(err, &lag) {
			t.Fatalf("the lagging node at +%v gave %v, want LaggingNodeError", step, err)
		}
		if _, err := openOn(t, login, current); err != nil {
			t.Fatalf("the up-to-date node after a lagging sighting at +%v: %v", step, err)
		}
	}
	if counter.runs.Load() != 1 || lagging.proofs.Load() != 0 {
		t.Fatalf("derived %d times and sent the lagging node %d proofs, want 1 and 0", counter.runs.Load(), lagging.proofs.Load())
	}
}

// TestSaltMismatchAfterGraceEndsWithPasswordChanged is M27's other half: the
// same foreign salt from the same node once the 5 s grace has passed.
func TestSaltMismatchAfterGraceEndsWithPasswordChanged(t *testing.T) {
	node := startScramNode(t, testUser, testPassword, saltOf(1))
	now := newClock()
	login, counter := newTestLogin(testUser, testPassword, now.Now)
	if _, err := openOn(t, login, node); err != nil {
		t.Fatal(err)
	}
	node.changePassword("a new password", saltOf(9))
	var lag *LaggingNodeError
	if _, err := openOn(t, login, node); !errors.As(err, &lag) {
		t.Fatalf("the first sighting gave %v, want LaggingNodeError", err)
	}
	now.now.Store(epoch.Add(lagGrace).UnixNano())
	_, err := openOn(t, login, node)
	var changed *PasswordChangedError
	if !errors.As(err, &changed) {
		t.Fatalf("the same salt after %v gave %v, want PasswordChangedError", lagGrace, err)
	}
	want := `the password for user "ada" changed; reconnect with the new password (create a new Client with it)`
	if err.Error() != want {
		t.Errorf("text = %q, want %q", err, want)
	}
	if counter.runs.Load() != 1 {
		t.Errorf("derived %d times, want 1: the password is gone", counter.runs.Load())
	}
	requireEndedWithoutDial(t, login, node, err)
}

// TestSuccessOnTheCurrentSaltClearsAStaleSighting:
// two lagging nodes, seen more than lagGrace apart and serving the same old
// salt, do not end a login whose password never changed, when a login on the
// current salt succeeded between the two sightings.
func TestSuccessOnTheCurrentSaltClearsAStaleSighting(t *testing.T) {
	current := startScramNode(t, testUser, testPassword, saltOf(1))
	firstLagging := startScramNode(t, testUser, "the password before", saltOf(7))
	secondLagging := startScramNode(t, testUser, "the password before", saltOf(7))
	now := newClock()
	login, counter := newTestLogin(testUser, testPassword, now.Now)
	if _, err := openOn(t, login, current); err != nil {
		t.Fatal(err)
	}
	var lag *LaggingNodeError
	if _, err := openOn(t, login, firstLagging); !errors.As(err, &lag) {
		t.Fatalf("the first lagging node gave %v, want LaggingNodeError", err)
	}
	if _, err := openOn(t, login, current); err != nil {
		t.Fatalf("a login on the current salt after the sighting: %v", err)
	}
	now.now.Store(epoch.Add(lagGrace + time.Second).UnixNano())
	if _, err := openOn(t, login, secondLagging); !errors.As(err, &lag) {
		t.Fatalf("the second lagging node, %v after a stale sighting, gave %v; want LaggingNodeError, the password never changed", lagGrace+time.Second, err)
	}
	if _, err := openOn(t, login, current); err != nil {
		t.Fatalf("the login ended although the password never changed: %v", err)
	}
	if counter.runs.Load() != 1 {
		t.Errorf("derived %d times, want 1", counter.runs.Load())
	}
}

// TestASightingWithinTheGraceDoesNotRestartIt: the grace runs from the first
// sighting of a salt, so a node that keeps serving it cannot hold the login
// in LaggingNodeError for ever.
func TestASightingWithinTheGraceDoesNotRestartIt(t *testing.T) {
	node := startScramNode(t, testUser, testPassword, saltOf(1))
	now := newClock()
	login, _ := newTestLogin(testUser, testPassword, now.Now)
	if _, err := openOn(t, login, node); err != nil {
		t.Fatal(err)
	}
	node.changePassword("a new password", saltOf(9))
	var lag *LaggingNodeError
	for _, after := range []time.Duration{0, lagGrace - time.Second} {
		now.now.Store(epoch.Add(after).UnixNano())
		if _, err := openOn(t, login, node); !errors.As(err, &lag) {
			t.Fatalf("a sighting %v after the first gave %v, want LaggingNodeError", after, err)
		}
	}
	now.now.Store(epoch.Add(lagGrace).UnixNano())
	var changed *PasswordChangedError
	if _, err := openOn(t, login, node); !errors.As(err, &changed) {
		t.Fatalf("the same salt %v after the first sighting gave %v, want PasswordChangedError", lagGrace, err)
	}
}

// TestLagGraceIsFiveSeconds pins the grace: 5 s, no more.
func TestLagGraceIsFiveSeconds(t *testing.T) {
	if lagGrace != 5*time.Second {
		t.Fatalf("lagGrace = %v, want 5s (the lag grace is fixed)", lagGrace)
	}
}

func TestSaltMismatchFromSecondNodeEndsWithPasswordChanged(t *testing.T) {
	derivedAt := startScramNode(t, testUser, testPassword, saltOf(1))
	first := startScramNode(t, testUser, "a new password", saltOf(9))
	second := startScramNode(t, testUser, "a new password", saltOf(9))
	login, _ := newTestLogin(testUser, testPassword, newClock().Now)
	if _, err := openOn(t, login, derivedAt); err != nil {
		t.Fatal(err)
	}
	var lag *LaggingNodeError
	if _, err := openOn(t, login, first); !errors.As(err, &lag) {
		t.Fatalf("the first node gave %v, want LaggingNodeError", err)
	}
	var changed *PasswordChangedError
	if _, err := openOn(t, login, second); !errors.As(err, &changed) {
		t.Fatalf("a second node with the same salt gave %v, want PasswordChangedError", err)
	}
}

func TestADifferentForeignSaltRestartsTheGrace(t *testing.T) {
	node := startScramNode(t, testUser, testPassword, saltOf(1))
	now := newClock()
	login, _ := newTestLogin(testUser, testPassword, now.Now)
	if _, err := openOn(t, login, node); err != nil {
		t.Fatal(err)
	}
	node.changePassword("second", saltOf(8))
	var lag *LaggingNodeError
	if _, err := openOn(t, login, node); !errors.As(err, &lag) {
		t.Fatalf("got %v, want LaggingNodeError", err)
	}
	now.now.Store(epoch.Add(lagGrace).UnixNano())
	node.changePassword("third", saltOf(7))
	if _, err := openOn(t, login, node); !errors.As(err, &lag) {
		t.Fatalf("a new foreign salt after the grace gave %v, want LaggingNodeError (its own first sighting)", err)
	}
}

// TestFirstDialAtALaggingNodeEndsTheSession documents the current behaviour, which is
// not a settled design: a Login with no keys yet derives at the first challenge it gets.
// When that node has not applied the account's latest change, the keys are
// derived at the stale salt, the node refuses the proof as CREDENTIALS, and
// the Login ends for good, although an up-to-date node would have accepted
// the password. The lag grace covers only a Login that already holds keys.
// Whether such a Login should wait for an up-to-date node is an open design question.
func TestFirstDialAtALaggingNodeEndsTheSession(t *testing.T) {
	lagging := startScramNode(t, testUser, "the old password", saltOf(1))
	current := startScramNode(t, testUser, testPassword, saltOf(2))
	login, counter := newTestLogin(testUser, testPassword, nil)
	_, err := openOn(t, login, lagging)
	var rejection *Rejection
	if !errors.As(err, &rejection) || rejection.Reason != hoarddbwire.AuthFailCredentials {
		t.Fatalf("the first dial at a lagging node gave %v, want CREDENTIALS", err)
	}
	_, err = openOn(t, login, current)
	var ended *EndedError
	if !errors.As(err, &ended) || current.accepted.Load() != 0 {
		t.Fatalf("the up-to-date node after it: %v with %d connections; the spec as written ends the login without dialling", err, current.accepted.Load())
	}
	if counter.runs.Load() != 1 {
		t.Errorf("derived %d times, want 1", counter.runs.Load())
	}
}

// TestEndedSessionFailsEveryDialWithoutRoundTrip: once a refusal ends the
// Login, 64 dials produce one error and no connection.
func TestEndedSessionFailsEveryDialWithoutRoundTrip(t *testing.T) {
	node := startScramNode(t, testUser, "not the password", saltOf(1))
	login, _ := newTestLogin(testUser, testPassword, nil)
	_, err := openOn(t, login, node)
	var rejection *Rejection
	if !errors.As(err, &rejection) || rejection.Reason != hoarddbwire.AuthFailCredentials {
		t.Fatalf("a wrong password gave %v, want CREDENTIALS", err)
	}
	connections := node.accepted.Load()
	var group sync.WaitGroup
	for range 64 {
		group.Add(1)
		go func() {
			defer group.Done()
			_, _, err := login.Open(context.Background(), node.dial)
			var ended *EndedError
			if !errors.As(err, &ended) || ended.Refused.Reason != hoarddbwire.AuthFailCredentials {
				t.Errorf("a dial after the refusal gave %v, want EndedError for CREDENTIALS", err)
			}
		}()
	}
	group.Wait()
	if node.accepted.Load() != connections {
		t.Fatalf("64 dials after the end opened %d connections, want none", node.accepted.Load()-connections)
	}
}

func TestRefusalsThatEndTheLogin(t *testing.T) {
	for _, testCase := range []struct {
		reason hoarddbwire.AuthFailReason
		atOpen bool
		ends   bool
	}{
		{hoarddbwire.AuthFailExchange, true, true},
		{hoarddbwire.AuthFailExchange, false, true},
		{hoarddbwire.AuthFailProtocolMismatch, true, true},
		{hoarddbwire.AuthFailCredentials, false, true},
		{hoarddbwire.AuthFailAlreadyAuthed, true, false},
		{hoarddbwire.AuthFailInternal, true, false},
		{hoarddbwire.AuthFailReason(2), true, false},
	} {
		t.Run(fmt.Sprintf("%s at open %v", testCase.reason, testCase.atOpen), func(t *testing.T) {
			node := startScramNode(t, testUser, testPassword, saltOf(1))
			if testCase.atOpen {
				node.set(func(node *scramNode) { node.openingReply = authFailFrame(t, testCase.reason, "refused") })
			} else {
				node.set(func(node *scramNode) { node.proofReply = authFailFrame(t, testCase.reason, "refused") })
			}
			login, _ := newTestLogin(testUser, testPassword, nil)
			_, err := openOn(t, login, node)
			var rejection *Rejection
			if !errors.As(err, &rejection) || rejection.Reason != testCase.reason {
				t.Fatalf("got %v, want the %s rejection", err, testCase.reason)
			}
			connections := node.accepted.Load()
			_, _, err = login.Open(context.Background(), node.dial)
			var ended *EndedError
			if errors.As(err, &ended) != testCase.ends {
				t.Fatalf("the next dial gave %v; ended = %v, want %v", err, !testCase.ends, testCase.ends)
			}
			if testCase.ends && node.accepted.Load() != connections {
				t.Fatal("an ended login dialled")
			}
		})
	}
}

func TestRateLimitedHoldsLoginsOff(t *testing.T) {
	node := startScramNode(t, testUser, testPassword, saltOf(1))
	node.set(func(node *scramNode) {
		node.openingReply = authFailFrame(t, hoarddbwire.AuthFailRateLimited, "too many failed logins")
	})
	now := newClock()
	login, _ := newTestLogin(testUser, testPassword, now.Now)
	if _, err := openOn(t, login, node); err == nil {
		t.Fatal("RATE_LIMITED logged in")
	}
	node.set(func(node *scramNode) { node.openingReply = nil })
	var holding *HoldingOffError
	if _, err := openOn(t, login, node); !errors.As(err, &holding) {
		t.Fatalf("within the hold: %v, want HoldingOffError", err)
	}
	now.now.Store(epoch.Add(rateLimitedHold).UnixNano())
	if _, err := openOn(t, login, node); err != nil {
		t.Fatalf("after the hold: %v", err)
	}
}

func TestEveryConnectionSendsAFreshNonce(t *testing.T) {
	node := startScramNode(t, testUser, testPassword, saltOf(1))
	var mu sync.Mutex
	seen := map[string]bool{}
	login, _ := newTestLogin(testUser, testPassword, nil)
	draw := login.newNonce
	login.newNonce = func() (string, error) {
		nonce, err := draw()
		mu.Lock()
		defer mu.Unlock()
		if seen[nonce] || len(nonce) != 32 {
			t.Errorf("nonce %q repeated or not 32 characters", nonce)
		}
		seen[nonce] = true
		return nonce, err
	}
	for range 3 {
		if _, err := openOn(t, login, node); err != nil {
			t.Fatal(err)
		}
	}
}

func TestLoginThatCannotLogInDoesNotDial(t *testing.T) {
	node := startScramNode(t, testUser, testPassword, saltOf(1))
	for name, login := range map[string]*Login{
		"no password": NewLogin(LoginConfig{Username: testUser}),
		"empty user":  NewLogin(LoginConfig{Password: testPassword}),
		"bad utf-8":   NewLogin(LoginConfig{Username: "\xff", Password: testPassword}),
		"control":     NewLogin(LoginConfig{Username: "a\nb", Password: testPassword}),
		"long":        NewLogin(LoginConfig{Username: strings.Repeat("a", maxUsernameBytes+1), Password: testPassword}),
	} {
		if _, _, err := login.Open(context.Background(), node.dial); err == nil {
			t.Errorf("%s: Open succeeded", name)
		}
	}
	if node.accepted.Load() != 0 {
		t.Fatalf("%d connections, want none", node.accepted.Load())
	}
}

// requireEndedWithoutDial checks that the Login has ended with first and that
// a later Open returns it at once.
func requireEndedWithoutDial(t *testing.T, login *Login, node *scramNode, first error) {
	t.Helper()
	connections := node.accepted.Load()
	_, _, err := login.Open(context.Background(), node.dial)
	if !errors.Is(err, first) {
		t.Fatalf("the next Open gave %v, want the error that ended the login", err)
	}
	if node.accepted.Load() != connections {
		t.Fatal("an ended login dialled")
	}
}

func TestOpenFailureModes(t *testing.T) {
	t.Run("dial error", func(t *testing.T) {
		dialErr := errors.New("connection refused")
		_, _, err := NewLogin(LoginConfig{Username: "u", Password: "p"}).Open(context.Background(),
			func(context.Context) (*hoarddbwire.Conn, error) { return nil, dialErr })
		if !errors.Is(err, dialErr) {
			t.Fatalf("err = %v", err)
		}
	})
	t.Run("server closes instead of answering", func(t *testing.T) {
		listener, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = listener.Close() }()
		go func() {
			accepted, err := listener.Accept()
			if err == nil {
				_, _ = hoarddbwire.ReadFrame(accepted)
				_ = accepted.Close()
			}
		}()
		login := NewLogin(LoginConfig{Username: "u", Password: "p"})
		_, _, err = login.Open(context.Background(), func(ctx context.Context) (*hoarddbwire.Conn, error) {
			raw, err := (&net.Dialer{}).DialContext(ctx, "tcp", listener.Addr().String())
			if err != nil {
				return nil, err
			}
			return hoarddbwire.NewConn(raw, hoarddbwire.ConnOptions{}), nil
		})
		var rejection *Rejection
		if err == nil || errors.As(err, &rejection) {
			t.Fatalf("err = %v; a transport failure is not a rejection", err)
		}
		if refused := login.refusedBefore(); refused != nil {
			t.Fatalf("a transport failure ended the Login: %v", refused)
		}
	})
	t.Run("ERROR instead of a challenge", func(t *testing.T) {
		node := startScramNode(t, testUser, testPassword, []byte("0123456789abcdef"))
		node.set(func(node *scramNode) {
			node.openingReply = frameWith(t, hoarddbwire.OpError, map[string]any{"code": int32(5), "message": "boom"})
		})
		login, _ := newTestLogin(testUser, testPassword, nil)
		_, err := openOn(t, login, node)
		var unexpected *UnexpectedReplyError
		if !errors.As(err, &unexpected) || unexpected.Response.Message != "boom" {
			t.Fatalf("err = %v", err)
		}
	})
}

func TestSecretHoldersRedactUnderEveryFormatVerb(t *testing.T) {
	config := LoginConfig{Username: "alice", Password: "Zq7xK9Wm3pL"}
	login := NewLogin(config)
	for name, value := range map[string]any{"config": config, "config pointer": &config, "login": login} {
		for _, verb := range []string{"%s", "%v", "%+v", "%#v", "%q", "%x", "%d"} {
			if text := fmt.Sprintf(verb, value); strings.Contains(text, "Zq7xK9Wm3pL") {
				t.Errorf("%s formatted with %s repeats the password: %s", name, verb, text)
			}
		}
	}
}
