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
	"bytes"
	"crypto/ed25519"
	"crypto/rand"
	"errors"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/hoarddb/hoarddb-go/hoarddbwire"
	"github.com/hoarddb/hoarddb-go/hoarddbwire/trust"
)

// otherFingerprint is the fingerprint of a key that no fake server presents.
func otherFingerprint(t *testing.T) string {
	t.Helper()
	other, _, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	return trust.Fingerprint(other)
}

// TestDialAcceptsAnyOfFingerprints: [GUARD a server whose key is the second of Fingerprints connects, with
// Fingerprints alone and beside Fingerprint (a real TLS server)].
func TestDialAcceptsAnyOfFingerprints(t *testing.T) {
	server := startFakeServer(t, func(*fakeConn, hoarddbwire.Frame) {})
	wrong := otherFingerprint(t)
	for name, mutate := range map[string]func(*Options){
		"the second of Fingerprints": func(o *Options) { o.Fingerprint, o.Fingerprints = "", []string{wrong, server.fingerprint} },
		"Fingerprint is another":     func(o *Options) { o.Fingerprint, o.Fingerprints = wrong, []string{server.fingerprint} },
		"Fingerprint is the server":  func(o *Options) { o.Fingerprint, o.Fingerprints = server.fingerprint, []string{wrong} },
		"an empty entry is skipped":  func(o *Options) { o.Fingerprint, o.Fingerprints = "", []string{"", server.fingerprint} },
	} {
		t.Run(name, func(t *testing.T) {
			options := Options{Addr: server.addr(), User: "root", Password: fakePassword}
			mutate(&options)
			client, err := Dial(testContext(t), options)
			if err != nil {
				t.Fatalf("Dial refused a server whose key is pinned: %v", err)
			}
			_ = client.Close()
		})
	}
}

// TestDialRefusesAServerThatMatchesNoPinAndNamesThemAll: [GUARD a certificate matching none of Fingerprint and
// Fingerprints is refused before the password is sent, the refusal naming the presented fingerprint, every pin
// and the fix, and an Insecure beside the pins does not loosen it].
func TestDialRefusesAServerThatMatchesNoPinAndNamesThemAll(t *testing.T) {
	var authFrames atomic.Int64
	server := startFakeServer(t, func(*fakeConn, hoarddbwire.Frame) {})
	server.onAuth = func(hoarddbwire.Frame) { authFrames.Add(1) }
	wrongA, wrongB := otherFingerprint(t), otherFingerprint(t)
	for _, insecure := range []bool{false, true} {
		options := Options{Addr: server.addr(), User: "root", Password: fakePassword, Fingerprint: wrongA, Fingerprints: []string{wrongB}, Insecure: insecure}
		client, err := Dial(testContext(t), options)
		var mismatch *trust.MismatchError
		if !errors.As(err, &mismatch) {
			if client != nil {
				_ = client.Close()
			}
			t.Fatalf("Insecure %v: Dial returned %v, want the pin-mismatch refusal", insecure, err)
		}
		if mismatch.Presented != server.fingerprint || len(mismatch.Pins) != 2 {
			t.Fatalf("the mismatch is %+v, want the presented fingerprint and both pins", mismatch)
		}
		for _, want := range []string{server.fingerprint, wrongA, wrongB, "Options.Fingerprints", "replace the pin"} {
			if !strings.Contains(err.Error(), want) {
				t.Errorf("Insecure %v: the refusal does not contain %q: %v", insecure, want, err)
			}
		}
	}
	if authFrames.Load() != 0 {
		t.Fatalf("%d AUTH frames reached a server whose certificate matched no pin: the password must not be sent", authFrames.Load())
	}
}

// TestTrustPolicyOrderAndRefusals: [GUARD Fingerprint and Fingerprints decide before KnownServers, KnownServers
// before Insecure, a malformed pin is refused naming its place, and no trust at all names Fingerprints too].
func TestTrustPolicyOrderAndRefusals(t *testing.T) {
	good := "SHA256:" + strings.Repeat("ab", 32)
	policy, err := trustPolicy(Options{Fingerprints: []string{good}, KnownServers: "known", Insecure: true}, &sync.Once{})
	if err != nil || len(policy.Pins) != 1 || policy.Pins[0] != good || policy.Known != nil || policy.InsecureReason != "" {
		t.Fatalf("Fingerprints with KnownServers and Insecure gave %+v, %v; want the pins alone", policy, err)
	}
	policy, err = trustPolicy(Options{Fingerprint: good, Fingerprints: []string{"sha256:" + strings.Repeat("CD", 32)}}, &sync.Once{})
	if err != nil || len(policy.Pins) != 2 || policy.Pins[1] != "SHA256:"+strings.Repeat("cd", 32) {
		t.Fatalf("Fingerprint and Fingerprints gave %+v, %v; want both, in canonical form", policy, err)
	}
	policy, err = trustPolicy(Options{KnownServers: "known", Insecure: true}, &sync.Once{})
	if err != nil || policy.Known == nil || len(policy.Pins) != 0 || policy.InsecureReason != "" {
		t.Fatalf("KnownServers with Insecure gave %+v, %v; want the known-servers file alone", policy, err)
	}
	if _, err = trustPolicy(Options{Fingerprints: []string{good, "SHA256:nope"}}, &sync.Once{}); err == nil || !strings.Contains(err.Error(), "Options.Fingerprints[1]") {
		t.Fatalf("a malformed second pin gave %v, want a refusal naming Options.Fingerprints[1]", err)
	}
	if _, err = trustPolicy(Options{Fingerprints: []string{"", ""}}, &sync.Once{}); err == nil || !strings.Contains(err.Error(), "Fingerprints") {
		t.Fatalf("only empty pins and nothing else gave %v, want the trusts-no-server refusal naming Fingerprints", err)
	}
	if _, err = trustPolicy(Options{Fingerprint: " ", Insecure: true}, &sync.Once{}); err == nil || !strings.Contains(err.Error(), "Options.Fingerprint") {
		t.Fatalf("a blank Fingerprint beside Insecure gave %v, want a refusal: a blank pin must not fall back to no check", err)
	}
	if _, err = trustPolicy(Options{}, &sync.Once{}); err == nil || !strings.Contains(err.Error(), "Fingerprints") || !strings.Contains(err.Error(), "Insecure") || !strings.Contains(err.Error(), "KnownServers") {
		t.Fatalf("no trust gave %v, want a refusal naming Fingerprint, Fingerprints, KnownServers and Insecure", err)
	}
}

// TestKnownServersAloneStillDials: [GUARD an Options with only KnownServers connects to the server the file
// records, as v0.1.1 did, with Fingerprints unset].
func TestKnownServersAloneStillDials(t *testing.T) {
	server := startFakeServer(t, func(*fakeConn, hoarddbwire.Frame) {})
	known := knownServersFile(t, server.addr(), presentedKey(t, server.addr()))
	client, err := Dial(testContext(t), Options{Addr: server.addr(), User: "root", Password: fakePassword, KnownServers: known})
	if err != nil {
		t.Fatalf("Dial with KnownServers alone: %v", err)
	}
	_ = client.Close()
}

// TestInsecureIsLoud: [GUARD an Insecure dial writes one WARN record that says verification is off, names the
// address and the presented fingerprint].
func TestInsecureIsLoud(t *testing.T) {
	var logged bytes.Buffer
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&logged, &slog.HandlerOptions{Level: slog.LevelWarn})))
	t.Cleanup(func() { slog.SetDefault(previous) })
	server := startFakeServer(t, func(*fakeConn, hoarddbwire.Frame) {})
	client, err := Dial(testContext(t), Options{Addr: server.addr(), User: "root", Password: fakePassword, Insecure: true})
	if err != nil {
		t.Fatal(err)
	}
	_ = client.Close()
	for _, want := range []string{"level=WARN", "TLS certificate verification disabled by an explicit insecure trust policy", server.addr(), server.fingerprint} {
		if !strings.Contains(logged.String(), want) {
			t.Errorf("the log does not contain %q: %s", want, logged.String())
		}
	}
}

// TestInsecureWarnsOncePerClientAcrossRedials: [GUARD a Client that dials Insecure and is redialled three more
// times writes one WARN record, not one per handshake, so a server that accepts and drops cannot flood the log;
// a second Client writes its own].
func TestInsecureWarnsOncePerClientAcrossRedials(t *testing.T) {
	var logged bytes.Buffer
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&logged, &slog.HandlerOptions{Level: slog.LevelWarn})))
	t.Cleanup(func() { slog.SetDefault(previous) })
	server := pingServer(t)
	dial := func() *Client {
		client, err := Dial(testContext(t), Options{Addr: server.addr(), User: "root", Password: fakePassword, Insecure: true})
		if err != nil {
			t.Fatal(err)
		}
		closeAtCleanup(t, client)
		return client
	}
	first := dial()
	for range 3 {
		if _, err := ping(t, first, "die"); err == nil {
			t.Fatal("the call whose connection the server closed reported success")
		}
		if reply, err := ping(t, first, "after"); err != nil || string(reply) != "ok" {
			t.Fatalf("the call after the connection ended did not recover: %q, %v", reply, err)
		}
	}
	const record = "TLS certificate verification disabled by an explicit insecure trust policy"
	if got := strings.Count(logged.String(), record); got != 1 {
		t.Fatalf("one Client, four handshakes: %d records, want 1:\n%s", got, logged.String())
	}
	dial()
	if got := strings.Count(logged.String(), record); got != 2 {
		t.Fatalf("a second Client: %d records in all, want 2", got)
	}
}
