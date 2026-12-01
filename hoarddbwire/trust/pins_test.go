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

package trust

import (
	"errors"
	"strings"
	"testing"
)

// TestPinsAcceptAnyListedFingerprint: [GUARD a server whose key is the second of several pins connects, with
// Pins alone and with Pin and Pins together].
func TestPinsAcceptAnyListedFingerprint(t *testing.T) {
	server := newServer(t)
	good := Fingerprint(server.key)
	otherA, _ := newEd25519Key(t)
	otherB, _ := newEd25519Key(t)
	for name, policy := range map[string]Policy{
		"the second pin":       {Pins: []string{Fingerprint(otherA), good}},
		"the first pin":        {Pins: []string{good, Fingerprint(otherA)}},
		"Pin and Pins":         {Pin: Fingerprint(otherA), Pins: []string{Fingerprint(otherB), good}},
		"Pins holding only it": {Pins: []string{good}},
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := dial(t, server.address, policy); err != nil {
				t.Fatalf("a server presenting a listed fingerprint must connect: %v", err)
			}
		})
	}
}

// TestPinsRefuseAServerThatMatchesNoneAndNameEveryPin: [GUARD a presented key that equals no pin is a
// *MismatchError whose message names the presented fingerprint and every pin, the single-pin text unchanged].
func TestPinsRefuseAServerThatMatchesNoneAndNameEveryPin(t *testing.T) {
	server := newServer(t)
	presented := Fingerprint(server.key)
	otherA, _ := newEd25519Key(t)
	otherB, _ := newEd25519Key(t)
	pins := []string{Fingerprint(otherA), Fingerprint(otherB)}
	_, err := dial(t, server.address, Policy{Pins: pins})
	var mismatch *MismatchError
	if !errors.As(err, &mismatch) {
		t.Fatalf("err = %v, want *MismatchError", err)
	}
	if mismatch.Presented != presented || len(mismatch.Pins) != 2 || mismatch.Pins[0] != pins[0] || mismatch.Pins[1] != pins[1] {
		t.Fatalf("mismatch is %+v, want presented %s and both pins", mismatch, presented)
	}
	for _, want := range []string{presented, pins[0], pins[1]} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("the message does not name %s: %v", want, err)
		}
	}
	// One pin keeps the published wording.
	_, err = dial(t, server.address, Policy{Pin: pins[0]})
	if want := "presented " + presented + " but " + pins[0] + " is pinned"; err == nil || !strings.Contains(err.Error(), want) {
		t.Errorf("a single Pin gave %v, want the text containing %q", err, want)
	}
}

// TestPinsAreCheckedLikePin: [GUARD a non-canonical or empty entry of Pins is refused up front, Pins counts as
// the pin choice (never with Known or InsecureReason), and an empty Pins list is no choice at all].
func TestPinsAreCheckedLikePin(t *testing.T) {
	good := "SHA256:" + strings.Repeat("ab", 32)
	for name, pins := range map[string][]string{
		"upper-case hex": {good, "SHA256:" + strings.Repeat("AB", 32)},
		"an empty entry": {good, ""},
		"no prefix":      {strings.Repeat("ab", 32)},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := NewTLSConfig("127.0.0.1:7433", Policy{Pins: pins})
			if err == nil || !strings.Contains(err.Error(), "ParseFingerprint") {
				t.Fatalf("err = %v, want a refusal that names ParseFingerprint", err)
			}
		})
	}
	known := NewKnownServers(knownPath(t))
	for name, policy := range map[string]Policy{
		"Pins and Known":          {Pins: []string{good}, Known: known},
		"Pins and InsecureReason": {Pins: []string{good}, InsecureReason: "local test"},
		"an empty Pins list":      {Pins: []string{}},
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := NewTLSConfig("127.0.0.1:7433", policy); !errors.Is(err, ErrNoPolicy) {
				t.Fatalf("err = %v, want ErrNoPolicy", err)
			}
		})
	}
	if _, err := NewTLSConfig("127.0.0.1:7433", Policy{Pins: []string{good}}); err != nil {
		t.Fatalf("a Pins list of canonical fingerprints builds: %v", err)
	}
}
