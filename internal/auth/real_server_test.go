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

package auth_test

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-go/hoarddbwire"
	"github.com/hoarddb/hoarddb-go/hoarddbwire/trust"
	"github.com/hoarddb/hoarddb-go/internal/auth"
	"github.com/hoarddb/hoarddb-go/internal/servertest"
)

// These tests run the login exchange against a real server, because the unit
// tests only prove the driver agrees with its own reading of the spec. They
// need HOARDDB_SERVER_BIN, a server of the exchange (GAP-50).

func dialPinned(server *servertest.Server) func(context.Context) (*hoarddbwire.Conn, error) {
	return func(ctx context.Context) (*hoarddbwire.Conn, error) {
		config, err := trust.NewTLSConfig(server.Address, trust.Policy{Pin: server.Fingerprint})
		if err != nil {
			return nil, err
		}
		return hoarddbwire.Dial(ctx, server.Address, config, hoarddbwire.DialOptions{})
	}
}

// countingDial counts the connections a Login opens.
func countingDial(dial func(context.Context) (*hoarddbwire.Conn, error), dials *int) func(context.Context) (*hoarddbwire.Conn, error) {
	return func(ctx context.Context) (*hoarddbwire.Conn, error) {
		*dials++
		return dial(ctx)
	}
}

func TestRealServerLogsInWithTheExchangeAcrossConnections(t *testing.T) {
	server := servertest.Start(t, servertest.Options{})
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	dial := dialPinned(server)

	login := auth.NewLogin(auth.LoginConfig{Username: server.User, Password: server.Password, ClientName: "hoarddb-go/test"})
	derivations := auth.CountDerivations(login)
	first, info, err := login.Open(ctx, dial)
	if err != nil {
		t.Fatalf("the first login: %v", err)
	}
	defer func() { _ = first.Close() }()
	if info.ProtocolVersion != 1 || info.ServerVersion == "" {
		t.Fatalf("Info = %+v; want protocol 1 and a server version", info)
	}
	if slices.Contains(info.Capabilities, "auth_token") {
		t.Fatalf("capabilities %v advertise tokens; a server of the exchange mints none", info.Capabilities)
	}
	if password, keys := auth.HoldsPassword(login); password || !keys {
		t.Fatal("after the first login the Login still holds the password, or holds no keys")
	}

	for range 3 {
		conn, _, err := login.Open(ctx, dial)
		if err != nil {
			t.Fatalf("a later connection with the kept keys: %v", err)
		}
		reply, err := conn.Do(ctx, hoarddbwire.OpPing, nil, nil)
		if err != nil || reply.Op != hoarddbwire.OpPong {
			t.Fatalf("PING on a logged-in connection: op %v, err %v", reply.Op, err)
		}
		_ = conn.Close()
	}
	if runs := derivations.Load(); runs != 1 {
		t.Fatalf("%d derivations for four connections; want one", runs)
	}

	// A connection runs one exchange: a second opening on a logged-in
	// connection is refused ALREADY_AUTHED.
	reply, err := first.Do(ctx, hoarddbwire.OpAuth, hoarddbwire.AuthExchangeRequest{
		Mechanism: hoarddbwire.MechanismScramArgon2id, Message: auth.ClientFirst(server.User, "abcdefghijklmnopqrstuvwxyz012345"),
		ProtocolVersion: 1, Capabilities: []string{}, Client: "hoarddb-go/test",
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if failure := hoarddbwire.DecodeAuthFail(reply.Payload); reply.Op != hoarddbwire.OpAuthFail || failure.Reason != hoarddbwire.AuthFailAlreadyAuthed {
		t.Fatalf("a second exchange on one connection: op %v reason %v, want AUTH_FAIL ALREADY_AUTHED", reply.Op, failure.Reason)
	}
}

func TestRealServerRefusesAWrongPasswordAndTheLoginEnds(t *testing.T) {
	server := servertest.Start(t, servertest.Options{})
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	dials := 0
	dial := countingDial(dialPinned(server), &dials)

	for _, username := range []string{server.User, "nobody-by-this-name"} {
		dials = 0
		login := auth.NewLogin(auth.LoginConfig{Username: username, Password: "not-the-password"})
		_, _, err := login.Open(ctx, dial)
		var rejection *auth.Rejection
		if !errors.As(err, &rejection) || rejection.Reason != hoarddbwire.AuthFailCredentials {
			t.Fatalf("%s: err = %v, want a CREDENTIALS refusal", username, err)
		}
		_, _, err = login.Open(ctx, dial)
		var ended *auth.EndedError
		if !errors.As(err, &ended) || dials != 1 {
			t.Fatalf("%s: the next Open = %v after %d dial(s); want auth.EndedError without dialling", username, err, dials)
		}
	}
}
