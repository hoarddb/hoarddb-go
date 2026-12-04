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
	"net"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-go/hoarddbwire"
	"github.com/hoarddb/hoarddb-go/internal/codec"
)

// TestLoginRunsTheVectorExchanges drives a Login, with the real derivation,
// against a node that answers with each row's fixed challenge and
// server-final: the proof frame it sends must be the row's client-final.
func TestLoginRunsTheVectorExchanges(t *testing.T) {
	for _, row := range loadScramVectors(t).Exchanges {
		t.Run(row.Name, func(t *testing.T) {
			listener, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = listener.Close() }()
			served := make(chan string, 1)
			go func() {
				defer close(served)
				connection, err := listener.Accept()
				if err != nil {
					return
				}
				defer func() { _ = connection.Close() }()
				served <- replayVectorRow(t, connection, row)
			}()
			login := NewLogin(LoginConfig{Username: row.Username, Password: row.Password, ClientName: "auth-vectors"})
			login.newNonce = func() (string, error) { return row.ClientNonce, nil }
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			conn, _, err := login.Open(ctx, func(ctx context.Context) (*hoarddbwire.Conn, error) {
				raw, err := (&net.Dialer{}).DialContext(ctx, "tcp", listener.Addr().String())
				if err != nil {
					return nil, err
				}
				return hoarddbwire.NewConn(raw, hoarddbwire.ConnOptions{}), nil
			})
			if err != nil {
				t.Fatalf("the login against the row's answers failed: %v", err)
			}
			_ = conn.Close()
			if problem := <-served; problem != "" {
				t.Fatal(problem)
			}
		})
	}
}

// replayVectorRow is the node of TestLoginRunsTheVectorExchanges. It returns
// what the client sent wrong, or "".
func replayVectorRow(t *testing.T, connection net.Conn, row scramExchangeRow) string {
	opening, err := hoarddbwire.ReadFrame(connection)
	if err != nil {
		return err.Error()
	}
	var request hoarddbwire.AuthExchangeRequest
	if err := codec.Unmarshal(opening.Payload, &request); err != nil || opening.Op != hoarddbwire.OpAuth {
		return "the opening frame is not an AUTH exchange request"
	}
	if request.Mechanism != hoarddbwire.MechanismScramArgon2id || request.Message != row.ClientFirst {
		return "client-first = " + request.Message + ", want " + row.ClientFirst
	}
	challengePayload, err := codec.Marshal(hoarddbwire.AuthExchangeMessage{Message: row.ServerFirst})
	if err != nil {
		return err.Error()
	}
	if hoarddbwire.WriteFrame(connection, hoarddbwire.Frame{Op: hoarddbwire.OpAuthChallenge, ID: opening.ID, Payload: challengePayload}) != nil {
		return "writing the challenge"
	}
	proofFrame, err := hoarddbwire.ReadFrame(connection)
	if err != nil {
		return err.Error()
	}
	var final hoarddbwire.AuthExchangeMessage
	if err := codec.Unmarshal(proofFrame.Payload, &final); err != nil || proofFrame.Op != hoarddbwire.OpAuthProof {
		return "the second frame is not AUTH_PROOF"
	}
	if final.Message != row.ClientFinal {
		return "client-final = " + final.Message + ", want " + row.ClientFinal
	}
	okPayload, err := codec.Marshal(hoarddbwire.AuthResponse{Success: true, ProtocolVersion: 1, ServerVersion: "vectors", ServerFinal: row.ServerFinal})
	if err != nil {
		return err.Error()
	}
	if hoarddbwire.WriteFrame(connection, hoarddbwire.Frame{Op: hoarddbwire.OpAuthOK, ID: proofFrame.ID, Payload: okPayload}) != nil {
		return "writing AUTH_OK"
	}
	return ""
}
