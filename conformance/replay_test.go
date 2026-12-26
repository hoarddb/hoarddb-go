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
	"encoding"
	"encoding/hex"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-go/conformance"
	"github.com/hoarddb/hoarddb-go/hoarddbwire"
	"github.com/hoarddb/hoarddb-go/internal/codec"
	"github.com/hoarddb/hoarddb-go/internal/servertest"
)

// replayGroups are the vector groups leg 3 replays: the login exchange and the
// session frames, which a ring node answers on any connection. The ring
// vectors are static (topology "static", replay false): legs 1 and the
// ring*_test.go files hold the codec to them without a server.
var replayGroups = []string{"auth", "session"}

// TestLeg3Replay is conformance leg 3 (handbook/testing.md section 2): every
// exchange vector of the replayed groups with replay true, sent to a real
// server on a raw wire connection. What went on the wire and what the server
// answered are both held to the vector, as in the handbook's replay rules.
func TestLeg3Replay(t *testing.T) {
	file := loadVectors(t)
	report := conformance.LegReport{Leg: 3, Name: "replay"}
	for _, vector := range file.Vectors {
		if vector.Kind != "exchange" || !slices.Contains(replayGroups, vector.Group) || !vector.Replay {
			continue
		}
		report.Vectors++
		if vector.Provisional() {
			report.Provisional++
		}
		t.Run(vector.Group+"/"+vector.Name, func(t *testing.T) {
			err := replayThroughWire(t, replayServer(t, file, vector), vector)
			switch {
			case err == nil && !vector.Provisional():
				report.Passed++
			case err == nil:
				t.Logf("provisional vector (%s) passes", vector.Status)
			case vector.Provisional():
				t.Logf("provisional vector (%s) does not pass, and that is not a failure: %v", vector.Status, err)
			default:
				t.Error(err)
			}
		})
	}
	if report.Vectors == 0 {
		t.Fatal("no vectors ran")
	}
	t.Log(report)
}

// replayServer starts a fresh server for the vector, as testing.md says, and
// runs the vector's setup on a raw connection.
func replayServer(t *testing.T, file *conformance.File, vector conformance.Vector) *servertest.Server {
	t.Helper()
	env := map[string]string{}
	for _, source := range []map[string]string{file.ServerEnv, vector.ServerEnv} {
		for name, value := range source {
			if name != "HOARDDB_ROOT_USER" && name != "HOARDDB_ROOT_PASSWORD" { // servertest owns the root credential
				env[name] = value
			}
		}
	}
	// The vectors' own root password, so a recorded AUTH request is the one the
	// server accepts (the user is admin in both).
	server := servertest.Start(t, servertest.Options{Env: env, Password: file.ServerEnv["HOARDDB_ROOT_PASSWORD"]})
	runSetup(t, server, vector)
	return server
}

// runSetup sends the vector's setup requests to server on a raw connection.
func runSetup(t *testing.T, server *servertest.Server, vector conformance.Vector) {
	t.Helper()
	if len(vector.Setup) == 0 {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	conn, err := server.Dial(ctx)
	if err != nil {
		t.Fatalf("authenticating the setup connection: %v", err)
	}
	defer func() { _ = conn.Close() }()
	for index, step := range vector.Setup {
		payload, err := codec.FromExtendedJSON(step.PayloadJSON)
		if err != nil {
			t.Fatalf("setup %d (%s): %v", index+1, step.OpcodeName, err)
		}
		reply, err := conn.RoundTrip(ctx, hoarddbwire.Frame{Op: hoarddbwire.Opcode(step.Opcode), Payload: payload})
		if err != nil {
			t.Fatalf("setup %d (%s): %v", index+1, step.OpcodeName, err)
		}
		if reply.Op == hoarddbwire.OpError {
			t.Fatalf("setup %d (%s) was refused: %s", index+1, step.OpcodeName, hoarddbwire.DecodeError(reply.Payload).Message)
		}
	}
}

// replayThroughWire sends the vector's request, encoded from the driver's typed
// request, to server, whose setup has run, on a raw wire connection, and
// checks the answer.
func replayThroughWire(t *testing.T, server *servertest.Server, vector conformance.Vector) error {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	dial := server.Dial
	if vector.Connection == "fresh" { // the vector is what a new connection sends first
		dial = server.DialUnauthenticated
	}
	conn, err := dial(ctx)
	if err != nil {
		return fmt.Errorf("connecting (%s): %w", vector.Connection, err)
	}
	defer func() { _ = conn.Close() }()

	// A vector with refused_fields is a request the driver never sends (the typed
	// login request has no password member), so the vector's own bytes are the
	// request: only the server's refusal is held to the vector.
	refusing := len(vector.Request.RefusedFields) > 0
	var payload []byte
	if refusing {
		payload, err = hex.DecodeString(vector.Request.PayloadHex)
	} else {
		payload, err = encodeRequest(vector)
	}
	if err != nil {
		return err
	}
	reply, err := conn.RoundTrip(ctx, hoarddbwire.Frame{Op: hoarddbwire.Opcode(vector.Request.Opcode), Payload: payload})
	if err != nil {
		return fmt.Errorf("sending %s: %w", vector.Request.OpcodeName, err)
	}
	if !refusing {
		if err := checkLiveRequest(vector, payload); err != nil {
			return fmt.Errorf("request: %w", err)
		}
	}
	if err := checkLiveAnswer(vector, reply); err != nil {
		return fmt.Errorf("answer: %w", err)
	}
	return nil
}

// encodeRequest builds the request the driver would send for the vector: its
// typed request, filled from payload_json and written back as BSON. A request
// with payload_hex and no payload_json is raw bytes on purpose.
func encodeRequest(vector conformance.Vector) ([]byte, error) {
	request := vector.Request
	if len(request.PayloadJSON) == 0 || string(request.PayloadJSON) == "null" {
		return hex.DecodeString(request.PayloadHex)
	}
	typed, known := hoarddbwire.RequestFor(hoarddbwire.Opcode(request.Opcode))
	if !known {
		return nil, fmt.Errorf("the driver has no request type for %s", request.OpcodeName)
	}
	if _, isBinary := typed.(encoding.BinaryMarshaler); isBinary {
		return hex.DecodeString(request.PayloadHex)
	}
	wire, err := codec.FromExtendedJSON(request.PayloadJSON)
	if err != nil {
		return nil, err
	}
	if err := codec.Unmarshal(wire, typed); err != nil {
		return nil, fmt.Errorf("filling the typed request: %w", err)
	}
	return codec.Marshal(typed)
}

// checkLiveRequest holds the bytes the driver sent to the vector: every field
// is in allowed_fields and every non-empty member of payload_json is there
// with an equal value (handbook/testing.md).
func checkLiveRequest(vector conformance.Vector, payload []byte) error {
	request := vector.Request
	if len(request.PayloadJSON) == 0 || string(request.PayloadJSON) == "null" {
		if got := hex.EncodeToString(payload); got != request.PayloadHex {
			return fmt.Errorf("sent %s, the vector sends raw bytes %s", got, request.PayloadHex)
		}
		return nil
	}
	want, err := conformance.ParseExtended(request.PayloadJSON)
	if err != nil {
		return err
	}
	got, err := conformance.WireTree(payload)
	if err != nil {
		return fmt.Errorf("the driver sent bytes that are not a BSON document: %w", err)
	}
	for _, name := range conformance.TopLevelNames(got) {
		if !slices.Contains(request.AllowedFields, name) {
			return fmt.Errorf("the driver sent %q, which is not in allowed_fields %v", name, request.AllowedFields)
		}
	}
	shape := conformance.ShapeOf(request.OpcodeName, false)
	if difference := conformance.Diff(shape.Normalise(want), shape.Normalise(got)); difference != "" {
		return fmt.Errorf("what the driver sent differs from payload_json: %s", difference)
	}
	return nil
}

// checkLiveAnswer holds the server's real answer to the vector: the opcode, an
// error's code and outcome, every member of payload_json with an equal value
// except the varying ones (whose presence and BSON type are checked instead),
// and no member the vector does not know.
func checkLiveAnswer(vector conformance.Vector, reply hoarddbwire.Frame) error {
	response := vector.Response
	if int(reply.Op) != response.Opcode {
		return fmt.Errorf("the server answered %s, the vector has %s", reply.Op, response.OpcodeName)
	}
	if len(response.PayloadJSON) == 0 || string(response.PayloadJSON) == "null" {
		return checkRawAnswer(response.PayloadHex, reply.Payload)
	}
	if reply.Op == hoarddbwire.OpError {
		if err := checkLiveError(vector, reply.Payload); err != nil {
			return err
		}
	}
	want, err := conformance.ParseExtended(response.PayloadJSON)
	if err != nil {
		return err
	}
	got, err := conformance.WireTree(reply.Payload)
	if err != nil {
		return fmt.Errorf("the server's answer is not a BSON document: %w", err)
	}
	for _, name := range response.AbsentFields {
		if _, present := got[name]; present {
			return fmt.Errorf("the server's answer carries %q, which absent_fields forbids", name)
		}
	}
	if len(response.Fields) > 0 {
		for _, name := range conformance.TopLevelNames(got) {
			if !slices.Contains(response.Fields, name) {
				return fmt.Errorf("the server's answer carries %q, which is not among the vector's fields %v: the server changed and the vectors did not", name, response.Fields)
			}
		}
	}
	if err := conformance.CheckVary(want, got, response.Vary); err != nil {
		return err
	}
	for _, name := range response.AdditiveFields {
		delete(want, name)
		delete(got, name)
	}
	shape := conformance.ShapeOf(response.OpcodeName, true)
	wantTree, gotTree := shape.Normalise(want), shape.Normalise(got)
	conformance.StripVary(wantTree, response.Vary)
	conformance.StripVary(gotTree, response.Vary)
	if difference := conformance.Diff(wantTree, gotTree); difference != "" {
		return fmt.Errorf("the server's answer differs from payload_json: %s", difference)
	}
	return nil
}

// checkRawAnswer holds an answer the vector keeps as bytes (GET_FAST's compact
// form: a status byte, then the stored document) to those bytes. The server does
// not keep a document's field order (handbook/wire.md section 3), so two runs
// differ in order and not in content: the status and the document's fields are
// compared, not the bytes.
func checkRawAnswer(wantHex string, got []byte) error {
	if hex.EncodeToString(got) == wantHex {
		return nil
	}
	wantBytes, err := hex.DecodeString(wantHex)
	if err != nil {
		return fmt.Errorf("payload_hex: %w", err)
	}
	var want, live hoarddbwire.GetFastResponse
	if want.UnmarshalBinary(wantBytes) != nil || live.UnmarshalBinary(got) != nil {
		return fmt.Errorf("the server answered %x, the vector has %s", got, wantHex)
	}
	if want.Found != live.Found {
		return fmt.Errorf("the server answered found=%v, the vector has found=%v", live.Found, want.Found)
	}
	wantTree, err := conformance.WireTree(want.Document)
	if err != nil {
		return err
	}
	liveTree, err := conformance.WireTree(live.Document)
	if err != nil {
		return fmt.Errorf("the server's document is not BSON: %w", err)
	}
	if difference := conformance.Diff(wantTree, liveTree); difference != "" {
		return fmt.Errorf("the server's document differs from the vector's: %s", difference)
	}
	return nil
}

func checkLiveError(vector conformance.Vector, payload []byte) error {
	expect := vector.Error
	if expect == nil {
		return errors.New("an ERROR answer without an error expectation")
	}
	decoded := hoarddbwire.DecodeError(payload)
	if int(decoded.Code) != expect.Code || decoded.Code.String() != expect.Name {
		return fmt.Errorf("the server answered %s (%d), the vector has %s (%d)", decoded.Code, decoded.Code, expect.Name, expect.Code)
	}
	if string(decoded.WriteOutcome) != expect.WriteOutcome {
		return fmt.Errorf("write outcome %q, the vector has %q", decoded.WriteOutcome, expect.WriteOutcome)
	}
	for _, part := range expect.MessageContains {
		if !strings.Contains(decoded.Message, part) {
			return fmt.Errorf("message %q lacks %q", decoded.Message, part)
		}
	}
	return nil
}
