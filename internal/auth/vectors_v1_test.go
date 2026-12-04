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
	"bytes"
	"context"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-go/hoarddbwire"
	"github.com/hoarddb/hoarddb-go/internal/codec"
)

// The login rows of the wire vectors, clients/testdata/driver-vectors/v1.json,
// the corpus the server's capture tool writes; the tests here run every row of
// it that is about the login, and TestV1CorpusLoginRowsAreAllRun accounts for
// each one. The other rows are the data verbs', run by the conformance legs
// against the driver's own corpus. The exchange rows are not replayed byte for
// byte: their nonces, salt, proof and
// server-final vary per run and are normalised. So a Login runs each row's
// exchange against a node that answers with the row's frames, a real challenge
// standing in for the normalised one, and the frames the Login sends are
// checked against the row.

type v1Frame struct {
	Opcode        hoarddbwire.Opcode `json:"opcode"`
	PayloadHex    string             `json:"payload_hex"`
	AllowedFields []string           `json:"allowed_fields"`
	Fields        []string           `json:"fields"`
	Vary          []string           `json:"vary"`
}

type v1AuthFail struct {
	Reason          hoarddbwire.AuthFailReason `json:"reason"`
	Name            string                     `json:"name"`
	MessageContains []string                   `json:"message_contains"`
}

type v1AuthRow struct {
	Name       string `json:"name"`
	Kind       string `json:"kind"`
	Connection string `json:"connection"`
	Request    v1Frame
	Response   v1Frame
	AuthFail   *v1AuthFail `json:"auth_fail"`
	Proof      *struct {
		Request  v1Frame     `json:"request"`
		Response v1Frame     `json:"response"`
		AuthFail *v1AuthFail `json:"auth_fail"`
	} `json:"proof"`
	FrameHex string `json:"frame_hex"`
	Expect   struct {
		Result         string                     `json:"result"`
		Name           string                     `json:"name"`
		AuthFailReason hoarddbwire.AuthFailReason `json:"auth_fail_reason"`
	} `json:"expect"`
}

// loadV1Corpus is every row of the shared driver-vectors/v1.json.
func loadV1Corpus(t *testing.T) []v1AuthRow {
	t.Helper()
	text, err := os.ReadFile(findSharedVectors(t, "driver-vectors/v1.json"))
	if err != nil {
		t.Fatal(err)
	}
	var file struct {
		Vectors []v1AuthRow `json:"vectors"`
	}
	if err := json.Unmarshal(text, &file); err != nil {
		t.Fatal(err)
	}
	return file.Vectors
}

// findSharedVectors walks up from the working directory to testdata/<name>,
// so the same test passes in the hoardDB repository, where testdata/ is above
// clients/go, and in the exported driver repository, where it sits at the
// module root.
func findSharedVectors(t *testing.T, name string) string {
	t.Helper()
	dir, err := os.Getwd()
	if err != nil {
		t.Fatalf("cannot read the working directory: %v", err)
	}
	for {
		candidate := filepath.Join(dir, "testdata", filepath.FromSlash(name))
		if _, err := os.Stat(candidate); err == nil {
			return candidate
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			t.Fatalf("testdata/%s is not in any directory above the test", name)
		}
		dir = parent
	}
}

// isLoginRow reports whether a row is about the login: an exchange whose first
// frame is AUTH or AUTH_PROOF, or a decode of an AUTH_FAIL.
func isLoginRow(row v1AuthRow) bool {
	switch row.Kind {
	case "exchange":
		return row.Request.Opcode == hoarddbwire.OpAuth || row.Request.Opcode == hoarddbwire.OpAuthProof
	case "decode":
		return row.Expect.Result == "auth_fail"
	}
	return false
}

// loadV1AuthRows is the login rows of the corpus.
func loadV1AuthRows(t *testing.T) []v1AuthRow {
	t.Helper()
	var rows []v1AuthRow
	for _, row := range loadV1Corpus(t) {
		if isLoginRow(row) {
			rows = append(rows, row)
		}
	}
	return rows
}

// serverSideLoginRows are the corpus's login rows whose opening frame no Login
// sends, so they test the server: the password in the AUTH frame, channel
// binding, a proof with no exchange opened, and another protocol version.
var serverSideLoginRows = map[string]bool{
	"auth exchange: proof without a challenge": true,
	"auth exchange: password sent":             true,
	"auth exchange: channel binding requested": true,
	"auth refused: protocol mismatch":          true,
}

// TestV1CorpusLoginRowsAreAllRun accounts for every login row of the whole
// corpus: each is run by TestV1ExchangeRows or TestV1AuthDecodeRows, or is
// named in serverSideLoginRows, so a login row added upstream is not missed.
func TestV1CorpusLoginRowsAreAllRun(t *testing.T) {
	corpus := loadV1Corpus(t)
	exchanges, decodes, serverSide := 0, 0, 0
	for _, row := range corpus {
		if !isLoginRow(row) {
			if strings.HasPrefix(row.Name, "auth") {
				t.Errorf("row %q is named for the login but no login test picks it up", row.Name)
			}
			continue
		}
		_, opened := driverSendsOpening(t, row)
		switch {
		case row.Kind == "decode":
			decodes++
		case opened && serverSideLoginRows[row.Name]:
			t.Errorf("row %q is listed as server-side, but a Login sends its opening frame", row.Name)
		case opened:
			exchanges++
		case serverSideLoginRows[row.Name]:
			serverSide++
		default:
			t.Errorf("login row %q is neither run nor listed as server-side", row.Name)
		}
	}
	if serverSide != len(serverSideLoginRows) {
		t.Errorf("%d of the %d server-side rows are in the corpus", serverSide, len(serverSideLoginRows))
	}
	t.Logf("corpus: %d rows; login rows: %d exchanges run, %d decodes run, %d server-side skipped; %d other rows are not the login's",
		len(corpus), exchanges, decodes, serverSide, len(corpus)-exchanges-decodes-serverSide)
}

func payloadOf(t *testing.T, frame v1Frame) []byte {
	t.Helper()
	payload, err := hex.DecodeString(frame.PayloadHex)
	if err != nil {
		t.Fatal(err)
	}
	return payload
}

// driverSendsOpening reports whether a row's opening frame is one a Login
// sends: the rows that put a password in it, ask for channel binding, open
// with a proof or speak another protocol version test the server.
func driverSendsOpening(t *testing.T, row v1AuthRow) (clientNonce string, ok bool) {
	t.Helper()
	if row.Kind != "exchange" || row.Request.Opcode != hoarddbwire.OpAuth {
		return "", false
	}
	var opening map[string]any
	if err := codec.Unmarshal(payloadOf(t, row.Request), &opening); err != nil {
		t.Fatal(err)
	}
	message, _ := opening["message"].(string)
	if _, hasPassword := opening["password"]; hasPassword || !strings.HasPrefix(message, gs2Header) {
		return "", false
	}
	if version, _ := opening["protocol_version"].(int64); version != protocolVersion {
		return "", false
	}
	_, nonce, found := strings.Cut(message, ",r=")
	return nonce, found
}

// TestV1ExchangeRows runs every exchange row whose opening frame a Login sends.
func TestV1ExchangeRows(t *testing.T) {
	ran := 0
	for _, row := range loadV1AuthRows(t) {
		clientNonce, ok := driverSendsOpening(t, row)
		if !ok {
			continue
		}
		ran++
		t.Run(row.Name, func(t *testing.T) { runV1ExchangeRow(t, row, clientNonce) })
	}
	if ran < 6 {
		t.Fatalf("ran %d exchange rows; the corpus should hold at least six the driver opens", ran)
	}
}

func runV1ExchangeRow(t *testing.T, row v1AuthRow, clientNonce string) {
	username := "admin"
	if strings.Contains(row.Name, "unknown user") {
		username = "nobody"
	}
	keys := keysFromSaltedPassword(fastDerive([]byte(testPassword), saltOf(1), defaultTestParams))
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = listener.Close() }()
	problems := make(chan string, 1)
	go func() {
		defer close(problems)
		connection, err := listener.Accept()
		if err != nil {
			return
		}
		defer func() { _ = connection.Close() }()
		problems <- answerV1Row(t, connection, row, clientNonce, keys)
	}()

	login, _ := newTestLogin(username, testPassword, nil)
	login.clientName = "hoarddb-vectors/1"
	login.newNonce = func() (string, error) { return clientNonce, nil }
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	conn, greeting, err := login.Open(ctx, func(ctx context.Context) (*hoarddbwire.Conn, error) {
		raw, err := (&net.Dialer{}).DialContext(ctx, "tcp", listener.Addr().String())
		if err != nil {
			return nil, err
		}
		return hoarddbwire.NewConn(raw, hoarddbwire.ConnOptions{}), nil
	})
	if conn != nil {
		_ = conn.Close()
	}
	if problem := <-problems; problem != "" {
		t.Fatal(problem)
	}

	refusal := row.AuthFail
	if row.Proof != nil {
		refusal = row.Proof.AuthFail
	}
	if refusal == nil {
		if err != nil {
			t.Fatalf("the row logs in, the Login failed: %v", err)
		}
		if greeting.ProtocolVersion != 1 {
			t.Errorf("greeting = %+v", greeting)
		}
		return
	}
	var rejection *Rejection
	if !errors.As(err, &rejection) || rejection.Reason != refusal.Reason || rejection.Reason.String() != refusal.Name {
		t.Fatalf("got %v, want the %s (%d) refusal", err, refusal.Name, refusal.Reason)
	}
	for _, fragment := range refusal.MessageContains {
		if !strings.Contains(rejection.Message, fragment) {
			t.Errorf("the refusal's message %q lost %q", rejection.Message, fragment)
		}
	}
	_, _, again := login.Open(ctx, func(context.Context) (*hoarddbwire.Conn, error) { return nil, errors.New("dialled") })
	var ended *EndedError
	endsLogin := refusal.Reason == hoarddbwire.AuthFailCredentials || refusal.Reason == hoarddbwire.AuthFailExchange
	if errors.As(again, &ended) != endsLogin {
		t.Errorf("after %s the next Open gave %v; the login should end: %v", refusal.Name, again, endsLogin)
	}
}

// answerV1Row is the node of one row. It returns what the Login sent that
// the row does not allow, or "".
func answerV1Row(t *testing.T, connection net.Conn, row v1AuthRow, clientNonce string, keys scramKeys) string {
	opening, err := hoarddbwire.ReadFrame(connection)
	if err != nil {
		return err.Error()
	}
	if opening.Op != row.Request.Opcode || !bytes.Equal(opening.Payload, payloadOf(t, row.Request)) {
		return "the opening frame's payload differs from the row's: " + hex.EncodeToString(opening.Payload)
	}
	if row.Proof == nil {
		return writeRaw(connection, opening.ID, row.Response.Opcode, payloadOf(t, row.Response))
	}
	nonce := clientNonce + base64.StdEncoding.EncodeToString(bytes.Repeat([]byte{7}, 24))
	serverFirst := "r=" + nonce + ",s=" + base64.StdEncoding.EncodeToString(saltOf(1)) + ",i=3,k=65536,l=4"
	challenge, err := codec.Marshal(hoarddbwire.AuthExchangeMessage{Message: serverFirst})
	if err != nil {
		return err.Error()
	}
	if problem := requireFields(t, challenge, row.Response.Fields, "the challenge"); problem != "" {
		return problem
	}
	if problem := writeRaw(connection, opening.ID, row.Response.Opcode, challenge); problem != "" {
		return problem
	}
	proofFrame, err := hoarddbwire.ReadFrame(connection)
	if err != nil {
		return err.Error()
	}
	if proofFrame.Op != row.Proof.Request.Opcode {
		return "the second frame is " + proofFrame.Op.String()
	}
	if problem := requireFields(t, proofFrame.Payload, row.Proof.Request.AllowedFields, "the proof"); problem != "" {
		return problem
	}
	answer := payloadOf(t, row.Proof.Response)
	if row.Proof.Response.Opcode == hoarddbwire.OpAuthOK {
		var accepted map[string]any
		if err := codec.Unmarshal(answer, &accepted); err != nil {
			return err.Error()
		}
		bare := clientFirstBare("admin", clientNonce)
		accepted["server_final"] = "v=" + base64.StdEncoding.EncodeToString(serverSignature(keys.serverKey, authMessage(bare, serverFirst, nonce)))
		if answer, err = codec.Marshal(accepted); err != nil {
			return err.Error()
		}
	}
	return writeRaw(connection, proofFrame.ID, row.Proof.Response.Opcode, answer)
}

// requireFields checks that a payload's fields are exactly the row's.
func requireFields(t *testing.T, payload []byte, want []string, what string) string {
	var decoded map[string]any
	if err := codec.Unmarshal(payload, &decoded); err != nil {
		return what + " does not decode: " + err.Error()
	}
	var got []string
	for field := range decoded {
		got = append(got, field)
	}
	slices.Sort(got)
	sorted := slices.Sorted(slices.Values(want))
	if !slices.Equal(got, sorted) {
		return what + " carries fields " + strings.Join(got, ",") + "; the row allows " + strings.Join(sorted, ",")
	}
	return ""
}

func writeRaw(connection net.Conn, id hoarddbwire.RequestID, op hoarddbwire.Opcode, payload []byte) string {
	if err := hoarddbwire.WriteFrame(connection, hoarddbwire.Frame{Op: op, ID: id, Payload: payload}); err != nil {
		return err.Error()
	}
	return ""
}

// TestV1AuthDecodeRows decodes every AUTH_FAIL decode row, and checks that the
// Login ends only on the reasons that must end it.
func TestV1AuthDecodeRows(t *testing.T) {
	decoded := 0
	for _, row := range loadV1AuthRows(t) {
		if row.Kind != "decode" {
			continue
		}
		decoded++
		t.Run(row.Name, func(t *testing.T) {
			raw, err := hex.DecodeString(row.FrameHex)
			if err != nil {
				t.Fatal(err)
			}
			frame, err := hoarddbwire.ReadFrame(bytes.NewReader(raw))
			if err != nil || frame.Op != hoarddbwire.OpAuthFail {
				t.Fatalf("frame %v, %v", frame.Op, err)
			}
			failure := hoarddbwire.DecodeAuthFail(frame.Payload)
			if failure.Reason != row.Expect.AuthFailReason {
				t.Fatalf("reason = %d, want %d", failure.Reason, row.Expect.AuthFailReason)
			}
			if failure.Reason.String() != row.Expect.Name {
				t.Errorf("name = %s, want %s", failure.Reason, row.Expect.Name)
			}
			login, _ := newTestLogin(testUser, testPassword, nil)
			if err := login.refused(frame); err == nil {
				t.Fatal("a refusal was not an error")
			}
			wantEnded := failure.Reason == hoarddbwire.AuthFailCredentials || failure.Reason == hoarddbwire.AuthFailExchange
			if (login.ended != nil) != wantEnded {
				t.Errorf("reason %s ended the login: %v, want %v", failure.Reason, login.ended != nil, wantEnded)
			}
		})
	}
	if decoded < 6 {
		t.Fatalf("decoded %d rows, want at least 6", decoded)
	}
}
