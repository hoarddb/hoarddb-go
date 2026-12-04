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
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"encoding/binary"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-go/hoarddbwire"
	"github.com/hoarddb/hoarddb-go/internal/codec"
)

// A fake node for the login exchange, written from the spec like the driver:
// it holds one account's salt, work factors and keys, answers client-first
// with a challenge and checks the proof as a server does. The knobs break one
// rule at a time.

var defaultTestParams = Params{Iterations: 3, MemoryKiB: 65536, Parallelism: 4}

// fastDerive stands in for Argon2id in the session tests: the session logic
// does not depend on the derivation's cost, and 64 MiB per test would make the
// race detector's runs slow. The vector tests run the real one.
func fastDerive(password, salt []byte, params Params) [keyLen]byte {
	digest := sha256.New()
	digest.Write(password)
	digest.Write([]byte{0})
	digest.Write(salt)
	var encoded [12]byte
	binary.BigEndian.PutUint32(encoded[0:], params.Iterations)
	binary.BigEndian.PutUint32(encoded[4:], params.MemoryKiB)
	binary.BigEndian.PutUint32(encoded[8:], params.Parallelism)
	digest.Write(encoded[:])
	var salted [keyLen]byte
	copy(salted[:], digest.Sum(nil))
	return salted
}

// countingDerive wraps fastDerive and counts its runs.
type countingDerive struct{ runs atomic.Int32 }

func (counter *countingDerive) derive(password, salt []byte, params Params) [keyLen]byte {
	counter.runs.Add(1)
	return fastDerive(password, salt, params)
}

// scramNode is one fake node.
type scramNode struct {
	t        *testing.T
	address  string
	username string
	salt     []byte
	params   Params
	keys     scramKeys

	// The knobs, read once per connection.
	mu sync.Mutex
	// challengeOverride replaces the server-first message, given the client
	// nonce the node received.
	challengeOverride func(clientNonce string) string
	// openingReply answers client-first instead of a challenge.
	openingReply *hoarddbwire.Frame
	// proofReply answers a correct proof instead of AUTH_OK.
	proofReply *hoarddbwire.Frame
	// authOK builds the AUTH_OK payload from the real server-final.
	authOK func(serverFinal string) any

	accepted   atomic.Int32
	challenges atomic.Int32
	proofs     atomic.Int32
	wait       sync.WaitGroup
}

// startScramNode starts a node holding username's credential, derived with
// fastDerive from password at salt and the default work factors.
func startScramNode(t *testing.T, username, password string, salt []byte) *scramNode {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	node := &scramNode{
		t: t, address: listener.Addr().String(), username: username, salt: salt, params: defaultTestParams,
		keys: keysFromSaltedPassword(fastDerive([]byte(password), salt, defaultTestParams)),
	}
	node.authOK = func(serverFinal string) any {
		return hoarddbwire.AuthResponse{Success: true, ProtocolVersion: 1, ServerVersion: "fake-1.3", Capabilities: []string{"get_fast"}, ServerFinal: serverFinal}
	}
	node.wait.Add(1)
	go func() {
		defer node.wait.Done()
		for {
			accepted, err := listener.Accept()
			if err != nil {
				return
			}
			node.accepted.Add(1)
			node.wait.Add(1)
			go func() {
				defer node.wait.Done()
				defer func() { _ = accepted.Close() }()
				node.serve(accepted)
			}()
		}
	}()
	t.Cleanup(func() {
		_ = listener.Close()
		node.wait.Wait()
	})
	return node
}

func (node *scramNode) set(change func(node *scramNode)) {
	node.mu.Lock()
	defer node.mu.Unlock()
	change(node)
}

// changePassword gives the account a new salt and keys, as alter user does.
func (node *scramNode) changePassword(password string, salt []byte) {
	node.set(func(node *scramNode) {
		node.salt = salt
		node.keys = keysFromSaltedPassword(fastDerive([]byte(password), salt, node.params))
	})
}

func (node *scramNode) dial(ctx context.Context) (*hoarddbwire.Conn, error) {
	raw, err := (&net.Dialer{}).DialContext(ctx, "tcp", node.address)
	if err != nil {
		return nil, err
	}
	return hoarddbwire.NewConn(raw, hoarddbwire.ConnOptions{}), nil
}

func (node *scramNode) reply(connection net.Conn, request hoarddbwire.Frame, op hoarddbwire.Opcode, payload any) bool {
	encoded, err := codec.Marshal(payload)
	if err != nil {
		node.t.Error(err)
		return false
	}
	return hoarddbwire.WriteFrame(connection, hoarddbwire.Frame{Op: op, ID: request.ID, Payload: encoded}) == nil
}

func (node *scramNode) fail(connection net.Conn, request hoarddbwire.Frame, reason hoarddbwire.AuthFailReason, message string) {
	node.reply(connection, request, hoarddbwire.OpAuthFail, map[string]any{"reason": int32(reason), "message": message})
}

// serve runs one connection: client-first, then the proof, then PINGs.
func (node *scramNode) serve(connection net.Conn) {
	node.mu.Lock()
	salt, params, keys := node.salt, node.params, node.keys
	challengeOverride, openingReply, proofReply, authOK := node.challengeOverride, node.openingReply, node.proofReply, node.authOK
	node.mu.Unlock()

	opening, err := hoarddbwire.ReadFrame(connection)
	if err != nil {
		return
	}
	var request hoarddbwire.AuthExchangeRequest
	if opening.Op != hoarddbwire.OpAuth || codec.Unmarshal(opening.Payload, &request) != nil || request.Mechanism != hoarddbwire.MechanismScramArgon2id {
		node.fail(connection, opening, hoarddbwire.AuthFailExchange, "not an exchange")
		return
	}
	if openingReply != nil {
		frame := *openingReply
		frame.ID = opening.ID
		_ = hoarddbwire.WriteFrame(connection, frame)
		return
	}
	bare, found := strings.CutPrefix(request.Message, gs2Header)
	clientNonce, nonceFound := strings.CutPrefix(bare, "n="+escapeUsername(node.username)+",r=")
	if !found || !nonceFound {
		node.fail(connection, opening, hoarddbwire.AuthFailExchange, "malformed client-first")
		return
	}
	serverNonce, err := newClientNonce()
	if err != nil {
		node.t.Error(err)
		return
	}
	nonce := clientNonce + serverNonce
	serverFirst := "r=" + nonce + ",s=" + base64.StdEncoding.EncodeToString(salt) +
		",i=" + itoa(params.Iterations) + ",k=" + itoa(params.MemoryKiB) + ",l=" + itoa(params.Parallelism)
	if challengeOverride != nil {
		serverFirst = challengeOverride(clientNonce)
	}
	if !node.reply(connection, opening, hoarddbwire.OpAuthChallenge, hoarddbwire.AuthExchangeMessage{Message: serverFirst}) {
		return
	}
	node.challenges.Add(1)

	proofFrame, err := hoarddbwire.ReadFrame(connection)
	if err != nil {
		return
	}
	node.proofs.Add(1)
	var final hoarddbwire.AuthExchangeMessage
	if proofFrame.Op != hoarddbwire.OpAuthProof || codec.Unmarshal(proofFrame.Payload, &final) != nil {
		node.fail(connection, proofFrame, hoarddbwire.AuthFailExchange, "not a proof")
		return
	}
	withoutProof, encodedProof, found := strings.Cut(final.Message, ",p=")
	if !found || withoutProof != clientFinalWithoutProof(nonce) {
		node.fail(connection, proofFrame, hoarddbwire.AuthFailExchange, "the client-final nonce is not the one this server sent")
		return
	}
	proof, err := base64.StdEncoding.Strict().DecodeString(encodedProof)
	message := authMessage(bare, serverFirst, nonce)
	if err != nil || !proofChecks(keys.storedKey, message, proof) {
		node.fail(connection, proofFrame, hoarddbwire.AuthFailCredentials, "invalid username or password")
		return
	}
	if proofReply != nil {
		frame := *proofReply
		frame.ID = proofFrame.ID
		_ = hoarddbwire.WriteFrame(connection, frame)
		return
	}
	serverFinal := "v=" + base64.StdEncoding.EncodeToString(serverSignature(keys.serverKey, message))
	if !node.reply(connection, proofFrame, hoarddbwire.OpAuthOK, authOK(serverFinal)) {
		return
	}
	for {
		frame, err := hoarddbwire.ReadFrame(connection)
		if err != nil {
			return
		}
		if hoarddbwire.WriteFrame(connection, hoarddbwire.Frame{Op: hoarddbwire.OpPong, ID: frame.ID}) != nil {
			return
		}
	}
}

// proofChecks is the server's check: SHA-256(proof XOR ClientSignature)
// equals StoredKey.
func proofChecks(storedKey [keyLen]byte, message, proof []byte) bool {
	if len(proof) != keyLen {
		return false
	}
	signature := hmacSHA256(storedKey[:], message)
	recovered := make([]byte, keyLen)
	for index := range recovered {
		recovered[index] = proof[index] ^ signature[index]
	}
	digest := sha256.Sum256(recovered)
	return subtle.ConstantTimeCompare(digest[:], storedKey[:]) == 1
}

// newTestLogin is a Login for user with the fast, counted derivation.
func newTestLogin(username, password string, now func() time.Time) (*Login, *countingDerive) {
	login := NewLogin(LoginConfig{Username: username, Password: password, ClientName: "auth-test", Now: now})
	counter := &countingDerive{}
	login.derive = counter.derive
	return login, counter
}
