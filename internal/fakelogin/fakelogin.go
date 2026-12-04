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

// Package fakelogin is the server half of the login exchange (scram-argon2id)
// for the driver's fake servers. It is written from the spec, not from the
// driver's own client half in internal/auth, so a fake that logs a client in
// is a second reading of the spec and not the driver agreeing with itself.
//
// It derives each account's keys once per process with the real Argon2id, at
// the smallest work factors the client accepts, and keeps them; the fakes run
// one exchange per connection against them.
package fakelogin

import (
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"strings"
	"sync"

	"golang.org/x/crypto/argon2"

	"github.com/hoarddb/hoarddb-go/hoarddbwire"
	"github.com/hoarddb/hoarddb-go/internal/codec"
)

// The work factors every fake account is derived at: the floor of the client's
// window, so a test pays the least a real login costs.
const (
	memoryKiB   = 65536
	iterations  = 3
	parallelism = 4
)

// defaultSalt is the salt of an account For makes; a fake needs no
// uniqueness.
var defaultSalt = []byte("hoarddb-fake-salt-16")

// CredentialsText is the server's CREDENTIALS sentence (spec section 4.5).
const CredentialsText = "invalid username or password. Check both; if the password was changed, connect with the new one; " +
	"an administrator can set a new one with 'alter user <name> password'"

// Errors Serve returns after it has answered the client.
var (
	// ErrNotAnExchange is an opening frame that is not an AUTH opening the
	// exchange; Serve answered it AUTH_FAIL EXCHANGE.
	ErrNotAnExchange = errors.New("the opening frame is not an AUTH that opens the login exchange")
	// ErrBadProof is a client-final whose proof does not check, or a login as
	// another user; Serve answered it AUTH_FAIL CREDENTIALS.
	ErrBadProof = errors.New("the client-final's proof does not check")
)

// Account is one user a fake logs in.
type Account struct {
	username  string
	salt      []byte
	storedKey []byte
	serverKey []byte
}

var (
	accountsMu sync.Mutex
	accounts   = map[[3]string]*Account{}
)

// For returns the account username with password, deriving its keys the first
// time this process asks for that pair.
func For(username, password string) *Account { return ForSalt(username, password, defaultSalt) }

// ForSalt is For with the account's salt chosen: a fake node that has not
// applied a password change challenges with the old salt, a node that has
// with the new one.
func ForSalt(username, password string, salt []byte) *Account {
	accountsMu.Lock()
	defer accountsMu.Unlock()
	key := [3]string{username, password, string(salt)}
	if account, found := accounts[key]; found {
		return account
	}
	salted := argon2.IDKey([]byte(password), salt, iterations, memoryKiB, parallelism, 32)
	clientKey := mac(salted, "Client Key")
	stored := sha256.Sum256(clientKey)
	account := &Account{username: username, salt: salt, storedKey: stored[:], serverKey: mac(salted, "Server Key")}
	accounts[key] = account
	return account
}

// Login is one exchange Serve ran to a correct proof.
type Login struct {
	// Opening is the client's AUTH frame and Request its payload.
	Opening hoarddbwire.Frame
	Request hoarddbwire.AuthExchangeRequest
	// Proof is the client-final frame, which the caller answers: AUTH_OK with
	// [Login.Response], or an AUTH_FAIL.
	Proof hoarddbwire.Frame
	// ServerFinal is the server's own proof, "v=" and the ServerSignature.
	ServerFinal string
}

// Response is the AUTH_OK payload that proves the server, advertising
// capabilities.
func (login *Login) Response(capabilities ...string) hoarddbwire.AuthResponse {
	return hoarddbwire.AuthResponse{
		Success: true, ProtocolVersion: 1, ServerVersion: "fake-1.3", Capabilities: capabilities, ServerFinal: login.ServerFinal,
	}
}

// Serve runs the server half of the exchange on conn: it reads the opening
// AUTH, answers with a challenge, reads the client-final and checks its proof.
// It answers a frame that breaks the exchange (EXCHANGE) or a proof that does
// not check (CREDENTIALS) itself and returns the error; on success it returns
// the Login and the caller answers the proof frame.
func (account *Account) Serve(conn io.ReadWriter) (*Login, error) {
	opening, err := hoarddbwire.ReadFrame(conn)
	if err != nil {
		return nil, fmt.Errorf("reading the opening AUTH: %w", err)
	}
	return account.ServeOpening(conn, opening)
}

// ServeOpening is Serve for a caller that has read the opening frame itself:
// a fake that hands each frame to a test's hooks before it answers.
func (account *Account) ServeOpening(conn io.ReadWriter, opening hoarddbwire.Frame) (*Login, error) {
	var err error
	login := &Login{Opening: opening}
	if opening.Op != hoarddbwire.OpAuth || codec.Unmarshal(opening.Payload, &login.Request) != nil ||
		login.Request.Mechanism != hoarddbwire.MechanismScramArgon2id || !strings.HasPrefix(login.Request.Message, "n,,") {
		return nil, refuse(conn, opening, hoarddbwire.AuthFailExchange, "the login exchange was refused: the opening frame is not a scram-argon2id client-first", ErrNotAnExchange)
	}
	bare := strings.TrimPrefix(login.Request.Message, "n,,")
	name, clientNonce, found := strings.Cut(strings.TrimPrefix(bare, "n="), ",r=")
	if !found || !strings.HasPrefix(bare, "n=") || clientNonce == "" {
		return nil, refuse(conn, opening, hoarddbwire.AuthFailExchange, "the login exchange was refused: the client-first is malformed", ErrNotAnExchange)
	}
	serverNonce := make([]byte, 24)
	if _, err := rand.Read(serverNonce); err != nil {
		return nil, fmt.Errorf("drawing the server nonce: %w", err)
	}
	nonce := clientNonce + base64.StdEncoding.EncodeToString(serverNonce)
	serverFirst := fmt.Sprintf("r=%s,s=%s,i=%d,k=%d,l=%d", nonce, base64.StdEncoding.EncodeToString(account.salt), iterations, memoryKiB, parallelism)
	if err := write(conn, opening, hoarddbwire.OpAuthChallenge, hoarddbwire.AuthExchangeMessage{Message: serverFirst}); err != nil {
		return nil, err
	}
	if login.Proof, err = hoarddbwire.ReadFrame(conn); err != nil {
		return nil, fmt.Errorf("reading the client-final: %w", err)
	}
	var final hoarddbwire.AuthExchangeMessage
	if login.Proof.Op != hoarddbwire.OpAuthProof || codec.Unmarshal(login.Proof.Payload, &final) != nil {
		return nil, refuse(conn, login.Proof, hoarddbwire.AuthFailExchange, "the login exchange was refused: the second frame is not a client-final", ErrNotAnExchange)
	}
	withoutProof, encodedProof, found := strings.Cut(final.Message, ",p=")
	if !found || withoutProof != "c=biws,r="+nonce {
		return nil, refuse(conn, login.Proof, hoarddbwire.AuthFailExchange, "the login exchange was refused: the client-final nonce is not the one this server sent", ErrNotAnExchange)
	}
	message := []byte(bare + "," + serverFirst + "," + withoutProof)
	if !account.proofChecks(unescape(name), encodedProof, message) {
		return nil, refuse(conn, login.Proof, hoarddbwire.AuthFailCredentials, CredentialsText, ErrBadProof)
	}
	login.ServerFinal = "v=" + base64.StdEncoding.EncodeToString(hmacOf(account.serverKey, message))
	return login, nil
}

// proofChecks is RFC 5802's verification: the proof XOR ClientSignature is a
// ClientKey whose hash is StoredKey.
func (account *Account) proofChecks(name, encodedProof string, message []byte) bool {
	proof, err := base64.StdEncoding.Strict().DecodeString(encodedProof)
	if err != nil || len(proof) != sha256.Size || name != account.username {
		return false
	}
	signature := hmacOf(account.storedKey, message)
	for index := range proof {
		proof[index] ^= signature[index]
	}
	digest := sha256.Sum256(proof)
	return hmac.Equal(digest[:], account.storedKey)
}

func unescape(saslname string) string {
	return strings.NewReplacer("=2C", ",", "=3D", "=").Replace(saslname)
}

// refuse answers request with AUTH_FAIL and returns cause.
func refuse(conn io.Writer, request hoarddbwire.Frame, reason hoarddbwire.AuthFailReason, message string, cause error) error {
	if err := write(conn, request, hoarddbwire.OpAuthFail, map[string]any{"reason": int32(reason), "message": message}); err != nil {
		return errors.Join(cause, err)
	}
	return cause
}

func write(conn io.Writer, request hoarddbwire.Frame, op hoarddbwire.Opcode, payload any) error {
	encoded, err := codec.Marshal(payload)
	if err != nil {
		return fmt.Errorf("encoding the %s payload: %w", op, err)
	}
	if err := hoarddbwire.WriteFrame(conn, hoarddbwire.Frame{Op: op, ID: request.ID, Payload: encoded}); err != nil {
		return fmt.Errorf("writing %s: %w", op, err)
	}
	return nil
}

func mac(key []byte, label string) []byte { return hmacOf(key, []byte(label)) }

func hmacOf(key, message []byte) []byte {
	digest := hmac.New(sha256.New, key)
	digest.Write(message)
	return digest.Sum(nil)
}
