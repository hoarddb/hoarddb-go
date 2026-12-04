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
	"fmt"
	"sync"
	"time"

	"github.com/hoarddb/hoarddb-go/hoarddbwire"
	"github.com/hoarddb/hoarddb-go/internal/codec"
)

// lagGrace is how long a node may challenge with a salt other than the one the
// keys were derived at before the Login concludes the password changed: a
// follower that applies a committed password change a moment late fails one
// dial, not the session. The same foreign salt from a second node ends it at
// once.
const lagGrace = 5 * time.Second

// PasswordChangedError ends a Login whose keys no longer fit the account: the
// same foreign salt was seen again after the grace, or from a second node.
// Nothing can be derived again, because the password is gone.
type PasswordChangedError struct {
	Username string
}

func (err *PasswordChangedError) Error() string {
	return fmt.Sprintf("the password for user %q changed; reconnect with the new password (create a new Client with it)", err.Username)
}

// ServerProofError ends a Login when a node's AUTH_OK does not prove that the
// node holds the account's credential.
type ServerProofError struct {
	Address  string
	Username string
	// Detail is what was wrong with the server-final.
	Detail string
}

func (err *ServerProofError) Error() string {
	return fmt.Sprintf("the server at %s could not prove it holds the credential of user %q (%s); it is not the hoarddb node it claims to be, "+
		"or its user store is damaged. Nothing was sent after the login", err.Address, err.Username, err.Detail)
}

// LaggingNodeError is a challenge whose salt or work factors differ from the
// ones the Login derived at, seen for the first time. Only this dial fails:
// the node may not have applied the account's latest change yet.
type LaggingNodeError struct {
	Address  string
	Username string
}

func (err *LaggingNodeError) Error() string {
	return fmt.Sprintf("the server at %s challenged the login of user %q with a salt other than the one this client derived its keys at; "+
		"the node may not have applied the account's latest change yet, so no proof was sent. Retry in a moment or use another node", err.Address, err.Username)
}

// ChallengeRefusedError is a server-first message this client will not answer:
// malformed, not extending the client's nonce, or outside the work factors the
// client derives at. Nothing was derived or sent.
type ChallengeRefusedError struct {
	Address string
	Detail  string
}

func (err *ChallengeRefusedError) Error() string {
	return fmt.Sprintf("the server at %s sent a login challenge this driver refuses, so nothing was derived or sent: %s", err.Address, err.Detail)
}

// LoginConfig creates a [Login].
type LoginConfig struct {
	Username string
	// Password is copied at NewLogin. The Login wipes its copy after its one
	// derivation; it cannot wipe the caller's string.
	Password string
	// ClientName is sent as the client field of the opening AUTH, for the
	// server's logs.
	ClientName string
	// Now exists so tests can control time; nil means time.Now.
	Now func() time.Time
	// OnDerive, when set, is called once before each Argon2id derivation, so a
	// test of a package that only holds a Login can count them.
	OnDerive func()
}

// Login is a client's credential for the challenge-response login
// (scram-argon2id). It derives the account's keys once, at the first
// challenge, and wipes the password; every later connection, to any node,
// proves itself with the kept keys. A connection is handed out only after the
// node's server-final proves the node holds the account's credential. It is
// safe for concurrent use.
//
// A Login ends, and every later Open returns the same error without dialling,
// when a server refuses its credentials, its exchange or its protocol, when a
// server fails to prove it holds the credential, or when the password changed.
type Login struct {
	username    string
	usernameErr error
	// noPassword is a Login made without a password: it can never log in.
	noPassword bool
	clientName string
	now        func() time.Time
	// newNonce and derive are seams for the tests: a fixed nonce for the
	// vectors, and a counting or fast derivation.
	newNonce func() (string, error)
	derive   func(password, salt []byte, params Params) [keyLen]byte
	onDerive func()

	// deriveSlot is the one derivation: the dial that takes it derives, the
	// others wait and use its keys. A channel, so a waiter can give up with its
	// context.
	deriveSlot chan struct{}

	mu        sync.Mutex
	password  []byte
	keys      *derivedKeys
	sighting  *foreignSighting
	ended     error
	held      *Rejection
	holdUntil time.Time
}

// derivedKeys are the keys of the one derivation and the challenge they fit.
type derivedKeys struct {
	salt   []byte
	params Params
	keys   scramKeys
}

func (derived *derivedKeys) fits(offered challenge) bool {
	return bytes.Equal(derived.salt, offered.salt) && derived.params == offered.params
}

// foreignSighting is the first challenge with a salt or work factors other
// than the derived ones, and where it came from.
type foreignSighting struct {
	salt    []byte
	params  Params
	address string
	at      time.Time
}

func (sighting *foreignSighting) matches(offered challenge) bool {
	return bytes.Equal(sighting.salt, offered.salt) && sighting.params == offered.params
}

// NewLogin returns a Login. One Login serves every connection of a client.
func NewLogin(config LoginConfig) *Login {
	login := &Login{
		username:    config.Username,
		usernameErr: checkUsername(config.Username),
		noPassword:  config.Password == "",
		clientName:  config.ClientName,
		now:         config.Now,
		newNonce:    newClientNonce,
		derive:      deriveSaltedPassword,
		onDerive:    config.OnDerive,
		deriveSlot:  make(chan struct{}, 1),
		password:    []byte(config.Password),
	}
	if login.now == nil {
		login.now = time.Now
	}
	return login
}

// String omits the credentials, so a Login is safe to log.
func (login *Login) String() string { return fmt.Sprintf("auth.Login{user=%q}", login.username) }

// GoString is String, so %#v does not print the fields.
func (login *Login) GoString() string { return login.String() }

// Format is String under every verb: without it %d, %x and %+v of a nested
// value would print the fields. A short write to the fmt.State has no one to
// report to, so its error is not checked.
func (login *Login) Format(state fmt.State, _ rune) { _, _ = fmt.Fprint(state, login.String()) }

// String omits the password, so a LoginConfig is safe to log.
func (config LoginConfig) String() string {
	return fmt.Sprintf("auth.LoginConfig{user=%q, password=%s}", config.Username, redact(config.Password))
}

// GoString is String, so %#v does not print the fields.
func (config LoginConfig) GoString() string { return config.String() }

// Format is String under every verb, see [Login.Format].
func (config LoginConfig) Format(state fmt.State, _ rune) { _, _ = fmt.Fprint(state, config.String()) }

// Username is the user the Login logs in as.
func (login *Login) Username() string { return login.username }

// Open dials a connection with dial and runs the login exchange on it,
// returning the connection once the server has proved itself. Open closes a
// connection it does not return.
//
// After the Login has ended, Open returns why without dialling; within a while
// of RATE_LIMITED it returns [HoldingOffError] without dialling.
func (login *Login) Open(ctx context.Context, dial func(context.Context) (*hoarddbwire.Conn, error)) (*hoarddbwire.Conn, Info, error) {
	if err := login.refusedBefore(); err != nil {
		return nil, Info{}, err
	}
	conn, err := dial(ctx)
	if err != nil {
		return nil, Info{}, err
	}
	greeting, err := login.exchange(ctx, conn, conn.RemoteAddr().String())
	if err != nil {
		_ = conn.Close()
		return nil, Info{}, err
	}
	return conn, greeting, nil
}

// Exchanger is a connection a login exchange runs on: Do sends one frame and
// returns the frame that answers it, an AUTH_FAIL or an ERROR included, with a
// nil error ([hoarddbwire.Conn.Do] is one). Nothing else may use the
// connection until the exchange returns.
type Exchanger interface {
	Do(ctx context.Context, op hoarddbwire.Opcode, request, response any) (hoarddbwire.Frame, error)
}

// Ready is nil when the Login would run an exchange now, and otherwise the
// error Open would return without dialling: a Login that ended, or one holding
// off after RATE_LIMITED. A caller that dials by itself asks it first, so an
// ended Login costs no connection.
func (login *Login) Ready() error { return login.refusedBefore() }

// Exchange runs the login exchange on conn, a connection the caller dialled to
// address, and returns what the server told it once the server has proved
// itself. It does not close conn. Like Open, it refuses at once when the Login
// is not Ready.
func (login *Login) Exchange(ctx context.Context, conn Exchanger, address string) (Info, error) {
	if err := login.refusedBefore(); err != nil {
		return Info{}, err
	}
	return login.exchange(ctx, conn, address)
}

// refusedBefore is the error for a dial the Login will not make.
func (login *Login) refusedBefore() error {
	switch {
	case login.usernameErr != nil:
		return fmt.Errorf("the user %q cannot log in: %w", login.username, login.usernameErr)
	case login.noPassword:
		return ErrNoCredentials
	}
	login.mu.Lock()
	defer login.mu.Unlock()
	switch {
	case login.ended != nil:
		return login.ended
	case login.held != nil && login.now().Before(login.holdUntil):
		return &HoldingOffError{Until: login.holdUntil, Refused: login.held}
	}
	return nil
}

// exchange runs the two round trips of the login on conn.
func (login *Login) exchange(ctx context.Context, conn Exchanger, address string) (Info, error) {
	clientNonce, err := login.newNonce()
	if err != nil {
		return Info{}, err
	}
	bare := clientFirstBare(login.username, clientNonce)
	reply, err := conn.Do(ctx, hoarddbwire.OpAuth, hoarddbwire.AuthExchangeRequest{
		Mechanism:       hoarddbwire.MechanismScramArgon2id,
		Message:         gs2Header + bare,
		ProtocolVersion: protocolVersion,
		Capabilities:    []string{},
		Client:          login.clientName,
	}, nil)
	if err != nil {
		return Info{}, err
	}
	if reply.Op != hoarddbwire.OpAuthChallenge {
		return Info{}, login.refused(reply)
	}
	var serverFirst hoarddbwire.AuthExchangeMessage
	if err := codec.Unmarshal(reply.Payload, &serverFirst); err != nil {
		return Info{}, &ChallengeRefusedError{Address: address, Detail: fmt.Sprintf("its payload does not decode (%v)", err)}
	}
	offered, err := parseServerFirst(serverFirst.Message, clientNonce)
	if err != nil {
		return Info{}, &ChallengeRefusedError{Address: address, Detail: err.Error()}
	}
	derived, err := login.keysFor(ctx, address, offered)
	if err != nil {
		return Info{}, err
	}
	message := authMessage(bare, serverFirst.Message, offered.nonce)
	reply, err = conn.Do(ctx, hoarddbwire.OpAuthProof, hoarddbwire.AuthExchangeMessage{
		Message: clientFinal(offered.nonce, clientProof(derived.keys, message)),
	}, nil)
	if err != nil {
		return Info{}, err
	}
	if reply.Op != hoarddbwire.OpAuthOK {
		return Info{}, login.refused(reply)
	}
	info, err := login.accepted(address, derived.keys.serverKey, message, reply.Payload)
	if err != nil {
		return Info{}, err
	}
	// A proven login on the derived salt says the password has not changed
	// since the sighting, so the sighting was a lagging node's, and a later
	// lagging node serving the same old salt starts its own grace (spec
	// section 17 item 2).
	login.mu.Lock()
	login.sighting = nil
	login.mu.Unlock()
	return info, nil
}

// serverFinalOnly is the one field of AUTH_OK read before the server has
// proved itself.
type serverFinalOnly struct {
	ServerFinal string `bson:"server_final"`
}

// accepted checks AUTH_OK's server-final against serverKey and only then reads
// the rest of the reply: an unproven reply is never adopted.
func (login *Login) accepted(address string, serverKey [keyLen]byte, message, payload []byte) (Info, error) {
	var proofField serverFinalOnly
	if err := codec.Unmarshal(payload, &proofField); err != nil {
		return Info{}, login.end(&ServerProofError{Address: address, Username: login.username, Detail: fmt.Sprintf("its AUTH_OK does not decode: %v", err)})
	}
	if proofField.ServerFinal == "" {
		return Info{}, login.end(&ServerProofError{Address: address, Username: login.username, Detail: "its AUTH_OK carries no server_final"})
	}
	signature, err := parseServerFinal(proofField.ServerFinal)
	if err != nil {
		return Info{}, login.end(&ServerProofError{Address: address, Username: login.username, Detail: err.Error()})
	}
	if !serverSignatureChecks(serverKey, message, signature) {
		return Info{}, login.end(&ServerProofError{Address: address, Username: login.username, Detail: "its server_final does not check against this login's keys"})
	}
	var response hoarddbwire.AuthResponse
	if err := codec.Unmarshal(payload, &response); err != nil {
		return Info{}, fmt.Errorf("reading the AUTH_OK of %s: %w", address, err)
	}
	if !response.Success {
		return Info{}, &Rejection{Username: login.username, Method: hoarddbwire.MechanismScramArgon2id, Message: response.Message}
	}
	return Info{ServerVersion: response.ServerVersion, ProtocolVersion: response.ProtocolVersion, Capabilities: response.Capabilities,
		PasswordMinLength: response.PasswordMinLength}, nil
}

// keysFor is the keys to answer offered with: derived now when this is the
// first challenge, the kept ones when offered fits them, or a refusal of this
// dial when it does not.
func (login *Login) keysFor(ctx context.Context, address string, offered challenge) (*derivedKeys, error) {
	login.mu.Lock()
	derived := login.keys
	login.mu.Unlock()
	if derived == nil {
		var err error
		if derived, err = login.deriveOnce(ctx, offered); err != nil {
			return nil, err
		}
	}
	if derived.fits(offered) {
		return derived, nil
	}
	return nil, login.foreignSalt(address, offered)
}

// deriveOnce runs the Login's one derivation at offered, under the slot, and
// wipes the password. A dial that waited while another derived uses its keys.
func (login *Login) deriveOnce(ctx context.Context, offered challenge) (*derivedKeys, error) {
	select {
	case login.deriveSlot <- struct{}{}:
	case <-ctx.Done():
		return nil, fmt.Errorf("waiting for the login of user %q to derive its keys: %w", login.username, ctx.Err())
	}
	defer func() { <-login.deriveSlot }()
	login.mu.Lock()
	if login.ended != nil || login.keys != nil {
		ended, derived := login.ended, login.keys
		login.mu.Unlock()
		if ended != nil {
			return nil, ended
		}
		return derived, nil
	}
	password := login.password
	login.password = nil
	login.mu.Unlock()

	if login.onDerive != nil {
		login.onDerive()
	}
	salted := login.derive(password, offered.salt, offered.params)
	clear(password)
	derived := &derivedKeys{salt: bytes.Clone(offered.salt), params: offered.params, keys: keysFromSaltedPassword(salted)}
	clear(salted[:])
	login.mu.Lock()
	login.keys = derived
	login.mu.Unlock()
	return derived, nil
}

// foreignSalt answers a challenge that does not fit the derived keys. The
// first sighting fails this dial only. The same foreign salt and work factors
// again after lagGrace, or from a second node, mean the password changed, and
// end the Login. Nothing is derived on either path: the password is gone.
func (login *Login) foreignSalt(address string, offered challenge) error {
	login.mu.Lock()
	defer login.mu.Unlock()
	now := login.now()
	seen := login.sighting
	if seen != nil && seen.matches(offered) && (now.Sub(seen.at) >= lagGrace || seen.address != address) {
		login.endLocked(&PasswordChangedError{Username: login.username})
		return login.ended
	}
	if seen == nil || !seen.matches(offered) {
		login.sighting = &foreignSighting{salt: bytes.Clone(offered.salt), params: offered.params, address: address, at: now}
	}
	return &LaggingNodeError{Address: address, Username: login.username}
}

// refused turns a reply that is not the next step of the exchange into an
// error. CREDENTIALS, EXCHANGE and PROTOCOL_MISMATCH end the Login: the same
// keys would be refused again, and every refusal counts toward locking the
// address out. RATE_LIMITED holds logins off; anything else fails this dial.
func (login *Login) refused(reply hoarddbwire.Frame) error {
	switch reply.Op {
	case hoarddbwire.OpAuthFail:
		failure := hoarddbwire.DecodeAuthFail(reply.Payload)
		rejection := &Rejection{Username: login.username, Method: hoarddbwire.MechanismScramArgon2id, Reason: failure.Reason, Message: failure.Message}
		switch failure.Reason {
		case hoarddbwire.AuthFailCredentials, hoarddbwire.AuthFailExchange, hoarddbwire.AuthFailProtocolMismatch:
			login.mu.Lock()
			login.endLocked(&EndedError{Refused: rejection})
			login.mu.Unlock()
		case hoarddbwire.AuthFailRateLimited:
			login.mu.Lock()
			login.held, login.holdUntil = rejection, login.now().Add(rateLimitedHold)
			login.mu.Unlock()
		}
		return rejection
	case hoarddbwire.OpError:
		return &UnexpectedReplyError{Op: reply.Op, Response: hoarddbwire.DecodeError(reply.Payload)}
	default:
		return &UnexpectedReplyError{Op: reply.Op}
	}
}

// end ends the Login with reason unless it has already ended, and returns
// what it ended with.
func (login *Login) end(reason error) error {
	login.mu.Lock()
	defer login.mu.Unlock()
	login.endLocked(reason)
	return login.ended
}

// endLocked is end with mu held. An ended Login never derives, so a password
// not yet derived from is wiped too.
func (login *Login) endLocked(reason error) {
	if login.ended != nil {
		return
	}
	login.ended = reason
	clear(login.password)
	login.password = nil
}
