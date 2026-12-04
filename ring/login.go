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
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"strings"
	"syscall"

	"github.com/hoarddb/hoarddb-bson/bson"

	"github.com/hoarddb/hoarddb-go/hoarddbwire"
	"github.com/hoarddb/hoarddb-go/internal/auth"
)

// Login is one account's credential for the challenge-response login (scram-argon2id). It
// derives the account's keys with Argon2id once, at the first challenge any node sends, and
// wipes its copy of the password at once; every later connection, to any member and from any
// Client that shares it, proves itself with the kept keys. A connection is used only after the
// node has proved that it holds the account's credential.
//
// Make one Login per account per process and pass it to every Client as [Options.Login]:
// Argon2id costs about 100 ms and 64 MiB per derivation, which a Login pays once. A Client given
// User and Password makes a Login of its own.
//
// A Login ends, and every later dial with it fails at once without a round trip, when a server
// refuses its credentials, when a server cannot prove it holds the account's credential
// ([ErrServerProofFailed]), or when the password changed ([ErrPasswordChanged]). Make a new
// Login, with the new password, to log in again. A Login is safe for concurrent use.
type Login struct {
	inner *auth.Login
}

// loginOnDerive, when set, is called before each derivation of every Login made after it is
// set; the tests count derivations with it.
var loginOnDerive func()

// NewLogin returns the Login of user with password. It copies the password, and wipes its copy
// after the one derivation or when the Login ends first; it cannot wipe the caller's string.
func NewLogin(user, password string) *Login {
	return &Login{inner: auth.NewLogin(auth.LoginConfig{Username: user, Password: password, ClientName: clientName, OnDerive: loginOnDerive})}
}

// User is the account the Login logs in as.
func (login *Login) User() string { return login.inner.Username() }

// String names the account and never the password.
func (login *Login) String() string {
	return fmt.Sprintf("ring.Login{user=%q}", login.inner.Username())
}

// ErrPasswordChanged is the end of a Login whose keys no longer fit the account: two members,
// or one member for longer than the 5 s a member may take to apply a change, challenged with a
// salt other than the one the keys were derived at. Create a new Login, or a new Client, with
// the new password.
var ErrPasswordChanged = errors.New("ring: the account's password changed")

// ErrServerProofFailed is the end of a Login when a node's AUTH_OK did not prove that the node
// holds the account's credential: it is not the hoardDB node it claims to be, or its user store
// is damaged. Nothing is sent on such a connection.
var ErrServerProofFailed = errors.New("ring: the server did not prove it holds the account's credential")

// errLoginWaits marks a dial the Login failed without saying anything about the member: a node
// that has not applied the account's latest change yet, or the hold after RATE_LIMITED. The
// redial ladder advances; the member's status does not change.
var errLoginWaits = errors.New("ring: the login waits")

// loginError is a failed login: its text is the Login's, and it matches each of kinds with
// errors.Is as well as the Login's own error with errors.As.
type loginError struct {
	text  string
	cause error
	kinds []error
}

func (err *loginError) Error() string { return err.text }

// Unwrap returns the Login's error and the sentinels the failure matches.
func (err *loginError) Unwrap() []error { return append([]error{err.cause}, err.kinds...) }

// loginFailure is what a dial reports for err, a failure of login's exchange with addr: final
// for the Client when the Login ended, a wait when the Login holds off or met a lagging node,
// and a failed dial otherwise.
func loginFailure(login *Login, addr string, err error) error {
	var changed *auth.PasswordChangedError
	var proof *auth.ServerProofError
	var lagging *auth.LaggingNodeError
	var holding *auth.HoldingOffError
	user := login.User()
	switch {
	case errors.As(err, &changed):
		return &loginError{text: "ring: " + err.Error(), cause: err, kinds: []error{ErrPasswordChanged, errAuthRejected}}
	case errors.As(err, &proof):
		return &loginError{text: "ring: " + err.Error(), cause: err, kinds: []error{ErrServerProofFailed, errAuthRejected}}
	case errors.As(err, &lagging), errors.As(err, &holding):
		return &loginError{text: "ring: " + err.Error(), cause: err, kinds: []error{errLoginWaits}}
	case errors.Is(err, ErrTooManyConnections):
		return err
	}
	if login.inner.Ready() != nil {
		// The Login ended on this refusal: the same keys would be refused again.
		return &loginError{text: fmt.Sprintf("ring: %s: %v. Check the user name and the password in Options (user %q)", addr, err, user),
			cause: err, kinds: []error{errAuthRejected}}
	}
	return fmt.Errorf("ring: logging in to %s as %q: %w", addr, user, err)
}

// frameConn is the connection a login exchange runs on before the connection's reader starts:
// Do writes one frame and reads the next one itself. The transport's refusals are read here and
// returned as errors, the per-address connection limit as ErrTooManyConnections; AUTH_FAIL and
// the exchange's own frames are returned to the exchange as they came.
type frameConn struct {
	conn   net.Conn
	reader *bufio.Reader
	addr   string
	user   string
}

// Do sends request as op and returns the frame that answers it.
func (c *frameConn) Do(ctx context.Context, op hoarddbwire.Opcode, request, response any) (hoarddbwire.Frame, error) {
	body, err := bson.Marshal(request)
	if err != nil {
		return hoarddbwire.Frame{}, fmt.Errorf("ring: encoding the %s frame of the login: %w", op, err)
	}
	id, err := hoarddbwire.NewRequestID()
	if err != nil {
		return hoarddbwire.Frame{}, fmt.Errorf("ring: making the login's request id: %w", err)
	}
	if err := hoarddbwire.WriteFrame(c.conn, hoarddbwire.Frame{Op: op, ID: id, Payload: body}); err != nil {
		return hoarddbwire.Frame{}, fmt.Errorf("ring: sending the login to %s: %w", c.addr, err)
	}
	reply, err := hoarddbwire.ReadFrame(c.reader)
	if err != nil {
		hint := ""
		if errors.Is(err, io.EOF) || errors.Is(err, syscall.ECONNRESET) {
			hint = ". If the server closed the connection without a word it may be refusing connections from this host past its limit " +
				"(HOARDDB_TCP_MAX_CONNS_PER_IP, 64 by default): " + capFix
		}
		return hoarddbwire.Frame{}, fmt.Errorf("ring: reading the login reply from %s: %w%s", c.addr, err, hint)
	}
	if reply.Op == hoarddbwire.OpError {
		if message, ok := capRefusal(reply.Payload); ok {
			return hoarddbwire.Frame{}, fmt.Errorf("ring: %s refused this connection (%w): %s. %s", c.addr, ErrTooManyConnections, strings.TrimSuffix(message, "; retry shortly"), capFix)
		}
		return hoarddbwire.Frame{}, fmt.Errorf("ring: %s refused the login of user %q: %w", c.addr, c.user, refusalError(reply.Payload))
	}
	if response != nil && len(reply.Payload) > 0 {
		if err := bson.Unmarshal(reply.Payload, response); err != nil {
			return hoarddbwire.Frame{}, fmt.Errorf("ring: decoding the login reply from %s: %w", c.addr, err)
		}
	}
	return reply, nil
}
