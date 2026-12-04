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

// Package auth holds a client's credential and runs the login exchange
// (scram-argon2id) that must open every connection.
//
// A [Login] derives the account's keys once, with Argon2id at the first
// challenge, and wipes its copy of the password; every connection, to any
// node, proves itself with the kept keys and checks the node's own proof
// before it is used. A refused login is never retried: a failed login in a
// loop is the credential-stuffing pattern the server's limiter exists to stop.
package auth

import (
	"errors"
	"fmt"
	"time"

	"github.com/hoarddb/hoarddb-go/hoarddbwire"
)

// protocolVersion is the ALPN major sent in the opening AUTH.
const protocolVersion = 1

// ErrNoCredentials is a Login made without a password.
var ErrNoCredentials = errors.New("no password to log in with")

// Rejection is a server's refusal of a login.
type Rejection struct {
	// Username the attempt was made as.
	Username string
	// Method is the login mechanism, scram-argon2id.
	Method string
	// Reason is the server's reason code. Zero means the server answered
	// AUTH_OK with success false.
	Reason hoarddbwire.AuthFailReason
	// Message is the server's sentence, verbatim.
	Message string
}

func (rejection *Rejection) Error() string {
	reason := rejection.Reason.String()
	if rejection.Reason == 0 {
		reason = "not successful"
	}
	return fmt.Sprintf("the server refused the %s login for %q (%s): %s", rejection.Method, rejection.Username, reason, rejection.Message)
}

// rateLimitedHold is how long a Login sends no AUTH after the server answered
// RATE_LIMITED. The refusal checked no credential, so the Login is not ended;
// but the address is refused for up to a minute after repeated failures, and a
// login every time a pool wants a connection is the loop handbook/auth.md
// section 4 forbids.
const rateLimitedHold = 5 * time.Second

// EndedError is an Open after the server refused this Login's credentials
// (CREDENTIALS), its exchange (EXCHANGE) or its protocol (PROTOCOL_MISMATCH).
// The Login runs no exchange again: the same keys would be refused again, and
// each refusal counts toward locking the address out. Refused is the original
// refusal.
type EndedError struct {
	Refused *Rejection
}

func (err *EndedError) Error() string {
	return fmt.Sprintf("the %s login for %q was refused earlier and is not sent again: %v", err.Refused.Method, err.Refused.Username, err.Refused)
}

// Unwrap returns the original refusal.
func (err *EndedError) Unwrap() error { return err.Refused }

// HoldingOffError is an Open within rateLimitedHold of a RATE_LIMITED refusal.
// No AUTH is sent until Until.
type HoldingOffError struct {
	Until   time.Time
	Refused *Rejection
}

func (err *HoldingOffError) Error() string {
	return fmt.Sprintf("holding off logins until %s after: %v", err.Until.Format(time.RFC3339), err.Refused)
}

// Unwrap returns the RATE_LIMITED refusal.
func (err *HoldingOffError) Unwrap() error { return err.Refused }

// UnexpectedReplyError is an answer to AUTH that is neither AUTH_OK nor
// AUTH_FAIL.
type UnexpectedReplyError struct {
	Op hoarddbwire.Opcode
	// Response is the decoded error, set when Op is OpError.
	Response hoarddbwire.ErrorResponse
}

func (err *UnexpectedReplyError) Error() string {
	if err.Op == hoarddbwire.OpError {
		return fmt.Sprintf("the server answered AUTH with an error (%s): %s", err.Response.Code, err.Response.Message)
	}
	return fmt.Sprintf("the server answered AUTH with an unexpected %s frame", err.Op)
}

// Info is what the server told a connection at login.
type Info struct {
	ServerVersion   string
	ProtocolVersion uint32
	Capabilities    []string
	// PasswordMinLength is the shortest new password the server accepts, 0
	// when it reported none.
	PasswordMinLength int32
}

func redact(secret string) string {
	if secret == "" {
		return "unset"
	}
	return "***"
}
