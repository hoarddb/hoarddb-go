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
	"errors"
	"fmt"
	"time"

	ringwire "github.com/hoarddb/hoarddb-wire"

	"github.com/hoarddb/hoarddb-go/hoarddbwire"
)

// ErrNotFound is returned (wrapped, so test it with errors.Is) when a single-value read
// finds nothing: a Get of a missing document, a Pop of an empty store, a Take of an absent
// key. List-shaped reads (Peek, StoreList, List) answer an empty result instead.
var ErrNotFound = errors.New("ring: not found")

// ErrTooManyConnections is returned (wrapped, so test it with errors.Is) by [Dial], and by
// a call that redials, when the server refuses the connection because this host holds as
// many as it admits (HOARDDB_TCP_MAX_CONNS_PER_IP, 64 by default). The message names the fix.
var ErrTooManyConnections = errors.New("ring: too many connections from this host")

// Error is a refusal: the ring code and the message, which names the fix. The server sends most of them.
// This client makes the rest itself, before it sends anything, when it can see that the request is wrong: a
// field the bucket does not declare (FIELD_TYPE), or an argument no server takes (INVALID_ARGUMENT). The code
// is the one the server gives for the same mistake, so a program needs one test for both.
//
// Detail is set for the codes that define one (NOT_OWNER, STALE_EPOCH, OWNER_DOWN,
// NO_QUORUM, LEASE_LAPSED, RF_UNSUPPORTED, and NOT_FOUND of an expired document).
type Error struct {
	// Code is the ring code of the refusal.
	Code ringwire.Code
	// Message is the server's text.
	Message string
	// Detail is the structured detail of the code, or nil.
	Detail *ringwire.Detail
	// Outcome is what the server said about the write this refusal answers, from the
	// write_outcome member of the error frame: [ringwire.WriteNotApplied] (nothing was written),
	// [ringwire.WriteApplied] (the write took its position) or [ringwire.WriteUnknown]. It is empty
	// when the server did not say: an older node, a read, an admin command, a list or a get-many,
	// and every refusal whose code is its own contract. Empty is never "not applied". Read it with
	// [WriteOutcomeOf].
	//
	// The word describes the one frame it came on. A call that sent its request more than once
	// reports the least certain word of all its sends (unknown over applied over not_applied).
	Outcome ringwire.WriteOutcome
	// cause is the error behind a refusal this client made, or nil.
	cause error
}

// refuse is the refusal of a request this client did not send because it is wrong. The format takes %w.
func refuse(code ringwire.Code, format string, args ...any) error {
	text := fmt.Errorf(format, args...)
	return &Error{Code: code, Message: text.Error(), cause: errors.Unwrap(text)}
}

// unreadable is the error of an answer that arrived and that this client cannot use.
func unreadable(format string, args ...any) error {
	return &unreadableReply{cause: fmt.Errorf("ring: "+format, args...)}
}

// Error returns the code and message.
func (e *Error) Error() string { return fmt.Sprintf("%s: %s", e.Code, e.Message) }

// Unwrap returns the error behind a refusal this client made, and nil for a refusal from the server.
func (e *Error) Unwrap() error { return e.cause }

// Is makes errors.Is(err, ErrNotFound) true for the server's NOT_FOUND.
func (e *Error) Is(target error) bool {
	return target == ErrNotFound && e.Code == ringwire.CodeNotFound
}

// refusalError decodes the payload of an OpError frame. It never reads the write_outcome member:
// a login, a read, a list, a get-many and an admin command other than a create do not carry one that this driver acts
// on (writeRefusalError is the decoder of a keyed write and a batch).
func refusalError(payload []byte) error {
	refusal, err := ringwire.DecodeRingError(payload)
	if err != nil {
		return notARingError(payload, err)
	}
	return &Error{Code: refusal.Code, Message: refusal.Message, Detail: refusal.Detail}
}

// writeRefusalError is refusalError for the answer to a keyed request or a batch frame, which is
// the only place a server writes write_outcome. The word goes to Error.Outcome.
func writeRefusalError(payload []byte) error {
	refusal, err := ringwire.DecodeRingError(payload)
	if err != nil {
		return notARingError(payload, err)
	}
	failure := &Error{Code: refusal.Code, Message: refusal.Message, Detail: refusal.Detail}
	// The codec takes the member on any code, but a server writes it on UNAVAILABLE only, and a word
	// of one frame on another code would be passed through raw: only UNAVAILABLE is read.
	if refusal.Code == ringwire.CodeUnavailable {
		failure.Outcome = refusal.WriteOutcome
	}
	return failure
}

// notARingError is the error of an error frame the codec refused. The codec's reason is in the
// text, so a malformed write_outcome is named.
func notARingError(payload []byte, reason error) error {
	return fmt.Errorf("the server refused the request with an error frame of %d bytes that is not a ring error: %v", len(payload), reason)
}

// WriteOutcomeOf reports what is known about whether a failed write was applied. ok is true for a
// refusal from the server that carries a write_outcome (the word is [ringwire.WriteNotApplied],
// [ringwire.WriteApplied] or [ringwire.WriteUnknown]), and for a write this driver declared unknown
// ([IsUnknownOutcome]), whose word is [ringwire.WriteUnknown]. ok is false when the outcome is not
// stated: an older server, a read, an admin command other than a create, a refusal whose code is its own contract, and
// an error that is not a refusal. A false ok is not "not applied".
//
// It matches through wrapping, so fmt.Errorf("...: %w", err) keeps its answer.
func WriteOutcomeOf(err error) (ringwire.WriteOutcome, bool) {
	if declaredUnknownOutcome(err) {
		return ringwire.WriteUnknown, true
	}
	var refusal *Error
	if errors.As(err, &refusal) && refusal.Outcome != "" {
		return refusal.Outcome, true
	}
	return "", false
}

// frameError names an unexpected opcode.
func frameError(op hoarddbwire.Opcode, what string) error {
	return fmt.Errorf("%s was answered with opcode %s, want RING_REPLY", what, op)
}

// IsExpired reports whether err is the NOT_FOUND of a document that exists but is past its expire
// time. It reads the structured detail, never the message. An expired miss is also ErrNotFound.
func IsExpired(err error) bool {
	var refusal *Error
	return errors.As(err, &refusal) && refusal.Code == ringwire.CodeNotFound && refusal.Detail != nil && refusal.Detail.Expired
}

// ExpiresIn is the client's clock plus d, for filling the datetime field a bucket expires its documents at
// (`expire at <Field>`). The server never computes it: the expiry instant is the developer's.
func ExpiresIn(d time.Duration) time.Time { return time.Now().Add(d) }
