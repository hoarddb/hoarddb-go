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

// The one rule for a failed send. Nothing else in the package inspects a dial or a write error to
// decide a retry, a backoff or a member's status.
//
//	What happened                              Bytes    Connection   Backoff of the link          Member's status             The call
//	-----------------------------------------  -------  -----------  ---------------------------  --------------------------  ---------------------------
//	The caller's deadline or cancel came       none     kept         none                         unchanged                   fails, "not sent"
//	before the write (waiting for the write
//	lock, or just before the write)
//	The frame is over the size limit           none     kept         none                         unchanged                   fails, "not sent"
//	The socket write failed, or took longer    unknown  ended        advances if the connection   see "ended" below           fails; outcome unknown
//	than the stall floor                                             was never answered
//	The connection ended while the call        all      ended        advances if never answered   see "ended" below           fails; outcome unknown
//	waited (read error, server closed it)
//	No answer before the caller's deadline     all      kept         none                         unchanged                   fails; outcome unknown
//	The server answered with a refusal         all      kept,        reset                        reachable                   the refusal is returned
//	(any ring error)                                    proven
//	A dial was cut off by the caller's own     none     none         none                         unchanged                   fails
//	deadline or cancel
//	A dial failed: refused, timed out, reset   none     none         advances                     dead, if no link of the     fails, or uses another
//	during the login, a TLS failure that is                                                       member is up                open link
//	not a trust failure
//	A dial was refused for the server's cap    none     none         held 30 s                    capped, if no link of the   as above
//	(ErrTooManyConnections)                                                                       member is up
//	A dial failed the trust check              none     none         held 30 s                    untrusted, if no link of    as above
//	(trust.MismatchError, UnknownServerError,                                                     the member is up; cleared
//	KeyChangedError)                                                                              only by a dial that succeeds
//	The login was rejected or the Login ended  none     none         n/a                          n/a: final for the Client   every later call returns it
//	(errAuthRejected: CREDENTIALS, EXCHANGE,
//	PROTOCOL_MISMATCH, ErrServerProofFailed,
//	ErrPasswordChanged)
//	The Login waits (errLoginWaits: a node     none     none         advances                     unchanged                   fails, or uses another
//	with another salt within the grace, or                                                                                    open link
//	the hold after RATE_LIMITED)
//	The server revoked the connection's login  all      ended        none                         unchanged                   sent once more on a new
//	(NOT_AUTHENTICATED, code 0x0C)                                                                                            connection; a second
//	                                                                                                                          refusal is returned
//
// "Ended" changes no status by itself: a member becomes dead only when a dial has failed and no
// link to it is up. So a connection that drops costs one redial before the member is given up.

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/hoarddb/hoarddb-go/hoarddbwire/trust"
)

// memberDialTimeout bounds every dial but Dial's own: a dial a call makes, and one the
// background goroutine makes, gives up after the smaller of this and Options.DialTimeout, so a
// member that does not answer is found dead in seconds and its keys go to the next copy.
const memberDialTimeout = 5 * time.Second

// memberStatus is what this Client knows about reaching one member. It is the Client's own view
// and says nothing about what the cluster thinks of the member.
type memberStatus uint8

const (
	// memberReachable is a member a dial reached, or one that was never dialled.
	memberReachable memberStatus = iota
	// memberDead is a member whose dial failed while no connection to it was up.
	memberDead
	// memberCapped is a member that refused this host for its per-address connection limit while
	// no connection to it was up.
	memberCapped
	// memberUntrusted is a member whose key the Client's options do not accept.
	memberUntrusted
)

// dialFailure is what a failed dial means for the link's backoff and the member's status.
type dialFailure uint8

const (
	// dialFailed is every failure that says the member could not be reached.
	dialFailed dialFailure = iota
	// dialCallerGaveUp is a dial the caller's own deadline or cancel ended: it says nothing about
	// the member.
	dialCallerGaveUp
	// dialRejected is a login the server refused, which is final for the whole Client.
	dialRejected
	// dialCapped is the server's per-address connection limit.
	dialCapped
	// dialUntrusted is a server whose key failed the trust check.
	dialUntrusted
	// dialLoginWaits is a login the Login failed for a reason that is not the member's: a node
	// that has not applied the account's latest change yet, or the hold after RATE_LIMITED.
	dialLoginWaits
)

// callerGaveUp is the caller's own context error when a dial returns, nil while the caller is
// still waiting. A context's deadline is reported by a timer that runs after the deadline, and the
// login's socket carries the same deadline (login), so its timeout can come back while ctx.Err() is
// still nil: a deadline that has passed is the caller's, whether or not the timer has run yet.
func callerGaveUp(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if deadline, ok := ctx.Deadline(); ok && !time.Now().Before(deadline) {
		return context.DeadlineExceeded
	}
	return nil
}

// classifyDial says what the error of a failed dial means. callerErr is the caller's own context
// error at the time the dial returned, nil while the caller is still waiting. An answer the server
// or the trust check gave is believed even when the caller gave up in the same instant; only a
// failure with no such answer is put down to the caller.
func classifyDial(err error, callerErr error) dialFailure {
	var mismatch *trust.MismatchError
	var unknown *trust.UnknownServerError
	var changed *trust.KeyChangedError
	switch {
	case errors.Is(err, errAuthRejected):
		return dialRejected
	case errors.Is(err, errLoginWaits):
		return dialLoginWaits
	case errors.Is(err, ErrTooManyConnections):
		return dialCapped
	case errors.As(err, &mismatch), errors.As(err, &unknown), errors.As(err, &changed):
		return dialUntrusted
	case callerErr != nil:
		return dialCallerGaveUp
	}
	return dialFailed
}

// memberReach is the status of one member with its lock; a memberPool embeds one. noteDial and
// noteConnected are its only writers.
type memberReach struct {
	lock    sync.Mutex
	current memberStatus
}

// noteDial records what a failed dial means for the member. A dial that failed while another link
// of the pool is up says the pool cannot grow, not that the member is gone, so it changes nothing.
func (p *memberPool) noteDial(kind dialFailure) {
	var marked memberStatus
	switch kind {
	case dialFailed:
		marked = memberDead
	case dialCapped:
		marked = memberCapped
	case dialUntrusted:
		marked = memberUntrusted
	default:
		return
	}
	// The links are read under the pool's lock, so a link that connects meanwhile either is seen
	// here or clears the mark after it: a member with a connection up is never left marked.
	p.reach.lock.Lock()
	defer p.reach.lock.Unlock()
	if _, up := p.leastBusyUpLink(); up {
		return
	}
	p.reach.current = marked
}

// noteConnected clears the member's mark: a dial to it succeeded.
func (p *memberPool) noteConnected() {
	p.reach.lock.Lock()
	p.reach.current = memberReachable
	p.reach.lock.Unlock()
}

// status is what this Client knows about reaching the member.
func (p *memberPool) status() memberStatus {
	p.reach.lock.Lock()
	defer p.reach.lock.Unlock()
	return p.reach.current
}

// connectionEnded is the error of a request whose connection ended while it was being written or
// while it waited for its answer: the rows "the socket write failed" and "the connection ended
// while the call waited" of the table above. The request may have reached the server, so only a
// read may be sent again. It reads as its reason; match it with errors.As.
type connectionEnded struct{ reason error }

func (e *connectionEnded) Error() string { return e.reason.Error() }

func (e *connectionEnded) Unwrap() error { return e.reason }

// endedAfterSend reports whether err says the request's connection ended after the request may
// have left this process.
func endedAfterSend(err error) bool {
	var ended *connectionEnded
	return errors.As(err, &ended)
}
