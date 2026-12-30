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
	mathrand "math/rand/v2"
	"net"
	"sync"
	"time"

	"github.com/hoarddb/hoarddb-bson/bson"

	ringwire "github.com/hoarddb/hoarddb-wire"

	"github.com/hoarddb/hoarddb-go/hoarddbwire"
)

// capHold is how long a pool slot waits before it dials again after the server refused it for
// its per-address connection limit, or its key failed the trust check.
const capHold = 30 * time.Second

// link is one authenticated connection to one node, with the state a request on it needs and
// the methods that own that state. A Client holds one pool of links per member address; home
// is the pool Dial opened. The members keep the names and the locks they had on Client before
// they moved here, so a reader of the old code finds them unchanged.
type link struct {
	client *Client     // the Client this link belongs to: its options, its life, its reader goroutine
	pool   *memberPool // the pool the link belongs to, which holds the member's status
	addr   string      // the address the link is dialled at

	writeLock *ctxMutex

	state   sync.Mutex
	conn    net.Conn // the current connection; replaced by a redial; under state
	pending map[[16]byte]chan hoarddbwire.Frame
	failure error // why the current connection ended; nil while it is up; under state
	lastEnd error // why the connection that ended last ended; kept after a redial so a stale call still reports it; under state
	closed  bool  // Close ran, or the member left (retired is then set); under state
	// retired is why the link was closed while the Client stays open: its member left the
	// cluster. nil for a link Close ended. Under state.
	retired      error
	backoff      time.Duration
	nextRedialAt time.Time
	// lastDialErr is why the last dial failed, kept so a caller whose deadline is shorter than
	// the wait before the next redial is answered at once instead of waiting it out (P5); nil
	// once a dial succeeds; under state.
	lastDialErr error
	// proven is whether the server has answered a request on the current connection. A login
	// says nothing: a node that is not serving can still accept one, and treating that as
	// success is the hot loop P4 closes. False while the connection is not answered; under
	// state.
	proven bool
	// heard counts the frames read on the current connection, and silent is whether a request
	// on it met its deadline with none read since the request was registered, and none has been
	// read since. A network path that drops packets without closing looks exactly like that,
	// and a slow server stops looking like it with its next frame. A silent link gets no new
	// request while the pool has another (memberPool.pick) and is ended as soon as nothing
	// waits on it (settle). Both under state.
	heard  uint64
	silent bool

	// redialLock makes one dial at a time, so two callers that found the same dead connection
	// do not open two. It guards nothing else, and it is a ctxMutex so a caller queued behind
	// another caller's dial leaves at its own deadline instead of waiting out that dial.
	redialLock *ctxMutex
}

// up reports whether the link has a live connection: one that has neither failed nor been
// closed.
func (l *link) up() bool {
	l.state.Lock()
	defer l.state.Unlock()
	return l.failure == nil && l.conn != nil
}

// load is what the pool's pick needs from a link: how many requests are waiting for an answer
// on it, whether its connection is up, when its next redial may start, and whether its
// connection went silent.
func (l *link) load() (pending int, up bool, dialAt time.Time, silent bool) {
	l.state.Lock()
	defer l.state.Unlock()
	return len(l.pending), l.failure == nil && l.conn != nil, l.nextRedialAt, l.silent
}

// readLoop hands every reply frame to the request that is waiting for it. It exits when its
// connection ends, and Close waits for it.
func (l *link) readLoop(conn net.Conn, reader *bufio.Reader) {
	defer l.client.reader.Done()
	for {
		frame, err := hoarddbwire.ReadFrame(reader)
		if err != nil {
			l.fail(conn, fmt.Errorf("ring: the connection to %s ended: %w", l.addr, err))
			return
		}
		l.state.Lock()
		if l.conn == conn {
			l.heard++
			l.silent = false
		}
		if l.conn == conn && !l.proven {
			// The first frame is what proves the connection: only now may the redial ladder be
			// forgotten, so a login the server accepts and then drops keeps its wait.
			l.proven = true
			l.backoff, l.nextRedialAt = 0, time.Time{}
		}
		waiter, ok := l.pending[frame.ID]
		delete(l.pending, frame.ID)
		l.state.Unlock()
		if loginRevoked(frame) {
			// The server closes a connection whose login it revoked. It is ended here, before the
			// caller sees the refusal, so the caller's one resend (memberPool.roundtrip) dials a
			// new connection instead of meeting this one.
			l.fail(conn, fmt.Errorf("ring: %s revoked the login of this connection: %w", l.addr, refusalError(frame.Payload)))
			if ok {
				waiter <- frame
			}
			return
		}
		if ok {
			waiter <- frame // buffered, and this goroutine is its only sender
		}
	}
}

// notAuthenticatedCode is the transport's refusal of a request on a connection whose login the
// server revoked: the account was dropped, disabled or given a new password. Like the cap
// refusal it is a code of the transport's error frame, not a ring error.
const notAuthenticatedCode = 0x0C

// loginRevoked reports whether frame is the server's NOT_AUTHENTICATED refusal.
func loginRevoked(frame hoarddbwire.Frame) bool {
	if frame.Op != hoarddbwire.OpError {
		return false
	}
	var refusal struct {
		Code int32 `bson:"code"`
	}
	return bson.Unmarshal(frame.Payload, &refusal) == nil && refusal.Code == notAuthenticatedCode
}

// fail records why conn ended and wakes every waiter. Only the first reason is kept. A
// connection a redial already replaced is only closed: its end says nothing about the new one.
// A connection that ended before the server answered a request on it starts the redial
// ladder here, in the same critical section that marks it ended, so a redial that installs a
// connection in between cannot be handed a wait that belongs to the one before it. A
// connection that was proven, and one Close ended, adds no wait: the next call dials at once.
func (l *link) fail(conn net.Conn, reason error) {
	l.state.Lock()
	if l.conn != conn {
		l.state.Unlock()
		_ = conn.Close()
		return
	}
	waiters := l.endLocked(reason)
	l.state.Unlock()
	for _, waiter := range waiters {
		close(waiter) // removed from the map by endLocked, so the reader can no longer send on it
	}
	_ = conn.Close()
}

// endLocked marks the current connection ended for reason and returns the waiters to wake, for
// a caller that holds state and closes them and the connection once it has let go of it.
func (l *link) endLocked(reason error) map[[16]byte]chan hoarddbwire.Frame {
	if l.failure == nil {
		// Marked, so a caller can tell a request that may have left from one that never did.
		ended := &connectionEnded{reason: reason}
		l.failure, l.lastEnd = ended, ended
	}
	if !l.proven && !errors.Is(reason, errClosed) {
		l.noteRedialFailureLocked()
	}
	waiters := l.pending
	l.pending = map[[16]byte]chan hoarddbwire.Frame{}
	return waiters
}

// endedError is what a call gets once the connection is over.
func (l *link) endedError() error {
	l.state.Lock()
	defer l.state.Unlock()
	if l.lastEnd == nil {
		return errClosed
	}
	return l.lastEnd
}

// close ends the link for good: it marks it closed, wakes every request still waiting (they
// fail with an error) and closes the connection. The Client does the rest of Close: ending
// its life and waiting for the reader goroutine.
func (l *link) close() {
	l.state.Lock()
	l.closed = true
	l.failure, l.lastEnd = errClosed, errClosed
	conn := l.conn
	waiters := l.pending
	l.pending = map[[16]byte]chan hoarddbwire.Frame{}
	l.state.Unlock()
	for _, waiter := range waiters {
		close(waiter)
	}
	if conn != nil { // a link the pool allocated but never dialled has no connection
		_ = conn.Close()
	}
}

// retire ends the link for good while the Client stays open: the member it connects to left the
// cluster. It differs from close in what the calls are told. A request waiting for its answer
// gets reason as a connection that ended after the request was sent (failure.go), so a read is
// sent to another node and a write is reported with its outcome unknown; a request that reaches
// the link afterwards gets it as errNotSent and goes to the next node. Neither is told that the
// client is closed, which it is not.
func (l *link) retire(reason error) {
	l.state.Lock()
	l.closed, l.retired = true, reason
	ended := &connectionEnded{reason: reason}
	l.failure, l.lastEnd = ended, ended
	conn := l.conn
	waiters := l.pending
	l.pending = map[[16]byte]chan hoarddbwire.Frame{}
	l.state.Unlock()
	for _, waiter := range waiters {
		close(waiter)
	}
	if conn != nil {
		_ = conn.Close()
	}
}

// goneLocked is what a request gets from a link that was ended for good, for a caller that holds
// state: errClosed after Close, and after retire the reason as a request that was never sent.
func (l *link) goneLocked() error {
	if l.retired != nil {
		return &notSentError{cause: l.retired}
	}
	return errClosed
}

// register records the waiter for id on the live connection. A connection that ended is
// replaced first; a link that was closed, or a Client whose login a redial found rejected,
// answers with that error. The request id is claimed for the whole Client before the pool picks
// a link, so nothing checks it here. It returns the connection the request is registered on and
// how many frames that connection had delivered, which is what settle needs to tell a deadline
// on a connection that went silent from one on a connection that is only slow.
func (l *link) register(ctx context.Context, id [16]byte, waiter chan hoarddbwire.Frame) (net.Conn, uint64, error) {
	for {
		l.state.Lock()
		if l.closed {
			defer l.state.Unlock()
			return nil, 0, l.goneLocked()
		}
		if l.failure == nil {
			l.pending[id] = waiter
			conn, heard := l.conn, l.heard
			l.state.Unlock()
			return conn, heard, nil
		}
		l.state.Unlock()
		if err := l.redial(ctx); err != nil {
			return nil, 0, err
		}
	}
}

// redial replaces the ended connection. One caller dials at a time under redialLock and the
// others find the new connection when they get the lock, or leave at their own deadline. The
// first redial after a connection ends is immediate; after a failed one it waits a jittered
// backoff, and the backoff is cleared only when the server answers on the new connection, not
// when its login is accepted.
func (l *link) redial(ctx context.Context) error { return l.dial(ctx, true) }

// errSlotBusy is why a dial that must not wait did not happen: the slot is being dialled by
// another caller or is waiting out its backoff.
var errSlotBusy = errors.New("ring: the request was not sent: this connection is being redialled or is waiting to be")

// tryDial is redial for a caller that must not wait: a pool that has another connection up, and
// the background goroutine. It never queues behind another caller's dial and never waits out a
// backoff. A call with a connection to use would otherwise be as slow as the redial ladder of a
// pool that cannot grow, and the background goroutine has the next tick.
func (l *link) tryDial(ctx context.Context) error { return l.dial(ctx, false) }

// errNotSent marks every failure that left no byte of the request on any connection: a dial that
// failed, a wait for a redial or for the write lock that the caller's deadline ended, a frame over
// the size limit. After it the request cannot have been applied, so even a write may be sent to
// another node. The caller's own deadline or cancel, and a frame that is too large, are told
// apart by context.DeadlineExceeded, context.Canceled and hoarddbwire.ErrFrameTooLarge, which
// such an error also matches.
var errNotSent = errors.New("ring: the request was not sent")

// notSentError is an error that also matches errNotSent and reads exactly as its cause.
type notSentError struct{ cause error }

func (e *notSentError) Error() string { return e.cause.Error() }

func (e *notSentError) Unwrap() error { return e.cause }

func (e *notSentError) Is(target error) bool { return target == errNotSent }

// dial is redial and tryDial. Every failure of it happened before any byte of the caller's
// request was written, so it matches errNotSent; a closed Client and a rejected login are final
// for the Client and are returned as they are.
func (l *link) dial(ctx context.Context, patient bool) error {
	err := l.dialOnce(ctx, patient)
	if err == nil || errors.Is(err, errClosed) || errors.Is(err, errAuthRejected) {
		return err
	}
	return &notSentError{cause: err}
}

func (l *link) dialOnce(ctx context.Context, patient bool) error {
	if !patient {
		if !l.redialLock.TryLock() {
			return errSlotBusy
		}
	} else if err := l.redialLock.LockContext(ctx); err != nil {
		return fmt.Errorf("ring: the connection to %s ended and the call's deadline came before the next redial: %w", l.addr, err)
	}
	defer l.redialLock.Unlock()
	if err := l.client.rejected(); err != nil {
		return err
	}
	l.state.Lock()
	if l.closed {
		defer l.state.Unlock()
		return l.goneLocked()
	}
	if l.failure == nil {
		l.state.Unlock()
		return nil // another caller redialled while this one waited
	}
	nextRedialAt, lastDialErr := l.nextRedialAt, l.lastDialErr
	l.state.Unlock()

	if wait := time.Until(nextRedialAt); wait > 0 {
		if !patient {
			return errSlotBusy
		}
		// A slot the server refused for its per-address limit is held, and a caller with less
		// time left than that hold owes is told why at once: a short deadline against a full
		// server is not something to wait out.
		if deadline, ok := ctx.Deadline(); ok && lastDialErr != nil && wait > time.Until(deadline) {
			return fmt.Errorf("ring: the request was not sent: %w", lastDialErr)
		}
		timer := time.NewTimer(wait)
		defer timer.Stop()
		select {
		case <-timer.C:
		case <-ctx.Done():
			return fmt.Errorf("ring: the connection to %s ended and the call's deadline came before the next redial: %w", l.addr, ctx.Err())
		case <-l.client.life.Done():
			return errClosed
		}
	}
	dialCtx, cancel := context.WithTimeout(ctx, memberDialTimeout)
	defer cancel()
	stopWatch := context.AfterFunc(l.client.life, cancel)
	defer stopWatch()
	conn, reader, minLength, err := connect(dialCtx, l.client.opts, l.addr, l.client.insecureNotice)
	if err != nil {
		// The one place a failed dial is read (failure.go): what it means for this link's next
		// redial, and for the member's status.
		kind := classifyDial(err, callerGaveUp(ctx))
		switch kind {
		case dialRejected:
			l.client.reject(err)
		case dialCapped, dialUntrusted:
			// Neither says the connection is broken, so the redial ladder is left alone: the
			// slot is held for capHold. A full server is asked again then; a key that is not
			// pinned stays refused until the options change, and asking sooner is noise.
			l.holdSlot(err)
		case dialFailed, dialLoginWaits:
			l.noteDialFailure(err)
			l.noteRedialFailure()
		case dialCallerGaveUp: // the caller's own deadline or cancel is not the server's fault
		}
		l.pool.noteDial(kind)
		return err
	}
	l.state.Lock()
	if l.closed {
		defer l.state.Unlock()
		_ = conn.Close()
		return l.goneLocked()
	}
	l.conn, l.failure = conn, nil
	l.proven = false
	l.heard, l.silent = 0, false
	l.lastDialErr = nil
	l.client.passwordMinLength.Store(minLength)
	l.client.reader.Add(1)
	go l.readLoop(conn, reader)
	l.state.Unlock()
	// After state is released: the pool reads its links' state under its own lock when it
	// decides a status, so the two locks are never taken in this order.
	l.pool.noteConnected()
	return nil
}

// noteDialFailure keeps why the last dial failed, for a caller that would otherwise wait out
// the backoff on a connection it already knows it cannot have.
func (l *link) noteDialFailure(err error) {
	l.state.Lock()
	l.lastDialErr = err
	l.state.Unlock()
}

// holdSlot keeps the slot from dialling for capHold after the server refused it for its
// per-address connection limit or its key failed the trust check, and leaves the backoff ladder
// alone: the ladder is for a server that cannot be reached, not for one that answered.
func (l *link) holdSlot(err error) {
	l.state.Lock()
	defer l.state.Unlock()
	l.lastDialErr = err
	l.nextRedialAt = time.Now().Add(capHold)
}

// noteRedialFailure sets when the next redial may start: 10 ms after the first failure,
// doubling to 1 s, each wait cut by up to half so Clients that lost one node together do not
// dial it in step.
func (l *link) noteRedialFailure() {
	l.state.Lock()
	defer l.state.Unlock()
	l.noteRedialFailureLocked()
}

// noteRedialFailureLocked is the ladder, for a caller that already holds state: fail has to
// start the wait while it still knows which connection ended.
func (l *link) noteRedialFailureLocked() {
	switch {
	case l.backoff == 0:
		l.backoff = redialBackoffMin
	case l.backoff*2 > redialBackoffMax:
		l.backoff = redialBackoffMax
	default:
		l.backoff *= 2
	}
	jittered := l.backoff/2 + time.Duration(mathrand.Int64N(int64(l.backoff/2)+1))
	l.nextRedialAt = time.Now().Add(jittered)
}

// roundtrip sends one frame under id and waits for the frame that answers it. The caller's
// context carries the deadline: memberPool.roundtrip gives one to a context that has none.
func (l *link) roundtrip(ctx context.Context, op hoarddbwire.Opcode, id [16]byte, payload []byte) (hoarddbwire.Frame, error) {
	waiter := make(chan hoarddbwire.Frame, 1)
	conn, heard, err := l.register(ctx, id, waiter)
	if err != nil {
		return hoarddbwire.Frame{}, err
	}

	if err := l.write(ctx, hoarddbwire.Frame{Op: op, ID: id, Payload: payload}); err != nil {
		l.settle(id, conn, heard, false)
		return hoarddbwire.Frame{}, err
	}
	select {
	case frame, ok := <-waiter:
		if !ok {
			return hoarddbwire.Frame{}, l.endedError()
		}
		return frame, nil
	case <-ctx.Done():
		// A cancel says nothing about the connection; a deadline with no frame read since the
		// request was registered is what a dead path looks like.
		l.settle(id, conn, heard, errors.Is(ctx.Err(), context.DeadlineExceeded))
		return hoarddbwire.Frame{}, &noAnswerError{cause: fmt.Errorf("ring: no answer to %s (request id %x) before the deadline, so the server may or may not have applied it. "+
			"To retry a write safely, pass WithRequestID(%x): %w", op, id, id, ctx.Err())}
	}
}

// settle forgets a request that stopped waiting for its answer on conn, registered when conn had
// delivered heard frames. unanswered says its deadline came after it was written: when the
// connection has delivered no frame since, the link is marked silent. A silent connection that
// nothing waits on any more is ended here, in the critical section that finds it idle, so the
// next request dials a new one instead of waiting out its own deadline on a path that drops
// packets without closing (which the kernel can take minutes to give up). Another caller's
// request is never ended by this: while one waits, the connection stays.
func (l *link) settle(id [16]byte, conn net.Conn, heard uint64, unanswered bool) {
	l.state.Lock()
	delete(l.pending, id)
	if l.conn != conn || l.failure != nil {
		l.state.Unlock()
		return
	}
	if unanswered && l.heard == heard {
		l.silent = true
	}
	if !l.silent || len(l.pending) > 0 {
		l.state.Unlock()
		return
	}
	waiters := l.endLocked(fmt.Errorf("ring: the connection to %s delivered nothing between a request and its deadline, so it was ended; the next request dials again", l.addr))
	l.state.Unlock()
	for _, waiter := range waiters {
		close(waiter)
	}
	_ = conn.Close()
}

// writeStallFloor is the shortest time a socket write is given, and the reason a caller's
// deadline cannot be what the socket is armed with: a TLS connection cannot be used after a
// write on it timed out. crypto/tls documents it on Conn.SetDeadline ("After a Write has timed
// out, the TLS state is corrupt and all future writes will return the same error"), and
// crypto/tls/conn.go:halfConn.setErrorLocked makes every network error on the write side
// permanent, so a socket write armed with a caller's deadline would end the connection for
// every other request on it the moment that caller gave up.
const writeStallFloor = time.Second

// writeDeadline is when the socket write of a request that starts at now gives up: the later
// of the caller's deadline and the stall floor.
func writeDeadline(now time.Time, callerDeadline time.Time) time.Time {
	floor := now.Add(writeStallFloor)
	if callerDeadline.After(floor) {
		return callerDeadline
	}
	return floor
}

// write sends one frame. The socket's write deadline is the link's, not the caller's (see
// writeDeadline): a caller that gives up stops waiting in roundtrip, and a write the server
// takes after that deadline still returns nil. The consequence, and the reason it is this way
// round: a call can return up to one second after its deadline when the server has stopped
// reading, because only a socket write that timed out ends the connection.
//
// A write that fails or times out may have sent half a frame, so the connection is ended: the
// stream cannot be trusted afterwards. A frame over the protocol's size limit, and a writer
// whose deadline passed while it waited for its turn on the connection, send no byte, so the
// connection stays open.
//
// A request that raced the link's own failure is reported on the safe side. When the connection
// ended between the moment the request was registered and its turn to write, the socket write
// fails at once and the error is the connection's (connectionEnded, not errNotSent), although no
// byte of this request can have left. The caller then treats a write as "outcome unknown" and
// does not send it again by itself. That costs a retry the caller makes with WithRequestID and
// can never apply a write twice; telling the two apart would need the count of bytes a failed TLS
// write put on the wire, which crypto/tls does not give.
func (l *link) write(ctx context.Context, frame hoarddbwire.Frame) error {
	encoded, err := frame.AppendTo(make([]byte, 0, hoarddbwire.HeaderSize+len(frame.Payload)))
	if err != nil {
		return &notSentError{cause: refuse(ringwire.CodeInvalidArgument, "the request was not sent: %w. Send it as several smaller requests", err)}
	}
	if err := l.writeLock.LockContext(ctx); err != nil {
		return &notSentError{cause: fmt.Errorf("ring: the request was not sent: its deadline came while it waited to write to %s: %w", l.addr, err)}
	}
	defer l.writeLock.Unlock()
	if err := ctx.Err(); err != nil {
		return &notSentError{cause: fmt.Errorf("ring: the request was not sent: its deadline came while it waited to write to %s: %w", l.addr, err)}
	}
	l.state.Lock()
	conn := l.conn
	l.state.Unlock()
	callerDeadline, _ := ctx.Deadline()
	if err := conn.SetWriteDeadline(writeDeadline(time.Now(), callerDeadline)); err != nil {
		l.fail(conn, fmt.Errorf("ring: setting the write deadline on the connection to %s: %w", l.addr, err))
		return l.endedError()
	}
	if _, err := conn.Write(encoded); err != nil {
		var stalled net.Error
		if errors.As(err, &stalled) && stalled.Timeout() {
			l.fail(conn, fmt.Errorf("ring: %s took no bytes for %s, so the connection was ended (a TLS connection cannot continue after a write that timed out). "+
				"The server is overloaded or the network is stalled: send fewer requests at once, or raise Options.PoolSize", l.addr, writeStallFloor))
			return l.endedError()
		}
		l.fail(conn, fmt.Errorf("ring: writing to %s: %w", l.addr, err))
		return l.endedError()
	}
	return nil
}
