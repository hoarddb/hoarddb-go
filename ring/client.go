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
	"crypto/rand"
	"crypto/tls"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"log/slog"
	mathrand "math/rand/v2"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/hoarddb/hoarddb-bson/bson"

	"github.com/hoarddb/hoarddb-go/hoarddbwire"
	"github.com/hoarddb/hoarddb-go/hoarddbwire/trust"
)

const (
	defaultDialTimeout    = 10 * time.Second
	defaultRequestTimeout = 30 * time.Second
	clientName            = "hoarddb-go"
)

// errClosed is why a Client that Close was called on refuses calls.
var errClosed = errors.New("ring: the client is closed")

// errAuthRejected marks a login the server answered with AUTH_FAIL. A redial that meets it
// is final: dialling again with the same user and password cannot succeed.
var errAuthRejected = errors.New("ring: the login was rejected")

// Redial backoff: the wait between two redials after a failed one. The first redial after a
// connection ends is immediate; each failed redial doubles the wait from redialBackoffMin up
// to redialBackoffMax, with jitter, and a successful redial resets it.
const (
	redialBackoffMin = 10 * time.Millisecond
	redialBackoffMax = time.Second
)

// capErrorCode is the code of the server's "connection limit reached" refusal. It is a code
// of the transport's error frame, which is not a ring error, so it is read here.
const capErrorCode = 0x0D

// ctxMutex is a mutex whose waiter can give up when its context ends.
type ctxMutex struct{ slot chan struct{} }

func newCtxMutex() *ctxMutex { return &ctxMutex{slot: make(chan struct{}, 1)} }

// Lock waits for the mutex.
func (m *ctxMutex) Lock() { m.slot <- struct{}{} }

// Unlock releases it.
func (m *ctxMutex) Unlock() { <-m.slot }

// LockContext waits for the mutex until ctx ends.
func (m *ctxMutex) LockContext(ctx context.Context) error {
	select {
	case m.slot <- struct{}{}:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// loginRequest is the AUTH body. It is the client-side twin of the server's LoginRequest,
// declared here so this package does not import the server.
type loginRequest struct {
	Username        string   `bson:"username"`
	Password        string   `bson:"password"`
	ProtocolVersion uint32   `bson:"protocol_version"`
	Capabilities    []string `bson:"capabilities"`
	Client          string   `bson:"client"`
}

// authFailure is the body of an AUTH_FAIL frame.
type authFailure struct {
	Reason  uint8  `bson:"reason"`
	Message string `bson:"message,omitempty"`
}

// Client is one authenticated connection to a node. It is safe for concurrent use: requests
// from many goroutines are pipelined on the connection and each reply is matched to its
// request by request id.
//
// When the connection ends (the node restarted, an idle timeout, a network cut) the calls in
// flight fail, and the next call dials again with the same Options and logs in again. A
// failed call is never sent again by the redial.
type Client struct {
	opts Options
	// insecureNotice makes the Insecure warning one record per Client, redials included.
	insecureNotice *sync.Once

	writeLock *ctxMutex

	state   sync.Mutex
	conn    net.Conn // the current connection; replaced by a redial; under state
	pending map[[16]byte]chan hoarddbwire.Frame
	failure error // why the current connection ended; nil while it is up; under state
	lastEnd error // why the connection that ended last ended; kept after a redial so a stale call still reports it; under state
	fatal   error // a login the server rejected on a redial; ends the redialling for good; under state
	closed  bool  // Close ran; under state

	life    context.Context // ends when Close runs, which stops a redial in flight
	endLife context.CancelFunc

	redialLock   sync.Mutex // one redial at a time; guards the next two fields
	backoff      time.Duration
	nextRedialAt time.Time

	reader sync.WaitGroup

	// passwordMinLength is what the server reported at the last login: the shortest new password it accepts.
	passwordMinLength atomic.Int32

	idPrefix  [8]byte
	idCounter atomic.Uint64

	headers headerCache
}

// trustPolicy picks the one way the server is checked. The strictest option that is set
// decides: Fingerprint and Fingerprints (the server may present any of them), else KnownServers,
// else Insecure.
//
// notice limits the Insecure warning to one record per Client: a server that accepts and drops would
// otherwise write one per redial.
func trustPolicy(opts Options, notice *sync.Once) (trust.Policy, error) {
	pins, err := parsePins(opts)
	if err != nil {
		return trust.Policy{}, err
	}
	switch {
	case len(pins) > 0:
		return trust.Policy{Pins: pins}, nil
	case opts.KnownServers != "":
		// No Prompt: a library has no terminal to ask on, so a server the file does not
		// record is refused and the file is never written.
		return trust.Policy{Known: trust.NewKnownServers(opts.KnownServers)}, nil
	case opts.Insecure:
		return trust.Policy{InsecureReason: "ring.Options.Insecure, local development only",
			OnInsecure: func(address, fingerprint string) { notice.Do(func() { warnInsecure(address, fingerprint) }) }}, nil
	}
	return trust.Policy{}, errors.New("ring: Options trusts no server. Set Fingerprint to the value the server prints when it starts (Fingerprints for more than one), " +
		"or set KnownServers to the file that records the server's key (the hoardDB command line tool writes ~/.hoarddb/known_servers), " +
		"or set Insecure for a node you started yourself on this machine (it skips certificate checks and is for local development only)")
}

// parsePins is Fingerprint, then Fingerprints, each in its canonical form. An empty entry is skipped
// (an unset option is not a pin); anything else that is not a fingerprint, a blank included, is refused, naming where it was set.
func parsePins(opts Options) ([]string, error) {
	var pins []string
	add := func(place, text string) error {
		if text == "" {
			return nil
		}
		pin, err := trust.ParseFingerprint(text)
		if err != nil {
			return fmt.Errorf("ring: %s: %w", place, err)
		}
		pins = append(pins, pin)
		return nil
	}
	if err := add("Options.Fingerprint", opts.Fingerprint); err != nil {
		return nil, err
	}
	for index, text := range opts.Fingerprints {
		if err := add(fmt.Sprintf("Options.Fingerprints[%d]", index), text); err != nil {
			return nil, err
		}
	}
	return pins, nil
}

// warnInsecure is the record of a connection that was accepted without a certificate check, written on
// the first such dial of a Client, so an operator can find it in the log.
func warnInsecure(address, fingerprint string) {
	slog.Warn("TLS certificate verification disabled by an explicit insecure trust policy",
		"address", address, "presented", fingerprint, "reason", "ring.Options.Insecure, local development only")
}

// connectHint is the fix that goes with a failed connect. A server the known-servers file
// does not vouch for is a decision for the caller, not a server that is down, so it gets
// its own text with the two ways to make it.
func connectHint(opts Options, err error) string {
	var unknown *trust.UnknownServerError
	var changed *trust.KeyChangedError
	var mismatch *trust.MismatchError
	switch {
	case errors.As(err, &mismatch):
		return "Options.Fingerprint and Options.Fingerprints pin the keys above. If the presented fingerprint is the one that server printed when it started " +
			"(a node started on a fresh ring directory has a new key), replace the pin with it; if not, something else is answering at " + opts.Addr
	case errors.As(err, &unknown):
		return fmt.Sprintf("Options.KnownServers is %s and it has no line for %s. If the fingerprint above is the one that server printed when it started, "+
			"set Options.Fingerprint to it, or run the hoardDB command line tool once against %s and answer y so the file records it",
			opts.KnownServers, opts.Addr, opts.Addr)
	case errors.As(err, &changed):
		return fmt.Sprintf("Options.KnownServers recorded another key for %s. If the server was reinstalled and the presented fingerprint is the one it printed when it started, "+
			"delete its line from %s and trust it again; if not, something else is answering at that address", opts.Addr, changed.Path)
	}
	return "Check that hoarddb-server is running there and, with Fingerprint, that it matches the one the server printed"
}

// Dial connects to opts.Addr over TLS, logs in and returns the ready client. The context
// bounds the connect and the login only; it does not outlive the call.
//
// A Client is one connection. A server admits a limited number of connections from one
// source address (64 by default, HOARDDB_TCP_MAX_CONNS_PER_IP), so share one Client across
// goroutines instead of dialling one per request.
func Dial(ctx context.Context, opts Options) (*Client, error) {
	insecureNotice := &sync.Once{}
	conn, reader, minLength, err := connect(ctx, opts, insecureNotice)
	if err != nil {
		return nil, err
	}
	client := &Client{opts: opts, insecureNotice: insecureNotice, conn: conn, writeLock: newCtxMutex(), pending: map[[16]byte]chan hoarddbwire.Frame{}}
	client.passwordMinLength.Store(minLength)
	client.life, client.endLife = context.WithCancel(context.Background())
	if _, err := rand.Read(client.idPrefix[:]); err != nil {
		client.endLife()
		_ = conn.Close()
		return nil, fmt.Errorf("ring: reading random bytes for request ids: %w", err)
	}
	client.reader.Add(1)
	go client.readLoop(conn, reader)
	return client, nil
}

// connect opens one TLS connection to opts.Addr and logs in on it. Dial and a redial both
// use it, so a redial applies the same server pins and the same login.
func connect(ctx context.Context, opts Options, insecureNotice *sync.Once) (net.Conn, *bufio.Reader, int32, error) {
	policy, err := trustPolicy(opts, insecureNotice)
	if err != nil {
		return nil, nil, 0, err
	}
	tlsConfig, err := trust.NewTLSConfig(opts.Addr, policy)
	if err != nil {
		return nil, nil, 0, fmt.Errorf("ring: building the TLS config for %s: %w", opts.Addr, err)
	}
	timeout := opts.DialTimeout
	if timeout <= 0 {
		timeout = defaultDialTimeout
	}
	dialCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	dialer := tls.Dialer{NetDialer: &net.Dialer{}, Config: tlsConfig}
	raw, err := dialer.DialContext(dialCtx, "tcp", opts.Addr)
	if err != nil {
		return nil, nil, 0, fmt.Errorf("ring: connecting to %s: %w. %s", opts.Addr, err, connectHint(opts, err))
	}
	// A login blocked in a read does not see the context end, so the connection is closed
	// under it; that is how Close and a cancelled call stop a redial.
	stopWatch := context.AfterFunc(dialCtx, func() { _ = raw.Close() })
	reader := bufio.NewReader(raw)
	minLength, err := login(dialCtx, raw, reader, opts)
	if err != nil {
		stopWatch()
		_ = raw.Close()
		return nil, nil, 0, err
	}
	if !stopWatch() {
		_ = raw.Close()
		return nil, nil, 0, fmt.Errorf("ring: the login to %s was cut off: %w", opts.Addr, dialCtx.Err())
	}
	return raw, reader, minLength, nil
}

// capRefusal reads the server's "connection limit reached" refusal, which is an error frame
// of the transport and not a ring error.
func capRefusal(payload []byte) (string, bool) {
	var refusal struct {
		Code    int32  `bson:"code"`
		Message string `bson:"message"`
	}
	if bson.Unmarshal(payload, &refusal) != nil || refusal.Code != capErrorCode {
		return "", false
	}
	return refusal.Message, true
}

// login runs AUTH before the reader goroutine starts, so it reads the reply itself. It returns the shortest new
// password the server reported in AUTH_OK, 0 when it reported none.
func login(ctx context.Context, conn net.Conn, reader *bufio.Reader, opts Options) (passwordMinLength int32, err error) {
	body, err := bson.Marshal(loginRequest{Username: opts.User, Password: opts.Password, Client: clientName})
	if err != nil {
		return 0, fmt.Errorf("ring: encoding the login: %w", err)
	}
	if deadline, ok := ctx.Deadline(); ok {
		if err := conn.SetDeadline(deadline); err != nil {
			return 0, fmt.Errorf("ring: setting the login deadline: %w", err)
		}
		defer func() { _ = conn.SetDeadline(time.Time{}) }()
	}
	id, err := hoarddbwire.NewRequestID()
	if err != nil {
		return 0, fmt.Errorf("ring: making the login's request id: %w", err)
	}
	if err := hoarddbwire.WriteFrame(conn, hoarddbwire.Frame{Op: hoarddbwire.OpAuth, ID: id, Payload: body}); err != nil {
		return 0, fmt.Errorf("ring: sending the login to %s: %w", opts.Addr, err)
	}
	reply, err := hoarddbwire.ReadFrame(reader)
	if err != nil {
		hint := ""
		if errors.Is(err, io.EOF) || errors.Is(err, syscall.ECONNRESET) {
			hint = ". If the server closed the connection without a word it may be refusing connections from this host past its limit " +
				"(HOARDDB_TCP_MAX_CONNS_PER_IP, 64 by default): " + capFix
		}
		return 0, fmt.Errorf("ring: reading the login reply from %s: %w%s", opts.Addr, err, hint)
	}
	switch reply.Op {
	case hoarddbwire.OpAuthOK:
		if len(reply.Payload) == 0 {
			return 0, nil
		}
		var accepted hoarddbwire.AuthResponse
		if err := bson.Unmarshal(reply.Payload, &accepted); err != nil {
			return 0, fmt.Errorf("ring: decoding the login reply from %s: %w. Check that the server is a hoarddb server of this version", opts.Addr, err)
		}
		return accepted.PasswordMinLength, nil
	case hoarddbwire.OpAuthFail:
		var failure authFailure
		detail := "wrong user or password"
		if len(reply.Payload) > 0 && bson.Unmarshal(reply.Payload, &failure) == nil && failure.Message != "" {
			detail = failure.Message
		}
		return 0, fmt.Errorf("ring: %s rejected the login of user %q: %s. Check the user name and the password in Options: %w", opts.Addr, opts.User, detail, errAuthRejected)
	case hoarddbwire.OpError:
		if message, ok := capRefusal(reply.Payload); ok {
			return 0, fmt.Errorf("ring: %s refused this connection (%w): %s. %s", opts.Addr, ErrTooManyConnections, strings.TrimSuffix(message, "; retry shortly"), capFix)
		}
		return 0, fmt.Errorf("ring: %s refused the login of user %q: %w", opts.Addr, opts.User, refusalError(reply.Payload))
	}
	return 0, fmt.Errorf("ring: %s answered the login with opcode %s", opts.Addr, reply.Op)
}

// capFix is the fix that goes with a connection refused for the per-source limit.
const capFix = "To fix it, share one Client across goroutines (a Client is safe for concurrent use and pipelines requests on its one connection), " +
	"or raise HOARDDB_TCP_MAX_CONNS_PER_IP (tcp.max_conns_per_ip) on the server above the number of Clients this host dials"

// NextRequestID returns a request id no other request of this client uses: 8 random bytes
// chosen at Dial and an 8-byte counter. Keep it to retry a write with [WithRequestID].
func (c *Client) NextRequestID() [16]byte {
	var id [16]byte
	copy(id[:8], c.idPrefix[:])
	binary.BigEndian.PutUint64(id[8:], c.idCounter.Add(1))
	return id
}

// readLoop hands every reply frame to the request that is waiting for it. It exits when its
// connection ends, and Close waits for it.
func (c *Client) readLoop(conn net.Conn, reader *bufio.Reader) {
	defer c.reader.Done()
	for {
		frame, err := hoarddbwire.ReadFrame(reader)
		if err != nil {
			c.fail(conn, fmt.Errorf("ring: the connection to %s ended: %w", c.opts.Addr, err))
			return
		}
		c.state.Lock()
		waiter, ok := c.pending[frame.ID]
		delete(c.pending, frame.ID)
		c.state.Unlock()
		if ok {
			waiter <- frame // buffered, and this goroutine is its only sender
		}
	}
}

// fail records why conn ended and wakes every waiter. Only the first reason is kept. A
// connection a redial already replaced is only closed: its end says nothing about the new one.
func (c *Client) fail(conn net.Conn, reason error) {
	c.state.Lock()
	if c.conn != conn {
		c.state.Unlock()
		_ = conn.Close()
		return
	}
	if c.failure == nil {
		c.failure, c.lastEnd = reason, reason
	}
	waiters := c.pending
	c.pending = map[[16]byte]chan hoarddbwire.Frame{}
	c.state.Unlock()
	for _, waiter := range waiters {
		close(waiter) // removed from the map above, so the reader can no longer send on it
	}
	_ = conn.Close()
}

// endedError is what a call gets once the connection is over.
func (c *Client) endedError() error {
	c.state.Lock()
	defer c.state.Unlock()
	if c.lastEnd == nil {
		return errClosed
	}
	return c.lastEnd
}

// Close ends the connection, stops a redial in flight, wakes every request still waiting
// (they fail with an error) and waits for the reader goroutine to exit. Calls after Close
// fail and never dial. It is safe to call more than once.
func (c *Client) Close() error {
	c.state.Lock()
	c.closed = true
	c.failure, c.lastEnd = errClosed, errClosed
	conn := c.conn
	waiters := c.pending
	c.pending = map[[16]byte]chan hoarddbwire.Frame{}
	c.state.Unlock()
	for _, waiter := range waiters {
		close(waiter)
	}
	c.endLife()
	_ = conn.Close()
	c.reader.Wait()
	return nil
}

// register records the waiter for id on the live connection and returns that connection. A
// connection that ended is replaced first; a Client that was closed, or whose login a redial
// found rejected, answers with that error.
func (c *Client) register(ctx context.Context, id [16]byte, waiter chan hoarddbwire.Frame) error {
	for {
		c.state.Lock()
		switch {
		case c.closed:
			c.state.Unlock()
			return errClosed
		case c.fatal != nil:
			fatal := c.fatal
			c.state.Unlock()
			return fatal
		case c.failure == nil:
			if _, inFlight := c.pending[id]; inFlight {
				c.state.Unlock()
				return fmt.Errorf("ring: request id %x is already in flight on this client; ids must be unique among the requests waiting for an answer", id)
			}
			c.pending[id] = waiter
			c.state.Unlock()
			return nil
		}
		c.state.Unlock()
		if err := c.redial(ctx); err != nil {
			return err
		}
	}
}

// redial replaces the ended connection. One caller dials at a time under redialLock and the
// others find the new connection when they get the lock. The first redial after a connection
// ends is immediate; after a failed one the next waits a jittered backoff.
func (c *Client) redial(ctx context.Context) error {
	c.redialLock.Lock()
	defer c.redialLock.Unlock()
	c.state.Lock()
	switch {
	case c.closed:
		c.state.Unlock()
		return errClosed
	case c.fatal != nil:
		fatal := c.fatal
		c.state.Unlock()
		return fatal
	case c.failure == nil:
		c.state.Unlock()
		return nil // another caller redialled while this one waited
	}
	c.state.Unlock()

	if wait := time.Until(c.nextRedialAt); wait > 0 {
		timer := time.NewTimer(wait)
		defer timer.Stop()
		select {
		case <-timer.C:
		case <-ctx.Done():
			return fmt.Errorf("ring: the connection to %s ended and the call's deadline came before the next redial: %w", c.opts.Addr, ctx.Err())
		case <-c.life.Done():
			return errClosed
		}
	}
	dialCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	stopWatch := context.AfterFunc(c.life, cancel)
	defer stopWatch()
	conn, reader, minLength, err := connect(dialCtx, c.opts, c.insecureNotice)
	c.state.Lock()
	defer c.state.Unlock()
	if c.closed {
		if conn != nil {
			_ = conn.Close()
		}
		return errClosed
	}
	if err != nil {
		if errors.Is(err, errAuthRejected) {
			c.fatal = err
			return err
		}
		if ctx.Err() == nil { // the caller's own deadline or cancel is not the server's fault
			c.noteRedialFailure()
		}
		return err
	}
	c.conn, c.failure = conn, nil
	c.passwordMinLength.Store(minLength)
	c.backoff, c.nextRedialAt = 0, time.Time{}
	c.reader.Add(1)
	go c.readLoop(conn, reader)
	return nil
}

// noteRedialFailure sets when the next redial may start: 10 ms after the first failure,
// doubling to 1 s, each wait cut by up to half so Clients that lost one node together do not
// dial it in step. The caller holds redialLock.
func (c *Client) noteRedialFailure() {
	switch {
	case c.backoff == 0:
		c.backoff = redialBackoffMin
	case c.backoff*2 > redialBackoffMax:
		c.backoff = redialBackoffMax
	default:
		c.backoff *= 2
	}
	jittered := c.backoff/2 + time.Duration(mathrand.Int64N(int64(c.backoff/2)+1))
	c.nextRedialAt = time.Now().Add(jittered)
}

// roundtrip sends one frame under id and waits for the frame that answers it.
func (c *Client) roundtrip(ctx context.Context, op hoarddbwire.Opcode, id [16]byte, payload []byte) (hoarddbwire.Frame, error) {
	if _, hasDeadline := ctx.Deadline(); !hasDeadline {
		timeout := c.opts.RequestTimeout
		if timeout <= 0 {
			timeout = defaultRequestTimeout
		}
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, timeout)
		defer cancel()
	}
	waiter := make(chan hoarddbwire.Frame, 1)
	if err := c.register(ctx, id, waiter); err != nil {
		return hoarddbwire.Frame{}, err
	}

	if err := c.write(ctx, hoarddbwire.Frame{Op: op, ID: id, Payload: payload}); err != nil {
		c.forget(id)
		return hoarddbwire.Frame{}, err
	}
	select {
	case frame, ok := <-waiter:
		if !ok {
			return hoarddbwire.Frame{}, c.endedError()
		}
		return frame, nil
	case <-ctx.Done():
		c.forget(id)
		return hoarddbwire.Frame{}, fmt.Errorf("ring: no answer to %s (request id %x) before the deadline, so the server may or may not have applied it. "+
			"To retry a write safely, pass WithRequestID(%x): %w", op, id, id, ctx.Err())
	}
}

func (c *Client) forget(id [16]byte) {
	c.state.Lock()
	delete(c.pending, id)
	c.state.Unlock()
}

// write sends one frame. A write that fails or times out may have sent half a frame, so the
// connection is ended: the stream cannot be trusted afterwards. A frame over the protocol's
// size limit, and a writer whose deadline passed while it waited for its turn on the
// connection, send no byte, so the connection stays open.
func (c *Client) write(ctx context.Context, frame hoarddbwire.Frame) error {
	encoded, err := frame.AppendTo(make([]byte, 0, hoarddbwire.HeaderSize+len(frame.Payload)))
	if err != nil {
		return fmt.Errorf("ring: the request was not sent: %w. Send it as several smaller requests", err)
	}
	if err := c.writeLock.LockContext(ctx); err != nil {
		return fmt.Errorf("ring: the request was not sent: its deadline came while it waited to write to %s: %w", c.opts.Addr, err)
	}
	defer c.writeLock.Unlock()
	if err := ctx.Err(); err != nil {
		return fmt.Errorf("ring: the request was not sent: its deadline came while it waited to write to %s: %w", c.opts.Addr, err)
	}
	c.state.Lock()
	conn := c.conn
	c.state.Unlock()
	if deadline, ok := ctx.Deadline(); ok {
		if err := conn.SetWriteDeadline(deadline); err != nil {
			c.fail(conn, fmt.Errorf("ring: setting the write deadline on the connection to %s: %w", c.opts.Addr, err))
			return c.endedError()
		}
	}
	if _, err := conn.Write(encoded); err != nil {
		c.fail(conn, fmt.Errorf("ring: writing to %s: %w", c.opts.Addr, err))
		return c.endedError()
	}
	return nil
}

// call sends a request and returns the payload of its RING_REPLY, or the server's refusal as
// an *Error.
func (c *Client) call(ctx context.Context, op hoarddbwire.Opcode, id [16]byte, payload []byte) ([]byte, error) {
	frame, err := c.roundtrip(ctx, op, id, payload)
	if err != nil {
		return nil, err
	}
	switch frame.Op {
	case hoarddbwire.OpRingReply:
		return frame.Payload, nil
	case hoarddbwire.OpError:
		return nil, refusalError(frame.Payload)
	}
	return nil, frameError(frame.Op, op.String())
}
