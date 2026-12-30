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
	"log/slog"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/hoarddb/hoarddb-bson/bson"

	ringwire "github.com/hoarddb/hoarddb-wire"

	"github.com/hoarddb/hoarddb-go/hoarddbwire"
	"github.com/hoarddb/hoarddb-go/hoarddbwire/trust"
	"github.com/hoarddb/hoarddb-go/internal/auth"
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

// TryLock takes the mutex when it is free and reports whether it did.
func (m *ctxMutex) TryLock() bool {
	select {
	case m.slot <- struct{}{}:
		return true
	default:
		return false
	}
}

// LockContext waits for the mutex until ctx ends.
func (m *ctxMutex) LockContext(ctx context.Context) error {
	select {
	case m.slot <- struct{}{}:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Client is an authenticated session with a cluster, reached through the node it was dialled at.
// It is safe for concurrent use: it keeps a small pool of connections per member
// ([Options.PoolSize]), requests from many goroutines are pipelined on them, and each reply is
// matched to its request by request id.
//
// When a connection ends (the node restarted, an idle timeout, a network cut) the calls in
// flight on it fail, and the next call that needs it dials again with the same Options and logs
// in again. A connection the server had answered on is redialled at once; one that ended before
// any answer waits 10 ms, doubling to 1 s, before the next dial.
type Client struct {
	opts Options
	// insecureNotice makes the Insecure warning one record per Client, redials included.
	insecureNotice *sync.Once

	// capNotice makes the warning a growth dial meets at the server's per-address connection
	// limit one record per Client, however many slots are refused.
	capNotice sync.Once

	// untrustedNotice makes the warning about a member whose key the options do not pin one
	// record per Client.
	untrustedNotice sync.Once

	// home is the pool of the connection Dial opened, with the state and the methods that own
	// it. Every call of this Client goes out on it; pools holds one pool per member address.
	home *memberPool

	// pools is one pool per member address, made the first time the address is used; home is
	// the pool of Options.Addr. poolsLock guards it.
	pools     map[string]*memberPool
	poolsLock sync.Mutex
	// replaceLock makes one replaceView at a time: the background poll and a claim's synchronous
	// poll (BUG-1123) may both store a view, and the older must never be stored last.
	replaceLock sync.Mutex

	// state guards fatal and inFlight, which belong to the Client rather than to one
	// connection: a login the server rejected ends every link, and a request id in flight is
	// in flight whichever link carries it. Never take state while holding a link's state.
	state    sync.Mutex
	fatal    error
	inFlight map[[16]byte]struct{}

	// view is the cluster view the Client routes with, nil until the first call that routes
	// fetches it. viewLock makes one fetch at a time and guards viewRetryAt, the time before
	// which a failed fetch is not tried again.
	view        atomic.Pointer[routeView]
	viewLock    *ctxMutex
	viewRetryAt time.Time
	// dialAddr, when set, gives the address a member is dialled at in place of the client
	// address it published. It is nil outside tests: the committed topology fixtures carry
	// fixed addresses and this module has no topology encoder.
	dialAddr func(Member) string

	// The one background goroutine (watch.go): started with the first view, ended by Close.
	// redialEvery and pollEvery are its periods, set at Dial; tests shorten them before the
	// first view is fetched.
	redialEvery, pollEvery time.Duration
	// retryWait is the wait before send n+1 of a lone keyed call the server refused with a
	// refusal that passes by itself: backoffDelay, set at Dial. A test puts a fixed wait here to
	// show that the caller's deadline, not luck, ends the waiting.
	retryWait func(failures int) time.Duration
	// refresh wakes the background goroutine to fetch the view now: a refusal said it is old.
	refresh      chan struct{}
	watchOnce    sync.Once
	watchStarted atomic.Bool
	background   sync.WaitGroup

	life    context.Context // ends when Close runs, which stops a redial in flight
	endLife context.CancelFunc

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
	return trust.Policy{}, refuse(ringwire.CodeInvalidArgument, "Options trusts no server. Set Fingerprint to the value the server prints when it starts (Fingerprints for more than one), "+
		"or set KnownServers to the file that records the server's key (the hoardDB command line tool writes ~/.hoarddb/known_servers), "+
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
// A Client opens one connection per member at first and more only while the open ones are
// busy, up to a pool per member (Options.PoolSize, 8 by default). A server admits a limited
// number of connections from one source address (64 by default, HOARDDB_TCP_MAX_CONNS_PER_IP),
// so share one Client across goroutines instead of dialling one per request.
func Dial(ctx context.Context, opts Options) (*Client, error) {
	if opts.PoolSize < 0 {
		return nil, refuse(ringwire.CodeInvalidArgument, "Options.PoolSize is %d. Use 0 for the default of 8 connections per member, or a number from 1 up", opts.PoolSize)
	}
	if opts.PoolSize == 0 {
		opts.PoolSize = defaultPoolSize
	}
	opts, err := withLogin(opts)
	if err != nil {
		return nil, err
	}
	insecureNotice := &sync.Once{}
	conn, reader, minLength, err := connect(ctx, opts, opts.Addr, insecureNotice)
	if err != nil {
		return nil, err
	}
	client := &Client{opts: opts, insecureNotice: insecureNotice, inFlight: map[[16]byte]struct{}{}, viewLock: newCtxMutex(),
		redialEvery: deadRedialEvery, pollEvery: topologyPollEvery, refresh: make(chan struct{}, 1),
		retryWait: backoffDelay}
	client.home = client.poolFor(opts.Addr)
	home := client.home.links[0]
	home.conn, home.failure = conn, nil
	client.passwordMinLength.Store(minLength)
	client.life, client.endLife = context.WithCancel(context.Background())
	if _, err := rand.Read(client.idPrefix[:]); err != nil {
		client.endLife()
		_ = conn.Close()
		return nil, fmt.Errorf("ring: reading random bytes for request ids: %w", err)
	}
	client.reader.Add(1)
	go home.readLoop(conn, reader)
	return client, nil
}

// poolFor is the pool for addr, made on the first use and kept, so a Client holds one set of
// links per member rather than one per call. Pools are kept by canonical address (poolKey), so
// a member that publishes the dialled address in another spelling shares the pool Dial opened.
func (c *Client) poolFor(addr string) *memberPool {
	key := poolKey(addr)
	c.poolsLock.Lock()
	defer c.poolsLock.Unlock()
	if pool, ok := c.pools[key]; ok {
		return pool
	}
	pool := newMemberPool(c, addr, c.opts.PoolSize)
	if c.pools == nil {
		c.pools = map[string]*memberPool{}
	}
	c.pools[key] = pool
	return pool
}

// warnAtCap is the one record per Client of a growth dial the server refused because this
// host already holds as many connections as it admits: the pool keeps serving on the
// connections it has, so the record says so and names the fix.
func (c *Client) warnAtCap(addr string, open, size int) {
	c.capNotice.Do(func() {
		slog.Warn("the server's per-address connection limit is reached; this Client keeps to the connections it has",
			"address", addr, "open", open, "pool_size", size, "fix", capFix)
	})
}

// rejected is the login the server refused on a redial. It ends every link of the Client:
// dialling again with the same user and password cannot succeed.
func (c *Client) rejected() error {
	c.state.Lock()
	defer c.state.Unlock()
	return c.fatal
}

// reject records a refused login for the whole Client.
func (c *Client) reject(err error) {
	c.state.Lock()
	c.fatal = err
	c.state.Unlock()
}

// claim records id as in flight for the whole Client, so a second request with the same id is
// refused whichever connection the pool would have sent it on.
func (c *Client) claim(id [16]byte) error {
	c.state.Lock()
	defer c.state.Unlock()
	if _, inFlight := c.inFlight[id]; inFlight {
		return refuse(ringwire.CodeInvalidArgument, "request id %x is already in flight on this client; ids must be unique among the requests waiting for an answer", id)
	}
	c.inFlight[id] = struct{}{}
	return nil
}

// release forgets id once its request is answered or abandoned.
func (c *Client) release(id [16]byte) {
	c.state.Lock()
	delete(c.inFlight, id)
	c.state.Unlock()
}

// withLogin is opts with the Login every dial of the Client logs in with: Options.Login, or one
// made from User and Password. The Client keeps no copy of the password: the Login wipes its
// own after the one derivation.
func withLogin(opts Options) (Options, error) {
	switch {
	case opts.Login != nil && opts.Password != "":
		return opts, refuse(ringwire.CodeInvalidArgument, "Options.Login and Options.Password are both set, and a Login carries its own password. "+
			"Set Options.Login alone to share one Login across Clients, or Options.User and Options.Password alone for a Client that logs in by itself")
	case opts.Login != nil && opts.User != "" && opts.User != opts.Login.User():
		return opts, refuse(ringwire.CodeInvalidArgument, "Options.User is %q and Options.Login logs in as %q. Leave Options.User empty when you set Options.Login", opts.User, opts.Login.User())
	case opts.Login != nil:
		opts.User = opts.Login.User()
	default:
		opts.Login = NewLogin(opts.User, opts.Password)
		opts.Password = ""
	}
	return opts, nil
}

// connect opens one TLS connection to addr and logs in on it with opts.Login. Dial and a
// redial both use it, so a redial applies the same server pins and the same Login. A Login that
// will not log in now (it ended, or holds off) fails the dial before anything is dialled.
func connect(ctx context.Context, opts Options, addr string, insecureNotice *sync.Once) (net.Conn, *bufio.Reader, int32, error) {
	if err := opts.Login.inner.Ready(); err != nil {
		return nil, nil, 0, loginFailure(opts.Login, addr, err)
	}
	policy, err := trustPolicy(opts, insecureNotice)
	if err != nil {
		return nil, nil, 0, err
	}
	tlsConfig, err := trust.NewTLSConfig(addr, policy)
	if err != nil {
		return nil, nil, 0, fmt.Errorf("ring: building the TLS config for %s: %w", addr, err)
	}
	timeout := opts.DialTimeout
	if timeout <= 0 {
		timeout = defaultDialTimeout
	}
	dialCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	dialer := tls.Dialer{NetDialer: &net.Dialer{}, Config: tlsConfig}
	raw, err := dialer.DialContext(dialCtx, "tcp", addr)
	if err != nil {
		return nil, nil, 0, fmt.Errorf("ring: connecting to %s: %w. %s", addr, err, connectHint(opts, err))
	}
	// A login blocked in a read does not see the context end, so the connection is closed
	// under it; that is how Close and a cancelled call stop a redial.
	stopWatch := context.AfterFunc(dialCtx, func() { _ = raw.Close() })
	reader := bufio.NewReader(raw)
	info, err := exchangeOn(dialCtx, opts.Login, addr, raw, reader)
	if err != nil {
		stopWatch()
		_ = raw.Close()
		return nil, nil, 0, err
	}
	if !stopWatch() {
		_ = raw.Close()
		return nil, nil, 0, fmt.Errorf("ring: the login to %s was cut off: %w", addr, dialCtx.Err())
	}
	return raw, reader, info.PasswordMinLength, nil
}

// exchangeOn runs the login exchange on a connection whose reader has not started, so the
// exchange reads its replies itself, under the context's deadline.
func exchangeOn(ctx context.Context, login *Login, addr string, conn net.Conn, reader *bufio.Reader) (auth.Info, error) {
	if deadline, ok := ctx.Deadline(); ok {
		if err := conn.SetDeadline(deadline); err != nil {
			return auth.Info{}, fmt.Errorf("ring: setting the login deadline: %w", err)
		}
		defer func() { _ = conn.SetDeadline(time.Time{}) }()
	}
	info, err := login.inner.Exchange(ctx, &frameConn{conn: conn, reader: reader, addr: addr, user: login.User()}, addr)
	if err != nil {
		return auth.Info{}, loginFailure(login, addr, err)
	}
	return info, nil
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

// capFix is the fix that goes with a connection refused for the per-source limit.
const capFix = "To fix it, lower Options.PoolSize (a Client opens up to 8 connections to each member by default), " +
	"share one Client across goroutines instead of dialling one per worker, " +
	"or raise HOARDDB_TCP_MAX_CONNS_PER_IP (tcp.max_conns_per_ip) on the server"

// NextRequestID returns a request id no other request of this client uses: 8 random bytes
// chosen at Dial and an 8-byte counter. Keep it to retry a write with [WithRequestID].
func (c *Client) NextRequestID() [16]byte {
	var id [16]byte
	copy(id[:8], c.idPrefix[:])
	binary.BigEndian.PutUint64(id[8:], c.idCounter.Add(1))
	return id
}

// Close ends every connection of every pool, stops a redial in flight, wakes every request
// still waiting (they fail with an error) and waits for the reader goroutines and the
// background goroutine to exit. Calls
// after Close fail and never dial. It is safe to call more than once.
func (c *Client) Close() error {
	c.poolsLock.Lock()
	pools := make([]*memberPool, 0, len(c.pools))
	for _, pool := range c.pools {
		pools = append(pools, pool)
	}
	c.poolsLock.Unlock()
	for _, pool := range pools {
		pool.close()
	}
	c.endLife()
	c.reader.Wait()
	c.background.Wait()
	return nil
}

// call sends a request and returns the payload of its RING_REPLY, or the server's refusal as
// an *Error.
func (c *Client) call(ctx context.Context, op hoarddbwire.Opcode, id [16]byte, payload []byte) ([]byte, error) {
	return c.callAt(ctx, c.home, op, id, payload)
}

// callAt is call on one pool: the routing steps send a keyed call to the pool of the member
// that owns the key instead of the one Dial opened.
func (c *Client) callAt(ctx context.Context, pool *memberPool, op hoarddbwire.Opcode, id [16]byte, payload []byte) ([]byte, error) {
	return c.callAtFor(ctx, pool, op, id, payload, op == hoarddbwire.OpRingKeyed || op == hoarddbwire.OpRingBatch)
}

// callAtFor is callAt that says whether the request is a write, the only kind whose error frame is
// read for write_outcome: a keyed read, a list, a get-many and an admin command are not.
func (c *Client) callAtFor(ctx context.Context, pool *memberPool, op hoarddbwire.Opcode, id [16]byte, payload []byte, write bool) ([]byte, error) {
	frame, err := pool.roundtrip(ctx, op, id, payload)
	if err != nil {
		return nil, err
	}
	return replyPayload(frame, op, write)
}

// replyPayload is the payload of the RING_REPLY frame that answered op, or the server's refusal as
// an *Error, read as callAtFor says for a write.
func replyPayload(frame hoarddbwire.Frame, op hoarddbwire.Opcode, write bool) ([]byte, error) {
	switch frame.Op {
	case hoarddbwire.OpRingReply:
		return frame.Payload, nil
	case hoarddbwire.OpError:
		if !write {
			return nil, refusalError(frame.Payload)
		}
		failure := writeRefusalError(frame.Payload)
		var refusal *Error
		if !errors.As(failure, &refusal) {
			// A frame arrived for a request that may be a write, and its answer cannot be used.
			return nil, &unreadableReply{cause: failure}
		}
		return nil, failure
	}
	return nil, &unreadableReply{cause: frameError(frame.Op, op.String())}
}
