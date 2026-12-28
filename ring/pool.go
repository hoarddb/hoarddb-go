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
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/hoarddb/hoarddb-go/hoarddbwire"
)

// defaultPoolSize is the number of connections a Client keeps to one member when
// Options.PoolSize is 0.
const defaultPoolSize = 8

// errNotDialled is why a link the pool allocated has no connection yet. It is the failure a
// redial is asked to replace, so the first call a link carries dials it through the same
// path a link whose connection ended takes.
var errNotDialled = errors.New("ring: this connection has not been dialled yet")

// memberPool is the set of connections one Client keeps to one member address. Links are
// allocated when the pool is made and dialled as they are needed, so an idle member costs no
// connection.
type memberPool struct {
	client *Client
	addr   string
	links  []*link
	reach  memberReach
}

// newMemberPool allocates size links for addr, none of them dialled.
func newMemberPool(client *Client, addr string, size int) *memberPool {
	pool := &memberPool{client: client, addr: addr, links: make([]*link, size)}
	for index := range pool.links {
		pool.links[index] = &link{
			client:     client,
			pool:       pool,
			addr:       addr,
			writeLock:  newCtxMutex(),
			redialLock: newCtxMutex(),
			pending:    map[[16]byte]chan hoarddbwire.Frame{},
			failure:    errNotDialled,
		}
	}
	return pool
}

// pick is the link the next request goes out on, and the rule that keeps an idle Client at one
// connection per member while letting a busy one use its whole pool:
//
//  1. the up link with the fewest requests waiting (lowest index on a tie), when that link has
//     none: nothing is queued behind it, so it is the fastest one there is;
//  2. else a link that is not up and whose next redial is not in the future: its first request
//     dials it, which is how the pool grows under load;
//  3. else the up link with the fewest requests waiting: the pool has grown as far as it may
//     and a call goes out rather than waiting for a dial;
//  4. else, with no link up, the one whose redial may start first, so a call waits for the
//     shortest backoff there is.
//
// A link whose connection went silent (link.silent) counts as none of these while any other link
// can be used: it stays open only for the requests still waiting on it, and a path that drops
// packets without closing would let every request sent down it meet its deadline.
func (p *memberPool) pick() *link {
	busiestIndex, busiestPending := -1, 0
	earliestIndex := -1
	var earliestDialAt time.Time
	silentIndex, silentPending := -1, 0
	for index, l := range p.links {
		pending, up, dialAt, silent := l.load()
		if up && silent {
			if silentIndex < 0 || pending < silentPending {
				silentIndex, silentPending = index, pending
			}
			continue
		}
		if up {
			if pending == 0 {
				return l
			}
			if busiestIndex < 0 || pending < busiestPending {
				busiestIndex, busiestPending = index, pending
			}
			continue
		}
		if !dialAt.After(time.Now()) {
			return l
		}
		if earliestIndex < 0 || dialAt.Before(earliestDialAt) {
			earliestIndex, earliestDialAt = index, dialAt
		}
	}
	if busiestIndex >= 0 {
		return p.links[busiestIndex]
	}
	if earliestIndex >= 0 {
		return p.links[earliestIndex]
	}
	return p.links[silentIndex]
}

// acquire picks the link the next request goes out on and makes sure it has a connection. A
// dial that fails while another link of the pool is up is not passed on: the call goes out on
// that link, so a pool that cannot grow keeps serving on what it has.
func (p *memberPool) acquire(ctx context.Context) (*link, error) {
	chosen := p.pick()
	if chosen.up() {
		return chosen, nil
	}
	alternate, up := p.leastBusyUpLink()
	if !up {
		if err := chosen.redial(ctx); err != nil {
			return nil, err
		}
		return chosen, nil
	}
	if err := chosen.tryDial(ctx); err != nil {
		if errors.Is(err, ErrTooManyConnections) {
			// This was a growth dial, and the server has no room for it: the one record names
			// the cap and the fix, and the slot is held (capHold) so the next call does not
			// ask for it again.
			p.client.warnAtCap(p.addr, p.openLinks(), len(p.links))
		}
		return alternate, nil
	}
	return chosen, nil
}

// openLinks is how many links of the pool have a connection right now, for the cap warning.
func (p *memberPool) openLinks() int {
	open := 0
	for _, l := range p.links {
		if l.up() {
			open++
		}
	}
	return open
}

// leastBusyUpLink is the up link with the fewest requests waiting, and whether there is one. A
// link whose connection went silent is not one to fall back on.
func (p *memberPool) leastBusyUpLink() (*link, bool) {
	least, pending := -1, 0
	for index, l := range p.links {
		waiting, up, _, silent := l.load()
		if up && !silent && (least < 0 || waiting < pending) {
			least, pending = index, waiting
		}
	}
	if least < 0 {
		return nil, false
	}
	return p.links[least], true
}

// roundtrip sends one frame on the link acquire chose and waits for the frame that answers it.
// A context with no deadline gets Options.RequestTimeout for the whole of it, the dial included.
// The request id is claimed for the whole Client first, so the same id cannot be in flight on
// two connections at once.
func (p *memberPool) roundtrip(ctx context.Context, op hoarddbwire.Opcode, id [16]byte, payload []byte) (hoarddbwire.Frame, error) {
	return p.roundtripFor(ctx, op, id, payload, false)
}

// roundtripFor is roundtrip that, when resendLost is true, sends the request once more after its
// connection ended without an answer. Only a read may ask for it. The second send goes out on the
// same link, redialled: when every connection of the pool ended together (a server restart), any
// other link that still looks up may be one that has not noticed yet.
func (p *memberPool) roundtripFor(ctx context.Context, op hoarddbwire.Opcode, id [16]byte, payload []byte, resendLost bool) (hoarddbwire.Frame, error) {
	if _, hasDeadline := ctx.Deadline(); !hasDeadline {
		// Here and not once a link is chosen: the dial acquire may have to make, and the wait
		// before it, are part of the request, and a caller that set no deadline must not sit
		// out a dial timeout or a held slot that Options.RequestTimeout was meant to bound.
		timeout := p.client.opts.RequestTimeout
		if timeout <= 0 {
			timeout = defaultRequestTimeout
		}
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, timeout)
		defer cancel()
	}
	if err := p.client.claim(id); err != nil {
		return hoarddbwire.Frame{}, err
	}
	defer p.client.release(id)
	chosen, err := p.acquire(ctx)
	if err != nil {
		return hoarddbwire.Frame{}, err
	}
	frame, err := chosen.roundtrip(ctx, op, id, payload)
	if resendLost && endedAfterSend(err) && callerGaveUp(ctx) == nil {
		if dialErr := chosen.redial(ctx); dialErr != nil {
			return hoarddbwire.Frame{}, fmt.Errorf("%w; dialling again to repeat the read: %w", err, dialErr)
		}
		frame, err = chosen.roundtrip(ctx, op, id, payload)
	}
	if err != nil || !loginRevoked(frame) {
		return frame, err
	}
	// NOT_AUTHENTICATED: the server refused the request unapplied because this connection's
	// login was revoked, and the reader ended the connection. Sent once more, under the same
	// id, on a connection that logs in afresh with the Login's keys. A password change ends the Login at that login, and its error is returned; a
	// second refusal is returned as it came.
	if chosen, err = p.acquire(ctx); err != nil {
		return hoarddbwire.Frame{}, err
	}
	return chosen.roundtrip(ctx, op, id, payload)
}

// lastDialErr is why a dial of the pool failed, for an error that has to say why
// the member cannot be reached. A pool none of whose dials failed answers with a sentence instead.
func (p *memberPool) lastDialErr() error {
	for _, l := range p.links {
		l.state.Lock()
		err := l.lastDialErr
		l.state.Unlock()
		if err != nil {
			return err
		}
	}
	return fmt.Errorf("ring: no connection to %s is up", p.addr)
}

// retire ends every link of the pool because its member, memberID, left the cluster (link.retire).
func (p *memberPool) retire(memberID string) {
	reason := fmt.Errorf("ring: the connection to %s was closed because member %s left the cluster", p.addr, memberID)
	for _, l := range p.links {
		l.retire(reason)
	}
}

// close ends every link of the pool for good, dialled or not.
func (p *memberPool) close() {
	for _, l := range p.links {
		l.close()
	}
}
