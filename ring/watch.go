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
	"time"

	ringwire "github.com/hoarddb/hoarddb-wire"
)

const (
	// deadRedialEvery is how often the background goroutine dials a member this Client marked
	// dead or capped, to learn that it is back.
	deadRedialEvery = 5 * time.Second
	// topologyPollEvery is how often the background goroutine asks whether the view changed.
	topologyPollEvery = 2 * time.Minute
)

// startWatch starts the Client's one background goroutine, the first time a view is stored. A
// Client that never routes never starts it.
func (c *Client) startWatch() {
	c.watchOnce.Do(func() {
		c.watchStarted.Store(true)
		c.background.Add(1)
		go c.watch()
	})
}

// watch is the Client's one background goroutine, on one ticker. Every redialEvery it dials the
// members this Client cannot reach, so a node that came back is used again without a call having
// to fail on it first. Every pollEvery it asks whether the view changed, and it asks at once when
// a refusal said the view is old (wakeRefresh), though never more often than once per redialEvery:
// a cluster that is moving slots answers many requests that way in the same second. It ends when
// the Client's life ends, and Close waits for it.
func (c *Client) watch() {
	defer c.background.Done()
	ticker := time.NewTicker(min(c.redialEvery, c.pollEvery))
	defer ticker.Stop()
	started := time.Now()
	lastRedial, lastPoll := started, started
	var lastRefresh time.Time // zero: the first refusal that asks for a refresh gets one at once
	refreshWaiting := false
	for {
		select {
		case <-c.life.Done():
			return
		case <-c.refresh:
			refreshWaiting = true
		case <-ticker.C:
		}
		now := time.Now()
		if now.Sub(lastRedial) >= c.redialEvery {
			lastRedial = now
			c.redialUnreachable()
		}
		if early := refreshWaiting && now.Sub(lastRefresh) >= c.redialEvery; early || now.Sub(lastPoll) >= c.pollEvery {
			if early {
				refreshWaiting, lastRefresh = false, now
			}
			lastPoll = now
			c.pollView()
		}
	}
}

// wakeRefresh asks the background goroutine to fetch the view now. It never blocks: one request
// waiting is enough, and a Client with no view yet has nobody listening.
func (c *Client) wakeRefresh() {
	select {
	case c.refresh <- struct{}{}:
	default:
	}
}

// staleView reports whether err is a refusal that says the view the request was routed with is
// old: the node is not the owner, or the cluster's epoch moved.
func staleView(err error) bool {
	var refusal *Error
	return errors.As(err, &refusal) && (refusal.Code == ringwire.CodeNotOwner || refusal.Code == ringwire.CodeStaleEpoch)
}

// pollView asks one node for the topology, sending the numbers of the held view so a node whose
// view matches answers "unchanged" without the table, and stores a view that is not older. It
// asks the dialled node while that is reachable, else the reachable member with the smallest id.
// A failed poll changes nothing: the next one asks again.
func (c *Client) pollView() {
	ctx, cancel := context.WithTimeout(c.life, memberDialTimeout)
	defer cancel()
	c.pollViewWithin(ctx)
}

// pollViewWithin is pollView bounded by ctx: the background goroutine's poll, and the one a claim
// refused NOT_OWNER waits for before it is sent again (sendKeyed).
func (c *Client) pollViewWithin(ctx context.Context) {
	held := c.view.Load()
	if held == nil {
		return
	}
	pool := c.home
	if pool.status() != memberReachable {
		pool = nil
		for _, member := range held.topology.Members { // sorted by id
			if candidate := held.pools[member.ID]; candidate != nil && candidate.status() == memberReachable {
				pool = candidate
				break
			}
		}
		if pool == nil {
			return
		}
	}
	topology, err := c.topologyAt(ctx, pool, held.topology)
	if err != nil || topology == held.topology {
		return
	}
	c.replaceView(topology)
}

// redialUnreachable dials, once each, the members marked dead or capped: the pools of the held
// view, and the dialled node's. A dial that succeeds clears the mark (memberPool.noteConnected).
// The link's own wait is honoured, so a member at its cap is asked every capHold and not every
// tick. A member whose key is not pinned is left alone: dialling it again cannot succeed until
// the options change.
func (c *Client) redialUnreachable() {
	pools := map[*memberPool]struct{}{c.home: {}}
	if view := c.view.Load(); view != nil {
		for _, pool := range view.pools {
			pools[pool] = struct{}{}
		}
	}
	for pool := range pools {
		if status := pool.status(); status != memberDead && status != memberCapped {
			continue
		}
		if c.life.Err() != nil {
			return
		}
		// The dial bounds itself by memberDialTimeout and ends with the Client's life.
		// Its error needs no handling here: link.dial already recorded what it means for the
		// link's next redial and for the member's status, and the next tick tries again.
		_ = pool.links[0].tryDial(context.Background())
	}
}
