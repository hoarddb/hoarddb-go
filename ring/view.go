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
	"log/slog"
	"time"

	"github.com/hoarddb/hoarddb-go/hoarddbwire/trust"
)

// viewRetryEvery is how long the Client waits after a topology fetch failed before it asks
// again. Until then its calls go to the dialled node, as they did before the Client routed.
const viewRetryEvery = 5 * time.Second

// routeView is the cluster view the Client routes with: the topology, and for every member that
// published a client address the pool of connections to it. It is immutable once stored; a newer
// view replaces it whole.
type routeView struct {
	topology *Topology
	// pools maps a member id to its pool. A member with no client address has none, and its keys
	// go to another node, which forwards them.
	pools map[string]*memberPool
}

// poolKey is the key of an address in Client.pools: its canonical form, so two spellings of one
// host and port share a pool, or the text as given when it has no canonical form. A name and an
// IP address are never equal (the trust package's rule), so a node dialled by name and published
// by address has two pools.
func poolKey(addr string) string {
	canonical, err := trust.CanonicalServerAddress(addr)
	if err != nil {
		return addr
	}
	return canonical
}

// memberAddr is the address the Client dials member at: the client address it published.
func (c *Client) memberAddr(member Member) string {
	if c.dialAddr != nil {
		return c.dialAddr(member)
	}
	return member.Addr
}

// newRouteView builds the view of topology. It makes the pools and dials nothing: a member's
// first connection opens when the first request is routed to it.
func (c *Client) newRouteView(topology *Topology) *routeView {
	view := &routeView{topology: topology, pools: make(map[string]*memberPool, len(topology.Members))}
	for _, member := range topology.Members {
		if addr := c.memberAddr(member); addr != "" {
			view.pools[member.ID] = c.poolFor(addr)
		}
	}
	return view
}

// routingView is the view the Client routes with, fetched from the dialled node the first time it
// is asked for. It returns nil when there is none: the fetch failed, or failed less than
// viewRetryEvery ago, or ctx ended while another caller was fetching. A fetch that ended because
// its caller cancelled is not a failure of the node and is tried again by the next caller. A caller with no view sends
// its request to the dialled node.
func (c *Client) routingView(ctx context.Context) *routeView {
	if view := c.view.Load(); view != nil {
		return view
	}
	if err := c.viewLock.LockContext(ctx); err != nil {
		return nil
	}
	defer c.viewLock.Unlock()
	if view := c.view.Load(); view != nil {
		return view // another caller fetched it while this one waited
	}
	if time.Now().Before(c.viewRetryAt) {
		return nil
	}
	topology, err := c.Topology(ctx, nil)
	if err != nil {
		// A caller that cancelled its own call says nothing about the node: the next caller
		// fetches. Every other failure, a caller's deadline included, waits, so a node that
		// is slow to answer does not cost each call its whole deadline.
		if !errors.Is(ctx.Err(), context.Canceled) {
			c.viewRetryAt = time.Now().Add(viewRetryEvery)
		}
		return nil
	}
	view := c.newRouteView(topology)
	c.view.Store(view)
	c.startWatch()
	return view
}

// memberIDs is the id of every member of the view.
func (v *routeView) memberIDs() []string {
	ids := make([]string, len(v.topology.Members))
	for place, member := range v.topology.Members {
		ids[place] = member.ID
	}
	return ids
}

// usable reports whether this Client can send a request to member right now: the member has a
// pool (it published a client address) and nothing this Client knows says it cannot be reached.
// member "" is the dialled node.
//
// A member skipped because its key is not pinned is worth one record per Client: without it the
// developer sees a cluster that works and never learns that one node is reached through another.
func (c *Client) usable(view *routeView, member string) bool {
	pool := c.home
	if member != "" {
		if pool = view.pools[member]; pool == nil {
			return false
		}
	}
	status := pool.status()
	if status == memberUntrusted && member != "" {
		c.untrustedNotice.Do(func() {
			slog.Warn("a cluster member's certificate is not pinned, so requests for its documents go through another node",
				"member", member, "address", pool.addr, "fix", "add its fingerprint to Options.Fingerprints")
		})
	}
	return status == memberReachable
}

// notOlder reports whether got may replace held: its (Epoch, StateSeq) pair is not lower. A node
// that lags behind the cluster answers with an older pair, and must not roll the view back.
func notOlder(got, held *Topology) bool {
	if got.Epoch != held.Epoch {
		return got.Epoch > held.Epoch
	}
	return got.StateSeq >= held.StateSeq
}

// replaceView makes topology the view the Client routes with, unless it is older than the one
// held. Members that are new get a pool. The pool of a member that left is retired and forgotten,
// except the pool Dial opened: every un-routed call goes out on that one whatever the view says.
// The background goroutine and a claim refused NOT_OWNER (sendKeyed) both call it, so replaceLock
// makes the load, the comparison, the store and the retiring of pools one step: an older view is
// never stored over a newer one, and a pool is retired once.
func (c *Client) replaceView(topology *Topology) {
	c.replaceLock.Lock()
	defer c.replaceLock.Unlock()
	held := c.view.Load()
	if held != nil && !notOlder(topology, held.topology) {
		return
	}
	fresh := c.newRouteView(topology)
	c.view.Store(fresh)
	if held == nil {
		return
	}
	kept := map[*memberPool]bool{c.home: true}
	for _, pool := range fresh.pools {
		kept[pool] = true
	}
	for member, pool := range held.pools {
		if kept[pool] {
			continue
		}
		c.poolsLock.Lock()
		delete(c.pools, poolKey(pool.addr))
		c.poolsLock.Unlock()
		// Not close: the Client is open, and a call in flight on this pool, or one that picked
		// it from the old view an instant ago, must be told the truth (link.retire).
		pool.retire(member)
	}
}
