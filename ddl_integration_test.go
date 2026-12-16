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

package hoarddb_test

import (
	"context"
	"errors"
	"runtime"
	"sync"
	"testing"

	hoarddb "github.com/hoarddb/hoarddb-go"
	"github.com/hoarddb/hoarddb-go/hoarddbwire"
)

// Every goroutine the client starts is a connection's reader, and Close, a
// discard and an abandoned call each stop theirs.
func TestClientStartsNoGoroutineItDoesNotStop(t *testing.T) {
	server := startServer(t)
	before := runtime.NumGoroutine()
	func() {
		ctx := testContext(t)
		client, err := hoarddb.Connect(ctx, pinnedFor(server, server.Password), hoarddb.WithPoolSize(3), hoarddb.WithBulkPoolSize(3))
		if err != nil {
			t.Fatal(err)
		}
		var group sync.WaitGroup
		for range 6 {
			group.Add(2)
			go func() {
				defer group.Done()
				if err := client.Ping(ctx); err != nil {
					t.Errorf("Ping: %v", err)
				}
			}()
			go func() {
				defer group.Done()
				if err := client.DoOnBulkLane(ctx, hoarddbwire.OpPing, hoarddbwire.OpPong); err != nil {
					t.Errorf("bulk call: %v", err)
				}
			}()
		}
		group.Wait()
		// An abandoned call closes its connection and the reader with it.
		abandoned, cancel := context.WithCancel(ctx)
		cancel()
		if err := client.CreateDatabase(abandoned, "app"); !errors.Is(err, context.Canceled) {
			t.Errorf("a cancelled call: %v, want context.Canceled", err)
		}
		if err := client.Close(); err != nil {
			t.Error(err)
		}
	}()
	waitUntil(t, func() bool { return runtime.NumGoroutine() <= before })
}
