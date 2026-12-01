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
	"fmt"
	"net"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-go/internal/servertest"
	"github.com/hoarddb/hoarddb-go/ring"
)

// This file is the saturation measurement of the ring Client's connection pool. BUG-0947 asks that one shared
// Client sustain what one Client per worker gets, and that a saturated Client report a bounded error rate; a fake
// server cannot show either. It starts one ring node from HOARDDB_SERVER_BIN, inserts 1,000 documents and runs 64
// goroutines of Get for 20 seconds in three arms: one Client with PoolSize 1 (the driver before the pool), one
// Client with the default pool, and 64 Clients with PoolSize 1 (one per worker). It prints, per arm, the
// operations per second, the errors and the connections open at the end. It runs nothing unless
// HOARDDB_POOL_MEASURE is set, so it is part of no gate, and it asserts nothing about speed: it fails only when the
// default arm has more errors than successes.
//
//	HOARDDB_POOL_MEASURE=1 HOARDDB_SERVER_BIN=... go test -run TestPoolSaturationMeasurement -timeout 10m -v .
//
// Knobs: HOARDDB_POOL_WORKERS (default 64), HOARDDB_POOL_SECONDS (default 20), HOARDDB_POOL_DOCS (default 1000).

// poolArmResult is what one arm of the measurement came to.
type poolArmResult struct {
	operations, failures int64
	connections          int
	elapsed              time.Duration
}

// connectionsTo counts this machine's established TCP connections whose far end is address, from
// /proc/net/tcp. The driver exports no connection count and this test is outside its package, so the kernel is
// asked. It returns -1 where that file cannot be read (not Linux), and the arm then prints "connections=-1".
func connectionsTo(address string) int {
	_, portText, err := net.SplitHostPort(address)
	if err != nil {
		return -1
	}
	var port int
	if _, err := fmt.Sscanf(portText, "%d", &port); err != nil {
		return -1
	}
	table, err := os.ReadFile("/proc/net/tcp")
	if err != nil {
		return -1
	}
	const established = "01"
	farEnd := fmt.Sprintf(":%04X", port)
	count := 0
	for _, line := range strings.Split(string(table), "\n")[1:] {
		columns := strings.Fields(line)
		// columns: sl, local_address, rem_address, st, ...
		if len(columns) > 3 && strings.HasSuffix(columns[2], farEnd) && columns[3] == established {
			count++
		}
	}
	return count
}

// TestPoolSaturationMeasurement prints the three arms. See the comment at the top of the file.
func TestPoolSaturationMeasurement(t *testing.T) {
	if os.Getenv("HOARDDB_POOL_MEASURE") == "" {
		t.Skip("set HOARDDB_POOL_MEASURE=1 to run the connection pool saturation measurement")
	}
	workers, seconds, docs := measureEnvInt("HOARDDB_POOL_WORKERS", 64), measureEnvInt("HOARDDB_POOL_SECONDS", 20), measureEnvInt("HOARDDB_POOL_DOCS", 1000)
	server := servertest.Start(t, servertest.Options{Env: map[string]string{
		"HOARDDB_CLUSTER_ENABLED": "1", "HOARDDB_NODE_ID": "pool-one",
	}})
	ctx, cancel := context.WithTimeout(context.Background(), time.Duration(3*seconds+120)*time.Second)
	defer cancel()
	dial := func(poolSize int) *ring.Client {
		client, err := ring.Dial(ctx, ring.Options{Addr: server.Address, User: server.User, Password: server.Password,
			Fingerprint: server.Fingerprint, PoolSize: poolSize})
		if err != nil {
			t.Fatal(err)
		}
		return client
	}

	setup := dial(0)
	if _, err := setup.CreateDatabase(ctx, "poolmeasure", 0); err != nil {
		t.Fatal(err)
	}
	if _, err := setup.CreateBucket(ctx, "poolmeasure", "User", []ring.FieldDecl{{Name: "Name", Type: "string"}}); err != nil {
		t.Fatal(err)
	}
	users := setup.Bucket("poolmeasure", "User")
	for n := range docs {
		if _, err := users.Insert(ctx, fmt.Sprintf("u%06d", n), ring.Doc{"Name": fmt.Sprintf("user %d", n)}); err != nil {
			t.Fatalf("inserting document %d: %v", n, err)
		}
	}
	if err := setup.Close(); err != nil {
		t.Fatal(err)
	}

	// run measures one arm: clients holds one Client per worker (the same one repeated when it is shared).
	run := func(clients []*ring.Client) poolArmResult {
		var operations, failures atomic.Int64
		armCtx, stop := context.WithTimeout(ctx, time.Duration(seconds)*time.Second)
		defer stop()
		started := time.Now()
		var running sync.WaitGroup
		for worker, client := range clients {
			running.Add(1)
			go func() {
				defer running.Done()
				bucket := client.Bucket("poolmeasure", "User")
				for n := worker; armCtx.Err() == nil; n++ {
					callCtx, done := context.WithTimeout(armCtx, 5*time.Second)
					_, err := bucket.Get(callCtx, fmt.Sprintf("u%06d", n%docs))
					done()
					switch {
					case err == nil:
						operations.Add(1)
					case armCtx.Err() == nil: // a call the end of the arm cut off is not an error of the driver
						failures.Add(1)
					}
				}
			}()
		}
		running.Wait()
		return poolArmResult{operations: operations.Load(), failures: failures.Load(), connections: connectionsTo(server.Address), elapsed: time.Since(started)}
	}
	shared := func(poolSize int) []*ring.Client {
		client := dial(poolSize)
		clients := make([]*ring.Client, workers)
		for worker := range clients {
			clients[worker] = client
		}
		return clients
	}
	perWorker := func() []*ring.Client {
		clients := make([]*ring.Client, workers)
		for worker := range clients {
			clients[worker] = dial(1) // the server admits 64 connections per source address by default
		}
		return clients
	}
	arms := []struct {
		name    string
		clients func() []*ring.Client
	}{
		{"one Client, PoolSize 1", func() []*ring.Client { return shared(1) }},
		{"one Client, default pool", func() []*ring.Client { return shared(0) }},
		{"one Client per worker, PoolSize 1", perWorker},
	}
	for _, arm := range arms {
		clients := arm.clients()
		result := run(clients)
		closed := map[*ring.Client]bool{}
		for _, client := range clients {
			if !closed[client] {
				closed[client] = true
				if err := client.Close(); err != nil {
					t.Errorf("closing a Client of arm %q: %v", arm.name, err)
				}
			}
		}
		t.Logf("MEASURE arm=%q workers=%d seconds=%.1f ops=%d ops_per_s=%.0f errors=%d connections=%d",
			arm.name, workers, result.elapsed.Seconds(), result.operations, float64(result.operations)/result.elapsed.Seconds(), result.failures, result.connections)
		if arm.name == "one Client, default pool" && result.failures > result.operations {
			t.Errorf("the default pool had %d errors and %d successes: a saturated Client must not fail more calls than it serves", result.failures, result.operations)
		}
	}
}
