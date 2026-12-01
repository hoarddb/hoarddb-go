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
	"io"
	"net/http"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-bson/bson"

	"github.com/hoarddb/hoarddb-go/internal/servertest"
	"github.com/hoarddb/hoarddb-go/ring"
)

// This file is the measurement of push many and put many: it loads a ledger of accounts, each a document with a
// btreeStore of expenses and a hashStore of invoices, once with one put per expense (in batch frames of 255) and once with put many of up to 1,000 expenses, against a server it starts from
// HOARDDB_SERVER_BIN, and reports the seed time, the p99 latency of a single put by a probe writer on the document
// being loaded, and the ledger's totals read back. It sends nothing unless HOARDDB_MANY_MEASURE is set, so it
// is part of no gate. It prints numbers for the person running it.
//
//	HOARDDB_MANY_MEASURE=1 HOARDDB_SERVER_BIN=... go test -run TestManyLoadMeasurement -timeout 3h -v .
//
// Knobs: HOARDDB_MANY_SCALE (accounts are 30 times it, default 1), HOARDDB_MANY_DEPTH (expenses per account,
// default 10000), HOARDDB_MANY_WORKERS (default 16), HOARDDB_MANY_REPS (default 1), HOARDDB_MANY_MODES (a comma
// list of single and many, default both), HOARDDB_MANY_OUT (a directory for the server's CPU profile of each run,
// server-cpu-single.pprof and server-cpu-many.pprof, the last repetition's; default none) and
// HOARDDB_MANY_PROFILE_SECONDS (how long it samples from half a second in, default 3) and HOARDDB_MANY_PROBE_MS
// (the pause between the probe's puts, default 20: a many load lasts a few seconds, so a shorter pause gives its p99 more samples).

const (
	measureInvoices   = 40
	measureBatchFrame = 255
	measureManyChunk  = 1000
)

func measureEnvInt(name string, fallback int) int {
	if text := os.Getenv(name); text != "" {
		if value, err := strconv.Atoi(text); err == nil && value > 0 {
			return value
		}
	}
	return fallback
}

// measureExpense is the key and the amount of expense n of account rank: the key sorts by time, the amount is a
// function of both, so the totals can be recomputed after the load.
func measureExpense(rank, n int) (key string, amount int64) {
	return fmt.Sprintf("%010d-%05d", 1700000000+int64(n)*3600, n), int64(100 + (rank*7919+n*104729)%50000)
}

func measureExpenseTotal(rank, depth int) int64 {
	var total int64
	for n := 0; n < depth; n++ {
		_, amount := measureExpense(rank, n)
		total += amount
	}
	return total
}

type measureResult struct {
	seconds  float64
	writes   int64
	requests int64
	probeP50 time.Duration
	probeP99 time.Duration
	probes   int
	// probeErrors are the probe's puts that failed; they are not in the p50 and p99.
	probeErrors int
}

func TestManyLoadMeasurement(t *testing.T) {
	if os.Getenv("HOARDDB_MANY_MEASURE") == "" {
		t.Skip("set HOARDDB_MANY_MEASURE=1 to run the push many and put many measurement")
	}
	scale, depth := measureEnvInt("HOARDDB_MANY_SCALE", 1), measureEnvInt("HOARDDB_MANY_DEPTH", 10000)
	workers, reps := measureEnvInt("HOARDDB_MANY_WORKERS", 16), measureEnvInt("HOARDDB_MANY_REPS", 1)
	modes := []string{"single", "many"}
	if text := os.Getenv("HOARDDB_MANY_MODES"); text != "" {
		modes = nil
		for _, mode := range []string{"single", "many"} {
			if text == mode || text == "single,many" || text == "many,single" {
				modes = append(modes, mode)
			}
		}
	}
	accounts := 30 * scale
	for rep := 1; rep <= reps; rep++ {
		for _, mode := range modes {
			// A subtest per run: its server is stopped when it ends, so the next run has the machine, and the
			// profiling port, to itself.
			t.Run(fmt.Sprintf("%s-%d", mode, rep), func(t *testing.T) {
				result := measureOneLoad(t, mode, accounts, depth, workers)
				t.Logf("MEASURE mode=%s rep=%d accounts=%d depth=%d workers=%d seed_s=%.1f element_writes=%d requests=%d probe_n=%d probe_errors=%d probe_p50=%s probe_p99=%s",
					mode, rep, accounts, depth, workers, result.seconds, result.writes, result.requests, result.probes, result.probeErrors, result.probeP50, result.probeP99)
			})
		}
	}
}

// measureOneLoad starts a fresh server, creates the ledger and loads it in mode, verifies the totals and returns
// what it measured.
func measureOneLoad(t *testing.T, mode string, accounts, depth, workers int) measureResult {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Hour)
	defer cancel()
	server := servertest.Start(t, servertest.Options{Env: map[string]string{"HOARDDB_PPROF_ENABLED": "true"}})
	clients := make([]*ring.Client, 4)
	for i := range clients {
		client, err := ring.Dial(ctx, ring.Options{Addr: server.Address, User: server.User, Password: server.Password, Fingerprint: server.Fingerprint})
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = client.Close() }()
		clients[i] = client
	}
	if _, err := clients[0].CreateDatabase(ctx, "ledger", 0); err != nil {
		t.Fatal(err)
	}
	if _, err := clients[0].CreateBucket(ctx, "ledger", "Account", []ring.FieldDecl{{Name: "Name", Type: "string"}, {Name: "Expenses", Type: "btreeStore"},
		{Name: "Invoices", Type: "hashStore"}, {Name: "Probe", Type: "hashStore"}}); err != nil {
		t.Fatal(err)
	}

	var next, writes, requests atomic.Int64
	var active atomic.Value // the account id worker 0 is loading, which the probe writes to
	active.Store("a0")
	var probes []time.Duration
	var probeFailures int
	var probeMutex sync.Mutex
	stop := make(chan struct{})
	var probeDone sync.WaitGroup
	probeDone.Add(1)
	go func() {
		defer probeDone.Done()
		bucket := clients[0].Bucket("ledger", "Account")
		probeEvery := time.Duration(measureEnvInt("HOARDDB_MANY_PROBE_MS", 20)) * time.Millisecond
		for i := 0; ; i++ {
			select {
			case <-stop:
				return
			case <-time.After(probeEvery):
			}
			id := active.Load().(string)
			started := time.Now()
			if _, err := bucket.Put(ctx, id, "Probe", fmt.Sprintf("p%d", i), bson.D{{Key: "n", Value: int32(i)}}); err != nil {
				// The document may not be inserted yet. A failure is counted, not timed.
				probeMutex.Lock()
				probeFailures++
				probeMutex.Unlock()
				continue
			}
			probeMutex.Lock()
			probes = append(probes, time.Since(started))
			probeMutex.Unlock()
		}
	}()

	profileDone := make(chan struct{})
	go func() {
		defer close(profileDone)
		out := os.Getenv("HOARDDB_MANY_OUT")
		if out == "" {
			return
		}
		// A many load takes a few seconds, so the profile starts at once and covers the first of them.
		time.Sleep(500 * time.Millisecond)
		response, err := http.Get(fmt.Sprintf("http://127.0.0.1:6060/debug/pprof/profile?seconds=%d", measureEnvInt("HOARDDB_MANY_PROFILE_SECONDS", 3)))
		if err != nil {
			t.Logf("profile: %v", err)
			return
		}
		defer func() { _ = response.Body.Close() }()
		body, err := io.ReadAll(response.Body)
		if err != nil || len(body) == 0 {
			t.Logf("profile: %d bytes, %v", len(body), err)
			return
		}
		if err := os.WriteFile(filepath.Join(out, "server-cpu-"+mode+".pprof"), body, 0o644); err != nil {
			t.Logf("profile: %v", err)
		}
	}()

	started := time.Now()
	var group sync.WaitGroup
	failures := make(chan error, workers)
	for w := 0; w < workers; w++ {
		group.Add(1)
		go func(w int) {
			defer group.Done()
			client := clients[w%len(clients)]
			for {
				rank := int(next.Add(1)) - 1
				if rank >= accounts {
					return
				}
				if w == 0 {
					active.Store(fmt.Sprintf("a%d", rank))
				}
				if err := measureLoadAccount(ctx, client, mode, rank, depth, &writes, &requests); err != nil {
					failures <- fmt.Errorf("account a%d: %w", rank, err)
					return
				}
			}
		}(w)
	}
	group.Wait()
	elapsed := time.Since(started)
	close(stop)
	probeDone.Wait()
	<-profileDone
	select {
	case err := <-failures:
		t.Fatal(err)
	default:
	}

	// The totals: every account holds depth expenses whose amounts add up to what the generator computed.
	bucket := clients[0].Bucket("ledger", "Account")
	for rank := 0; rank < accounts; rank++ {
		id := fmt.Sprintf("a%d", rank)
		if count, err := bucket.StoreCount(ctx, id, "Expenses"); err != nil || count != int64(depth) {
			t.Fatalf("%s holds %d expenses, %v; want %d", id, count, err, depth)
		}
		if count, err := bucket.StoreCount(ctx, id, "Invoices"); err != nil || count != measureInvoices {
			t.Fatalf("%s holds %d invoices, %v; want %d", id, count, err, measureInvoices)
		}
		var total int64
		var after []byte
		for {
			page, err := bucket.StoreList(ctx, id, "Expenses", 1000, after)
			if err != nil {
				t.Fatal(err)
			}
			for _, element := range page.Elements {
				value, err := element.LookupErr("amount")
				if err != nil {
					t.Fatal(err)
				}
				amount, _ := value.AsInt64OK()
				total += amount
			}
			if !page.More {
				break
			}
			after = page.Cursor
		}
		if want := measureExpenseTotal(rank, depth); total != want {
			t.Fatalf("%s: the expenses add up to %d, want %d", id, total, want)
		}
	}

	probeMutex.Lock()
	defer probeMutex.Unlock()
	sort.Slice(probes, func(i, j int) bool { return probes[i] < probes[j] })
	result := measureResult{seconds: elapsed.Seconds(), writes: writes.Load(), requests: requests.Load(), probes: len(probes), probeErrors: probeFailures}
	if len(probes) > 0 {
		result.probeP50, result.probeP99 = probes[len(probes)/2], probes[len(probes)*99/100]
	}
	return result
}

// measureLoadAccount inserts one account and loads its expenses and invoices in mode.
func measureLoadAccount(ctx context.Context, client *ring.Client, mode string, rank, depth int, writes, requests *atomic.Int64) error {
	bucket := client.Bucket("ledger", "Account")
	id := fmt.Sprintf("a%d", rank)
	if _, err := bucket.Insert(ctx, id, ring.Doc{"Name": "account " + id}); err != nil {
		return err
	}
	requests.Add(1)
	expense := func(n int) (string, bson.D) {
		key, amount := measureExpense(rank, n)
		return key, bson.D{{Key: "amount", Value: amount}, {Key: "category", Value: "travel"}, {Key: "currency", Value: "EUR"}}
	}
	invoice := func(n int) (string, bson.D) {
		number := fmt.Sprintf("INV-%06d", rank*measureInvoices+n)
		return number, bson.D{{Key: "number", Value: number}, {Key: "amount", Value: int64(1000 + n)}, {Key: "customer", Value: "customer"}}
	}
	type store struct {
		field string
		count int
		build func(int) (string, bson.D)
	}
	for _, s := range []store{{"Expenses", depth, expense}, {"Invoices", measureInvoices, invoice}} {
		switch mode {
		case "many":
			for from := 0; from < s.count; from += measureManyChunk {
				to := min(from+measureManyChunk, s.count)
				entries := make([]ring.KeyedEntry, 0, to-from)
				for n := from; n < to; n++ {
					key, element := s.build(n)
					entries = append(entries, ring.KeyedEntry{Key: key, Element: element})
				}
				if _, err := bucket.PutMany(ctx, id, s.field, entries); err != nil {
					return err
				}
				requests.Add(1)
				writes.Add(int64(len(entries)))
			}
		default:
			for from := 0; from < s.count; from += measureBatchFrame {
				to := min(from+measureBatchFrame, s.count)
				batch := client.NewBatch()
				queued := bucket.In(batch)
				for n := from; n < to; n++ {
					key, element := s.build(n)
					if _, err := queued.Put(ctx, id, s.field, key, element); err != nil {
						return err
					}
				}
				result, err := batch.Send(ctx)
				if err != nil {
					return err
				}
				for i, answer := range result.Answers {
					if answer.Err != nil {
						return fmt.Errorf("put %d of the frame: %w", i, answer.Err)
					}
				}
				requests.Add(1)
				writes.Add(int64(to - from))
			}
		}
	}
	return nil
}
