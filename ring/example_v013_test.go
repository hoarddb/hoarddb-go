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

package ring_test

import (
	"context"
	"errors"
	"fmt"
	"log"
	"sync"

	"github.com/hoarddb/hoarddb-bson/bson"

	"github.com/hoarddb/hoarddb-go/ring"
)

// ExampleOptions_poolSize keeps every request of one Client on one connection per member, in the
// order it was sent, and serves four goroutines from that one Client. Share a Client: the pool is
// per member, and eight Clients at the default on one host fill a server that admits 64
// connections per source address. Options.PoolSize 1 is for a caller that depends on the order of
// its requests, or that shares a host with many other Clients. It needs a server holding
//
//	create bucket User in app { Name string }
//
// so it is compiled by go test and not run.
func ExampleOptions_poolSize() {
	ctx := context.Background()
	client, err := ring.Dial(ctx, ring.Options{
		Addr: "localhost:7433", User: "admin", Password: "the admin password", Insecure: true, // local development only
		PoolSize: 1, // one connection per member: requests keep the order they were sent in
	})
	if err != nil {
		log.Fatal(err)
	}
	defer func() {
		if err := client.Close(); err != nil {
			log.Printf("closing the client: %v", err)
		}
	}()

	users := client.Bucket("app", "User") // safe for concurrent use, as the Client is
	var readers sync.WaitGroup
	for i := 0; i < 4; i++ {
		readers.Add(1)
		go func(id string) {
			defer readers.Done()
			doc, err := users.Get(ctx, id)
			if err != nil {
				log.Printf("reading %s: %v", id, err)
				return
			}
			fmt.Println(id, doc.Lookup("Name").StringValue())
		}(fmt.Sprintf("u%d", i))
	}
	readers.Wait()
}

// ExampleOptions_onRetry says on screen what a call is waiting for. A call the driver sends again
// by itself after NO_QUORUM, LEASE_LAPSED, DECL_UNAVAILABLE or UNAVAILABLE is otherwise silent for up to
// RequestTimeout, so a front end turns Options.OnRetry into a "waiting for the cluster" line. It
// may run from several calls at once, and its time counts against each call's deadline. It needs
// a server holding
//
//	create bucket User in app { Name string }
//
// so it is compiled by go test and not run.
func ExampleOptions_onRetry() {
	ctx := context.Background()
	client, err := ring.Dial(ctx, ring.Options{
		Addr: "localhost:7433", User: "admin", Password: "the admin password", Insecure: true, // local development only
		OnRetry: func(notice ring.RetryNotice) {
			// Comes from every waiting goroutine, at most every five seconds per call.
			fmt.Printf("waiting for the cluster: %s, attempt %d, %.0fs of %.0fs\n",
				notice.Code, notice.Attempt, notice.Elapsed.Seconds(), notice.Limit.Seconds())
		},
	})
	if err != nil {
		log.Fatal(err)
	}
	defer func() {
		if err := client.Close(); err != nil {
			log.Printf("closing the client: %v", err)
		}
	}()

	users := client.Bucket("app", "User")
	total, err := users.Count(ctx, nil) // a Count is one of the calls the driver sends again
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println(total, "users")
}

// ExampleClient_Topology reads the cluster view the driver routes with: the ranked members and the
// address each one serves drivers on (Owner routing uses that address, not the internode one). A
// member with an empty Addr publishes no driver address and is never a target. Pass the view you
// hold back to learn whether it moved, instead of fetching all of it again. It is compiled by go
// test and not run.
func ExampleClient_Topology() {
	ctx := context.Background()
	client, err := ring.Dial(ctx, ring.Options{
		Addr: "localhost:7433", User: "admin", Password: "the admin password", Insecure: true, // local development only
	})
	if err != nil {
		log.Fatal(err)
	}
	defer func() {
		if err := client.Close(); err != nil {
			log.Printf("closing the client: %v", err)
		}
	}()

	topology, err := client.Topology(ctx, nil) // nil: the whole view
	if err != nil {
		log.Fatal(err)
	}
	for _, member := range topology.Members { // sorted by id; Topology.Owner names the owner of a slot
		if member.Addr == "" {
			continue // it holds documents but serves no driver
		}
		fmt.Println(member.ID, "at", member.Addr, "is", member.State)
	}

	// The next call sends the numbers alone; the same view comes back while it is current.
	current, err := client.Topology(ctx, topology)
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println("epoch", current.Epoch, "of", topology.Epoch)
}

// ExampleStore_PushMany appends a thousand elements of one user's own fifoStore in one write: all
// of them or none, so a reader never sees half a batch. A call takes 1 to 1000 elements and at most
// 1 MiB; a longer list is several calls, and a refused call names the failing element by its index
// and has written nothing. It needs a server holding
//
//	create bucket User in app { Name string, Purchases fifoStore }
//
// so it is compiled by go test and not run.
func ExampleStore_PushMany() {
	ctx := context.Background()
	client, err := ring.Dial(ctx, ring.Options{
		Addr: "localhost:7433", User: "admin", Password: "the admin password", Insecure: true, // local development only
	})
	if err != nil {
		log.Fatal(err)
	}
	defer func() {
		if err := client.Close(); err != nil {
			log.Printf("closing the client: %v", err)
		}
	}()

	purchases := client.Bucket("app", "User").Entity("ada") // a store belongs to its document
	if _, err := purchases.Upsert(ctx, ring.Doc{"Name": "Ada"}); err != nil {
		log.Fatal(err)
	}
	elements := make([]any, 0, 1000)
	for i := 0; i < 1000; i++ {
		elements = append(elements, bson.D{
			{Key: "sku", Value: fmt.Sprintf("sku-%04d", i)},
			{Key: "cents", Value: int64(1250)},
		})
	}
	result, err := purchases.Store("Purchases").PushMany(ctx, elements)
	if err != nil {
		log.Fatal(err) // nothing was written
	}
	fmt.Println(result.Outcome, "in", result.Copies, "copies")

	waiting, err := purchases.Store("Purchases").Count(ctx)
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println(waiting, "purchases waiting")
}

// ExampleStore_PutMany writes a thousand keys of one user's own hashStore in one write: all of them
// or none, and a key named twice in one list is refused by the owner rather than resolved
// last-wins. Each put replaces an element that already has the key. It needs a server holding
//
//	create bucket User in app { Name string, Friends hashStore }
//
// so it is compiled by go test and not run.
func ExampleStore_PutMany() {
	ctx := context.Background()
	client, err := ring.Dial(ctx, ring.Options{
		Addr: "localhost:7433", User: "admin", Password: "the admin password", Insecure: true, // local development only
	})
	if err != nil {
		log.Fatal(err)
	}
	defer func() {
		if err := client.Close(); err != nil {
			log.Printf("closing the client: %v", err)
		}
	}()

	friends := client.Bucket("app", "User").Entity("ada") // a store belongs to its document
	if _, err := friends.Upsert(ctx, ring.Doc{"Name": "Ada"}); err != nil {
		log.Fatal(err)
	}
	entries := make([]ring.KeyedEntry, 0, 1000)
	for i := 0; i < 1000; i++ {
		entries = append(entries, ring.KeyedEntry{
			Key:     fmt.Sprintf("friend-%04d", i),
			Element: bson.D{{Key: "since", Value: int64(2020)}},
		})
	}
	result, err := friends.Store("Friends").PutMany(ctx, entries)
	if err != nil {
		log.Fatal(err) // nothing was written
	}
	fmt.Println(result.Outcome, "in", result.Copies, "copies")
}

// ExampleClient_NewBatch writes three operations on two buckets as one request (a batch of more
// than 255 operations per node is cut into frames of 255 by Send), then reads one answer per
// operation in the order they were queued. A batch is not a transaction: a refused operation does
// not stop the others, and an answer for one operation is that operation's own. Sending the same
// Batch again reuses its request id, so the operations that were applied answer Deduped and the
// rest run. It needs a server holding
//
//	create bucket User in app { Name string, Purchases fifoStore, Friends hashStore }
//	create bucket Order in app { Total int }
//
// so it is compiled by go test and not run.
func ExampleClient_NewBatch() {
	ctx := context.Background()
	client, err := ring.Dial(ctx, ring.Options{
		Addr: "localhost:7433", User: "admin", Password: "the admin password", Insecure: true, // local development only
	})
	if err != nil {
		log.Fatal(err)
	}
	defer func() {
		if err := client.Close(); err != nil {
			log.Printf("closing the client: %v", err)
		}
	}()

	ada := client.Bucket("app", "User").Entity("ada")
	if _, err := ada.Upsert(ctx, ring.Doc{"Name": "Ada"}); err != nil { // outside the batch: the store writes below belong to this document
		log.Fatal(err)
	}

	batch := client.NewBatch()                        // not safe for concurrent use
	users := client.Bucket("app", "User").In(batch)   // its writes queue on the batch; its reads are refused
	orders := client.Bucket("app", "Order").In(batch) // one batch may touch any buckets
	if _, err := users.Push(ctx, "ada", "Purchases", bson.D{{Key: "sku", Value: "book"}}); err != nil {
		log.Fatal(err) // refused while queuing: nothing has been sent yet
	}
	if _, err := users.Put(ctx, "ada", "Friends", "grace", bson.D{{Key: "since", Value: int64(2019)}}); err != nil {
		log.Fatal(err)
	}
	if _, err := orders.Upsert(ctx, "o1", ring.Doc{"Total": int64(1250)}); err != nil {
		log.Fatal(err)
	}

	result, err := batch.Send(ctx) // one frame for the whole batch
	if err != nil {
		log.Fatal(err) // the whole request was refused; the answers, if any, are in result
	}
	fmt.Println(result.Outcome) // ok, or partial when any operation was refused
	for i, answer := range result.Answers {
		if answer.Err != nil {
			fmt.Println(i, "was refused:", answer.Err)
			continue
		}
		fmt.Println(i, answer.Write.Outcome, "in", answer.Write.Copies, "copies")
	}
}

// ExampleClient_AlterDatabase raises a database's replication factor and reads how the copies
// are coming along. The server owns the rules (a factor is only raised, it needs enough ranked
// members, the session needs the cluster-manager role) and names the one a request breaks. The
// call is sent once: a retry after a lost reply is a new proposal. It needs a server holding
//
//	create database analytics
//
// so it is compiled by go test and not run.
func ExampleClient_AlterDatabase() {
	ctx := context.Background()
	client, err := ring.Dial(ctx, ring.Options{
		Addr: "localhost:7433", User: "admin", Password: "the admin password", Insecure: true, // local development only
	})
	if err != nil {
		log.Fatal(err)
	}
	defer func() {
		if err := client.Close(); err != nil {
			log.Printf("closing the client: %v", err)
		}
	}()

	altered, err := client.AlterDatabase(ctx, "analytics", 3) // only up
	if err != nil {
		log.Fatal(err) // the refusal names the rule, e.g. too few ranked members
	}
	fmt.Printf("database %d: replication factor %d -> %d, %d of %d copies ready\n",
		altered.ID, altered.WasRF, altered.RF, altered.CopiesReady, altered.CopiesTotal)
}

// ExampleWithRequestID retries a write whose outcome is unknown under the id it was first sent
// with. A deadline that passes, or a connection that drops, before the owner answers leaves the
// error saying the write "may or may not have applied it"; the owner remembers the last 8,192
// request ids per slot and answers a repeat under the same id from that record, so asking again
// with WithRequestID(Client.NextRequestID's value) cannot apply the write twice. A *ring.Error is
// a decision and is not retried. It needs a server holding
//
//	create bucket User in app { Name string }
//
// so it is compiled by go test and not run.
func ExampleWithRequestID() {
	ctx := context.Background()
	client, err := ring.Dial(ctx, ring.Options{
		Addr: "localhost:7433", User: "admin", Password: "the admin password", Insecure: true, // local development only
	})
	if err != nil {
		log.Fatal(err)
	}
	defer func() {
		if err := client.Close(); err != nil {
			log.Printf("closing the client: %v", err)
		}
	}()

	users := client.Bucket("app", "User")
	id := client.NextRequestID() // the id belongs to this write, for as long as it is retried
	insert := func() (ring.WriteResult, error) {
		return users.Insert(ctx, "ada", ring.Doc{"Name": "Ada"}, ring.WithRequestID(id))
	}

	written, err := insert()
	if err != nil {
		var refusal *ring.Error
		if !errors.As(err, &refusal) { // no decision came back: the owner may have applied it
			written, err = insert() // same id: answered from the dedupe window instead of written again
		}
	}
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println(written.Outcome, "deduped:", written.Deduped)
}

// ExampleStore_IncAfter adds to a counter and reads it back in the same write, so two callers
// never lose an add and the caller needs no second read. The amounts are int, int32, int64 or
// float64 and map dotted paths of at most three levels; keep money in integer minor units. It
// needs a server holding
//
//	create bucket User in app { Name string, Counters hashStore }
//
// so it is compiled by go test and not run.
func ExampleStore_IncAfter() {
	ctx := context.Background()
	client, err := ring.Dial(ctx, ring.Options{
		Addr: "localhost:7433", User: "admin", Password: "the admin password", Insecure: true, // local development only
	})
	if err != nil {
		log.Fatal(err)
	}
	defer func() {
		if err := client.Close(); err != nil {
			log.Printf("closing the client: %v", err)
		}
	}()

	visits := client.Bucket("app", "User").Entity("ada") // a store belongs to its document
	if _, err := visits.Upsert(ctx, ring.Doc{"Name": "Ada"}); err != nil {
		log.Fatal(err)
	}
	counter, written, err := visits.Store("Counters").IncAfter(ctx, "visits", map[string]any{"count": int64(1)})
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println("visits:", counter.Lookup("count").Int64(), "in", written.Copies, "copies")
}

// ExampleErrTooManyConnections tells the one refusal a host runs into from sharing a server with
// many Clients apart from a real failure: the server admits 64 connections per source address by
// default (HOARDDB_TCP_MAX_CONNS_PER_IP), and Dial, or a call that redials, fails with an error
// wrapping ErrTooManyConnections. Lower Options.PoolSize, share one Client, or raise the server's
// limit. It is compiled by go test and not run.
func ExampleErrTooManyConnections() {
	ctx := context.Background()
	client, err := ring.Dial(ctx, ring.Options{
		Addr: "localhost:7433", User: "admin", Password: "the admin password", Insecure: true, // local development only
	})
	if err != nil {
		if errors.Is(err, ring.ErrTooManyConnections) {
			fmt.Println("this host holds as many connections as the server admits: lower Options.PoolSize, share one Client, or raise HOARDDB_TCP_MAX_CONNS_PER_IP")
			return
		}
		log.Fatal(err)
	}
	defer func() {
		if err := client.Close(); err != nil {
			log.Printf("closing the client: %v", err)
		}
	}()
}
