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

// Package ring is the Go client for a hoardDB ring cluster: the TLS connection, AUTH, and the
// RING_ADMIN, RING_KEYED, RING_BATCH, RING_GET_MANY, RING_LIST, RING_COUNT and RING_TOPOLOGY
// requests.
//
// A bucket holds documents (entities), and a document carries its own stores. Everything
// keyed is a method of a [Bucket]:
//
//	client, err := ring.Dial(ctx, ring.Options{
//		Addr: "127.0.0.1:7433", User: "admin", Password: pw, Insecure: true, // local development only
//	})
//	if err != nil { ... }
//	defer client.Close()
//
//	_, err = client.CreateDatabase(ctx, "app", 0)
//	_, err = client.CreateBucket(ctx, "app", "User", []ring.FieldDecl{
//		{Name: "Name", Type: "string"}, {Name: "Purchases", Type: "fifoStore"},
//	})
//	users := client.Bucket("app", "User")
//	_, err = users.Insert(ctx, "ada", ring.Doc{"Name": "Ada"})
//	_, err = users.Push(ctx, "ada", "Purchases", bson.D{{Key: "item", Value: "coffee"}})
//	doc, err := users.Get(ctx, "ada")
//
// A Client is safe for concurrent use, so share one Client across goroutines. It keeps a small
// pool of connections to each member it talks to ([Options.PoolSize], 8 by default), opened as
// they are needed: one at Dial, another only while every open one has a request waiting. A
// server admits 64 connections per source address by default (HOARDDB_TCP_MAX_CONNS_PER_IP), so
// eight Clients at the default on one host can fill it; at that limit a Client keeps working on
// the connections it has, and a call fails with an error wrapping [ErrTooManyConnections] only
// when it has none. When a connection ends, the calls in flight on it fail and the next call
// dials again with the same Options (a connection the server never answered on waits 10 ms
// doubling to 1 s first; a login the server rejects on a redial is final; Close stops
// redialling). A caller's deadline never ends a connection, and a call can return up to one
// second after its deadline when the server has stopped reading. Requests are matched
// to replies by id: every request carries a 16-byte request id and its reply is matched by that id, so
// replies may arrive in any order. A retry of a write passes the same id with
// [WithRequestID], which makes the owner answer from its dedupe window instead of applying
// the write twice.
//
// A keyed request goes to the node that owns its document. The Client learns the cluster's
// layout from the node it was dialled at, the first time it routes, and keeps it current with
// one background goroutine (a topology request every two minutes, a dial every five seconds per
// node it could not reach; Close stops it). A [Client.GetMany] of 2 keys or more is sent as one
// frame per owner; a lone call ([Bucket.Get], [Bucket.Insert] and the rest) goes to the owner, to
// the next node of the copy set when the owner cannot be reached, and to the dialled node
// otherwise. The server stays the authority: a node that is not the owner forwards or refuses.
// Each member has its own certificate, so routing to the others needs their fingerprints in
// [Options.Fingerprints]. Admin calls, describes, lists, counts and batches go to the dialled
// node.
//
// The driver sends a lone keyed call again by itself in four cases, always under the call's
// one request id: the request was never sent (read or write); the connection ended after a read
// was sent, once; the connection ended after a write was sent, once and at once, to the same
// node (the owner remembers the last 8,192 request ids per slot and database, so the write is
// applied at most once), while the call's deadline has not passed; and the server refused it
// NO_QUORUM, LEASE_LAPSED, DECL_UNAVAILABLE or UNAVAILABLE. The first three of those refusals are
// decided at admission, so a read and any write are sent again after them (a write that would
// apply again, once). UNAVAILABLE carries no such promise on the ring -- the server also answers
// it for a write that is already applied -- so only a read, and a write the owner dedupes under
// the same request id (an insert, an upsert, a delete, an ack, a release, an extend, a store put,
// an update of set/unset/rename), is sent again after it, until the deadline; a push, pop, take,
// claim or increment is not. The window that makes that resend safe is the last 8,192 applied
// records per slot and database, so a busy pair can outrun it. A write whose resend is lost too, a
// batch whose connection ended, and a write that ends on an answered UNAVAILABLE are never sent
// again: the last comes back declared unknown ([IsUnknownOutcome]), naming the request id to retry
// with, while a read that ends on UNAVAILABLE is the node's plain refusal.
// [Options.NoResend] turns every second send off.
//
// The same four refusals send an admin read (a describe, a show, [Client.SeedingStatus],
// [Client.ShowUsers], [Client.DescribeUser]), [Client.CreateDatabase], [Client.CreateBucket], a
// [Bucket.List] and a [Bucket.Count] again until the call's deadline. Every other admin call, and a
// batch, is not sent again after one of them: the refusal comes back. An admin write or a batch
// whose send ends on UNAVAILABLE comes back declared unknown ([IsUnknownOutcome]), because the
// server's UNAVAILABLE does not say whether it was applied. [Options.OnRetry], when set,
// is called as each wait begins, with the code, the number of refused sends, the elapsed time and
// the limit.
//
// The header of a keyed request (bucket id, declaration version, schema version seen) is
// learned from the RING_ADMIN reply and cached per bucket. A SCHEMA_NOT_CURRENT refusal
// refreshes the cached header and sends the request once more under the same request id,
// unless [Options.NoResend] is set: then one frame is sent and the refusal comes back as it
// is.
//
// The request and reply codecs are the module github.com/hoarddb/hoarddb-wire, which the
// server uses too, so the two cannot disagree on a byte. Documents and values are
// github.com/hoarddb/hoarddb-bson types. The package imports nothing from the server.
package ring
