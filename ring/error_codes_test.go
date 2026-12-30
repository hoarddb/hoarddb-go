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
	"errors"
	"go/ast"
	"go/parser"
	"go/token"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/hoarddb/hoarddb-bson/bson"

	ringwire "github.com/hoarddb/hoarddb-wire"

	"github.com/hoarddb/hoarddb-go/hoarddbwire"
)

// plainConstructors are the calls of errors.New and fmt.Errorf in this package that no typed error holds, by
// their text. A call directly inside unreadableReply, noAnswerError or notSentError is typed.
func plainConstructors(t *testing.T) map[string]string {
	t.Helper()
	files, err := filepath.Glob("*.go")
	if err != nil {
		t.Fatal(err)
	}
	found := map[string]string{}
	positions := token.NewFileSet()
	for _, path := range files {
		if strings.HasSuffix(path, "_test.go") {
			continue
		}
		parsed, err := parser.ParseFile(positions, path, nil, 0)
		if err != nil {
			t.Fatal(err)
		}
		typed := map[ast.Expr]bool{}
		ast.Inspect(parsed, func(node ast.Node) bool {
			switch node := node.(type) {
			case *ast.CompositeLit:
				name, isName := node.Type.(*ast.Ident)
				if isName && (name.Name == "unreadableReply" || name.Name == "noAnswerError" || name.Name == "notSentError") {
					for _, element := range node.Elts {
						if member, keyed := element.(*ast.KeyValueExpr); keyed {
							typed[member.Value] = true
						}
					}
				}
			case *ast.FuncDecl:
				if node.Name.Name == "refuse" || node.Name.Name == "unreadable" {
					return false // the constructors of the typed errors
				}
			case *ast.CallExpr:
				called, isSelector := node.Fun.(*ast.SelectorExpr)
				if !isSelector || typed[node] {
					return true
				}
				from, isName := called.X.(*ast.Ident)
				if !isName || (from.Name != "errors" || called.Sel.Name != "New") && (from.Name != "fmt" || called.Sel.Name != "Errorf") {
					return true
				}
				found[literalText(node.Args[0])] = positions.Position(node.Pos()).String()
			}
			return true
		})
	}
	return found
}

// literalText is the text of a string literal or of literals joined with +.
func literalText(expr ast.Expr) string {
	switch expr := expr.(type) {
	case *ast.BasicLit:
		if text, err := strconv.Unquote(expr.Value); err == nil {
			return text
		}
	case *ast.BinaryExpr:
		return literalText(expr.X) + literalText(expr.Y)
	}
	return ""
}

// The reasons an error of this package may have no code of its own.
const (
	addsPlace    = "says where; the error it wraps has the code"
	connection   = "the state of a connection or of the Client, not a refused request; a caller matches the error it wraps or IsUnknownOutcome"
	marker       = "a marker callers match with errors.Is"
	heldByCaller = "a frame that is no ring answer: replyPayload holds a write's in an unreadableReply, and a read's has no code, because the server gave none and nothing was changed"
	entropy      = "this host has no random bytes; nothing about the request is wrong"
)

// TestEveryPlainErrorIsListed: a program reads a code, never a sentence, so a refusal this package makes is an
// *Error (refuse), and an answer it cannot use is an unreadableReply (unreadable). A plain error is allowed only
// for the reasons above, and each one is listed here: a new errors.New or fmt.Errorf fails this test.
func TestEveryPlainErrorIsListed(t *testing.T) {
	found := plainConstructors(t)
	if len(found) < 20 {
		t.Fatalf("the scan found only %d constructors: it no longer reads the package", len(found))
	}
	for text, position := range found {
		reason, listed := plainErrors[text]
		if !listed {
			t.Errorf("%s: a plain error %q. Build it with refuse(code, ...) when the request is wrong, or unreadable(...) when the answer is", position, text)
		}
		if reason == addsPlace && !strings.Contains(text, "%w") {
			t.Errorf("%s: %q is listed as wrapping an error and wraps none", position, text)
		}
	}
	for text := range plainErrors {
		if _, used := found[text]; !used {
			t.Errorf("%q is listed and no code writes it: delete the row", text)
		}
	}
}

// plainErrors are the plain errors of this package by their text, each with the reason it needs no code.
var plainErrors = map[string]string{
	"ring: a frame was answered with refused operations": marker,
	"ring: not found":                                                  marker,
	"ring: the account's password changed":                             marker,
	"ring: the client is closed":                                       marker,
	"ring: the login waits":                                            marker,
	"ring: the login was rejected":                                     marker,
	"ring: the request was not sent":                                   marker,
	"ring: the server did not prove it holds the account's credential": marker,
	"ring: too many connections from this host":                        marker,
	"%w; dialling again to repeat the read: %w":                        connection,
	"ring: %s refused the login of user %q: %w":                        connection,
	"ring: %s refused this connection (%w): %s. %s":                    connection,
	"ring: %s revoked the login of this connection: %w":                connection,
	"ring: %s took no bytes for %s, so the connection was ended (a TLS connection cannot continue after a write that timed out). The server is overloaded or the network is stalled: send fewer requests at once, or raise Options.PoolSize": connection,
	"ring: building the TLS config for %s: %w":     connection,
	"ring: connecting to %s: %w. %s":               connection,
	"ring: decoding the login reply from %s: %w":   connection,
	"ring: encoding the %s frame of the login: %w": connection,
	"ring: logging in to %s as %q: %w":             connection,
	"ring: no connection to %s is up":              connection,
	"ring: no node of the cluster could be reached for %q in %s: %w. Check that the servers are running and that this host can reach the addresses they publish": connection,
	"ring: no node of the cluster could be reached for %s: %w. Check that the servers are running and that this host can reach the addresses they publish":       connection,
	"ring: reading the login reply from %s: %w%s":                  connection,
	"ring: sending the login to %s: %w":                            connection,
	"ring: setting the login deadline: %w":                         connection,
	"ring: setting the write deadline on the connection to %s: %w": connection,
	"ring: the connection to %s delivered nothing between a request and its deadline, so it was ended; the next request dials again": connection,
	"ring: the connection to %s ended and the call's deadline came before the next redial: %w":                                       connection,
	"ring: the connection to %s ended: %w":                                                        connection,
	"ring: the connection to %s was closed because member %s left the cluster":                    connection,
	"ring: the login to %s was cut off: %w":                                                       connection,
	"ring: the request was not sent: %w":                                                          connection,
	"ring: the request was not sent: this connection is being redialled or is waiting to be":      connection,
	"ring: this connection has not been dialled yet":                                              connection,
	"ring: writing to %s: %w":                                                                     connection,
	"ring: drawing a salt for the new credential: %w":                                             entropy,
	"ring: making the login's request id: %w":                                                     entropy,
	"ring: reading random bytes for request ids: %w":                                              entropy,
	"%s was answered with opcode %s, want RING_REPLY":                                             heldByCaller,
	"the server refused the request with an error frame of %d bytes that is not a ring error: %v": heldByCaller,
	"%s: %w":         addsPlace,
	"element %d: %w": addsPlace,
	"entry %d: %w":   addsPlace,
	"refreshing the header of %s after %s: %w":                                                         addsPlace,
	"refreshing the header of %s after SCHEMA_NOT_CURRENT: %w":                                         addsPlace,
	"refreshing the header of %s after a field did not match it: %w":                                   addsPlace,
	"ring: %d of the %d frames of the batch failed, and their operations carry the failure in Err: %w": addsPlace,
	"ring: %s of field %q of %q in bucket %s found nothing: %w":                                        addsPlace,
	"ring: %s of field %q of %q in bucket %s: %w":                                                      addsPlace,
	"ring: %s: %w": addsPlace,
	"ring: %w":     addsPlace,
	"ring: building operation %d of the batch for %s: %w":                               addsPlace,
	"ring: building the argument for %s of %q: %w":                                      addsPlace,
	"ring: encoding the batch: %w":                                                      addsPlace,
	"ring: encoding the count of %s: %w":                                                addsPlace,
	"ring: encoding the get-many frame: %w":                                             addsPlace,
	"ring: encoding the list of %s: %w":                                                 addsPlace,
	"ring: encoding the request for %s: %w":                                             addsPlace,
	"ring: encoding the topology request: %w":                                           addsPlace,
	"ring: encoding: %w":                                                                addsPlace,
	"ring: field %q of %q in bucket %s has no key %q. List the keys with StoreList: %w": addsPlace,
	"ring: field %q of %s: %w":                                                          addsPlace,
	"ring: guard field %q of %s: %w":                                                    addsPlace,
	"ring: key %d of the get-many (%q in %s): %w":                                       addsPlace,
	"ring: no document %q in bucket %s, or its expansion did not match the where. Insert it first, or list the ids with List: %w": addsPlace,
	"ring: no document %q in bucket %s. Insert it first, or list the ids with List: %w":                                           addsPlace,
	"ring: reading document %q of bucket %s: %w":                                                                                  addsPlace,
	"ring: reading key %q of field %q of %q in bucket %s: %w":                                                                     addsPlace,
	"topology: %w": addsPlace,
}

// TestARefusalOfThisClientHasACode: the calls of a program that asks for something wrong are refused before
// anything is sent, with the code the server gives for the same mistake.
func TestARefusalOfThisClientHasACode(t *testing.T) {
	var sent atomic.Int32
	client := guardClient(t, func(*fakeConn, hoarddbwire.Frame, ringwire.RingKeyedRequest) { sent.Add(1) })
	users, ctx := client.Bucket("db", "User"), testContext(t)
	update := func(change Update, options ...CallOption) error {
		_, err := users.Update(ctx, "ada", change, options...)
		return err
	}
	set := Update{Set: bson.D{{Key: "Name", Value: "Eve"}}}
	long := strings.Repeat("x", hoarddbwire.MaxRingIDBytes)
	_, insertLong := users.Insert(ctx, long, Doc{"Name": "Eve"})
	_, getLong := users.Get(ctx, long)
	_, putInDoc := users.Insert(ctx, "ada", Doc{"Purchases": 1})
	_, encoded := users.Insert(ctx, "ada", Doc{"Name": make(chan int)})
	_, put := users.PutMany(ctx, "ada", "Purchases", []KeyedEntry{{Key: "k", Element: bson.D{}}})
	_, scalar := users.Pop(ctx, "ada", "Name")
	_, peek := users.Peek(ctx, "ada", "Purchases", 0)
	for name, tc := range map[string]struct {
		err  error
		code ringwire.Code
	}{
		"set of an undeclared field":    {update(Update{Set: bson.D{{Key: "Nope", Value: 1}}}), ringwire.CodeFieldType},
		"rename to an undeclared field": {update(Update{Rename: bson.D{{Key: "Name", Value: "Nope"}}}), ringwire.CodeFieldType},
		"set of a store":                {update(Update{Set: bson.D{{Key: "Purchases", Value: 1}}}), ringwire.CodeFieldType},
		"a store in a Doc":              {putInDoc, ringwire.CodeFieldType},
		"a store verb on a scalar":      {scalar, ringwire.CodeFieldType},
		"put on a fifoStore":            {put, ringwire.CodeInvalidArgument},
		"a field in two operators":      {update(Update{Set: set.Set, Unset: []string{"Name"}}), ringwire.CodeInvalidArgument},
		"a guard that repeats a field":  {update(set, If(Guard{{Key: "Name", Value: "a"}, {Key: "Name", Value: "b"}})), ringwire.CodeInvalidArgument},
		"rename to a number":            {update(Update{Rename: bson.D{{Key: "Name", Value: 5}}}), ringwire.CodeInvalidArgument},
		"push with a modifier":          {update(Update{Push: bson.D{{Key: "Name", Value: bson.D{{Key: "$each", Value: bson.A{1}}}}}}), ringwire.CodeInvalidArgument},
		"an id over the cap, insert":    {insertLong, ringwire.CodeInvalidArgument},
		"an id over the cap, get":       {getLong, ringwire.CodeInvalidArgument},
		"a value BSON does not have":    {encoded, ringwire.CodeInvalidArgument},
		"a peek of no elements":         {peek, ringwire.CodeInvalidArgument},
	} {
		var refusal *Error
		if !errors.As(tc.err, &refusal) || refusal.Code != tc.code {
			t.Errorf("%s: %v, want an *Error with code %s", name, tc.err, tc.code)
		}
	}
	if !errors.Is(insertLong, hoarddbwire.ErrRingRequest) {
		t.Errorf("the refusal of a long id hides its cause: %v", insertLong)
	}
	if got := sent.Load(); got != 0 {
		t.Errorf("%d refused calls were sent", got)
	}
}

// TestAStoreOfAnotherTypeIsLearnedAgain: another client dropped the bucket and created it with another store
// type, so the cached type is no reason to refuse a call the server takes.
func TestAStoreOfAnotherTypeIsLearnedAgain(t *testing.T) {
	var recreated atomic.Bool
	server := startFakeServer(t, func(conn *fakeConn, frame hoarddbwire.Frame) {
		if frame.Op == hoarddbwire.OpRingKeyed {
			reply, err := ringwire.EncodeRingReply(ringwire.RingReply{WriteOutcome: "applied"})
			if err != nil {
				t.Error(err)
				return
			}
			conn.reply(frame, reply)
			return
		}
		request, err := ringwire.DecodeRingAdmin(frame.Payload)
		if err != nil {
			t.Error(err)
			return
		}
		described := ringwire.RingAdminReply{Cmd: request.Cmd, BucketID: 77, State: "active", DeclVersion: 1, SchemaVersionSeen: 1,
			Fields: []ringwire.RingAdminReplyField{{ID: 2, Name: "F", Type: "hashStore"}}}
		if recreated.Load() {
			described.BucketID, described.Fields[0].Type = 78, "fifoStore"
		}
		adminReplyFrame(t, conn, frame, described)
	})
	queue, ctx := dialNoResend(t, server).Bucket("db", "Q"), testContext(t)
	_, err := queue.Push(ctx, "q", "F", bson.D{{Key: "a", Value: 1}})
	var refusal *Error
	if !errors.As(err, &refusal) || refusal.Code != ringwire.CodeInvalidArgument {
		t.Fatalf("a push on a hashStore: %v, want INVALID_ARGUMENT", err)
	}
	recreated.Store(true)
	if written, err := queue.Push(ctx, "q", "F", bson.D{{Key: "a", Value: 1}}); err != nil || !written.Applied() {
		t.Fatalf("a push after the field became a fifoStore: %+v, %v; want it applied", written, err)
	}
}
