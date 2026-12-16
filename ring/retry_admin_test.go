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
	"sync"
	"sync/atomic"
	"testing"
	"time"

	ringwire "github.com/hoarddb/hoarddb-wire"

	"github.com/hoarddb/hoarddb-go/hoarddbwire"
)

// refusingServer is a fake node that refuses the first refusals RING_ADMIN, RING_LIST and
// RING_COUNT frames with code and answers each later one, recording the command and the request
// id of every frame it saw.
type refusingServer struct {
	lock     sync.Mutex
	cmds     []string
	ids      [][16]byte
	code     ringwire.Code
	refusals int
	server   *fakeServer
}

const refusalText = "the lease round ran late; retry in a moment"

// wantNodeRefusal checks that err is the refusal of a refusingServer with code, as it came.
func wantNodeRefusal(t *testing.T, err error, code ringwire.Code) {
	t.Helper()
	var refusal *Error
	if !errors.As(err, &refusal) || refusal.Code != code || refusal.Message != refusalText {
		t.Fatalf("the call returned %v, want the %s refusal with the server's text", err, code)
	}
}

func startRefusingServer(t *testing.T, code ringwire.Code, refusals int) *refusingServer {
	t.Helper()
	node := &refusingServer{code: code, refusals: refusals}
	node.server = startFakeServer(t, func(conn *fakeConn, frame hoarddbwire.Frame) {
		cmd := frame.Op.String()
		var request ringwire.RingAdminRequest
		if frame.Op == hoarddbwire.OpRingAdmin {
			var err error
			if request, err = ringwire.DecodeRingAdmin(frame.Payload); err != nil {
				t.Error(err)
				return
			}
			cmd = request.Cmd
		}
		node.lock.Lock()
		node.cmds = append(node.cmds, cmd)
		node.ids = append(node.ids, frame.ID)
		refuse := len(node.ids) <= node.refusals
		node.lock.Unlock()
		if refuse {
			conn.refuse(frame, node.code, refusalText)
			return
		}
		node.answer(t, conn, frame, request)
	})
	return node
}

// answer is the success reply of the three opcodes the tests send.
func (node *refusingServer) answer(t *testing.T, conn *fakeConn, frame hoarddbwire.Frame, request ringwire.RingAdminRequest) {
	t.Helper()
	switch frame.Op {
	case hoarddbwire.OpRingList:
		payload, err := ringwire.EncodeRingReply(ringwire.RingReply{})
		if err != nil {
			t.Error(err)
			return
		}
		conn.reply(frame, payload)
	case hoarddbwire.OpRingCount:
		count := int64(3)
		payload, err := ringwire.EncodeRingReply(ringwire.RingReply{Count: &count})
		if err != nil {
			t.Error(err)
			return
		}
		conn.reply(frame, payload)
	default:
		reply := ringwire.RingAdminReply{Cmd: request.Cmd}
		switch request.Cmd {
		case ringwire.AdminCreateDatabase:
			reply.DatabaseID, reply.RF, reply.Storage = 5, 1, "disk"
		case ringwire.AdminCreateBucket, ringwire.AdminDescribeBucket:
			reply.BucketID, reply.State, reply.DeclVersion, reply.Fields = 77, "active", 1, userFields()
		case ringwire.AdminShowDatabases:
			reply.Databases = []ringwire.RingAdminDatabase{{Name: "app", DatabaseID: 5, RF: 1}}
		case ringwire.AdminShowBuckets:
			reply.Buckets = []ringwire.RingAdminListed{{Name: "User", BucketID: 77, State: "active"}}
		case ringwire.AdminDescribeDatabase:
			reply.Name, reply.DatabaseID, reply.RF, reply.Storage, reply.Buckets = request.Database, 5, 1, "disk", []ringwire.RingAdminListed{}
		}
		adminReplyFrame(t, conn, frame, reply)
	}
}

func (node *refusingServer) sent() ([]string, [][16]byte) {
	node.lock.Lock()
	defer node.lock.Unlock()
	return append([]string(nil), node.cmds...), append([][16]byte(nil), node.ids...)
}

// dial connects a Client of one connection with no wait between sends, after adjust changed
// its options.
func (node *refusingServer) dial(t *testing.T, adjust func(opts *Options)) *Client {
	t.Helper()
	opts := node.server.options()
	if adjust != nil {
		adjust(&opts)
	}
	client := dialWith(t, opts)
	client.retryWait = func(int) time.Duration { return 0 }
	return client
}

// TestAnAdminCallIsSentAgainOnTheRefusalsThatPassByThemselves: the catalog reads and the two
// creates the server documents as safe to repeat are sent again under their one request id until
// they are answered, as lone keyed calls are.
func TestAnAdminCallIsSentAgainOnTheRefusalsThatPassByThemselves(t *testing.T) {
	user := []FieldDecl{{Name: "Name", Type: "string"}}
	calls := []struct {
		name string
		cmd  string
		send func(ctx context.Context, client *Client) error
	}{
		{"create database", ringwire.AdminCreateDatabase, func(ctx context.Context, c *Client) error { _, err := c.CreateDatabase(ctx, "app", 0); return err }},
		{"create bucket", ringwire.AdminCreateBucket, func(ctx context.Context, c *Client) error {
			_, err := c.CreateBucket(ctx, "app", "User", user)
			return err
		}},
		{"show databases", ringwire.AdminShowDatabases, func(ctx context.Context, c *Client) error { _, err := c.ShowDatabases(ctx, PageRequest{}); return err }},
		{"describe database", ringwire.AdminDescribeDatabase, func(ctx context.Context, c *Client) error {
			_, err := c.DescribeDatabase(ctx, "app", PageRequest{Limit: 1})
			return err
		}},
		{"show buckets", ringwire.AdminShowBuckets, func(ctx context.Context, c *Client) error {
			_, err := c.ShowBuckets(ctx, "app", PageRequest{})
			return err
		}},
		{"describe bucket", ringwire.AdminDescribeBucket, func(ctx context.Context, c *Client) error { _, err := c.DescribeBucket(ctx, "app", "User"); return err }},
	}
	for _, code := range []ringwire.Code{ringwire.CodeNoQuorum, ringwire.CodeLeaseLapsed, ringwire.CodeDeclUnavailable, ringwire.CodeUnavailable} {
		for _, row := range calls {
			t.Run(row.name+" refused "+code.String(), func(t *testing.T) {
				const refusals = 2
				node := startRefusingServer(t, code, refusals)
				if err := row.send(testContext(t), node.dial(t, nil)); err != nil {
					t.Fatalf("refused %d times and then answered, the call failed: %v", refusals, err)
				}
				cmds, ids := node.sent()
				if len(ids) != refusals+1 {
					t.Fatalf("%d sends of %v, want %d: every refusal sent again", len(ids), cmds, refusals+1)
				}
				oneID(t, ids)
			})
		}
	}
}

// TestAListAndACountAreSentAgainOnNoQuorum: a list page and a count are reads, so they wait out
// the refusals like a lone read.
func TestAListAndACountAreSentAgainOnNoQuorum(t *testing.T) {
	calls := map[string]func(ctx context.Context, bucket *Bucket) error{
		"list":  func(ctx context.Context, b *Bucket) error { _, err := b.List(ctx, nil, PageRequest{}); return err },
		"count": func(ctx context.Context, b *Bucket) error { _, err := b.Count(ctx, nil); return err },
	}
	for name, call := range calls {
		t.Run(name, func(t *testing.T) {
			node := startRefusingServer(t, ringwire.CodeNoQuorum, 2)
			if err := call(testContext(t), node.dial(t, nil).Bucket("app", "User")); err != nil {
				t.Fatalf("refused twice and then answered, the %s failed: %v", name, err)
			}
			cmds, ids := node.sent()
			if len(ids) != 3 {
				t.Fatalf("%d sends of %v, want 3", len(ids), cmds)
			}
			oneID(t, ids)
		})
	}
}

// TestAnAdminChangeIsNotSentAgainOnItsOwn: a call that changes the cluster, an account or a
// declaration is not on the repeat table (the server's own ring client's table,
// limited to requests safe to repeat), so the first refusal is the caller's and one frame goes out.
func TestAnAdminChangeIsNotSentAgainOnItsOwn(t *testing.T) {
	calls := map[string]func(ctx context.Context, c *Client) error{
		"alter bucket": func(ctx context.Context, c *Client) error {
			_, err := c.AlterBucket(ctx, "app", "User", AlterChange{Drop: []string{"Name"}})
			return err
		},
		"drop bucket":    func(ctx context.Context, c *Client) error { return c.DropBucket(ctx, "app", "User", "User") },
		"alter database": func(ctx context.Context, c *Client) error { _, err := c.AlterDatabase(ctx, "app", 2); return err },
		"join": func(ctx context.Context, c *Client) error {
			_, err := c.Join(ctx, "node-d", "node-d.internal:7001", false)
			return err
		},
		"replace node": func(ctx context.Context, c *Client) error {
			_, err := c.ReplaceNode(ctx, "node-b", "node-b.internal:7001")
			return err
		},
		"seeding retry": func(ctx context.Context, c *Client) error { return c.SeedingRetry(ctx, "app", 3) },
		"create user": func(ctx context.Context, c *Client) error {
			_, err := c.CreateUser(ctx, "ada", "a-long-enough-password", nil, 0)
			return err
		},
	}
	for name, call := range calls {
		t.Run(name, func(t *testing.T) {
			node := startRefusingServer(t, ringwire.CodeNoQuorum, 100)
			err := call(testContext(t), node.dial(t, nil))
			wantNodeRefusal(t, err, ringwire.CodeNoQuorum)
			if cmds, _ := node.sent(); len(cmds) != 1 {
				t.Fatalf("sent %v, want one send", cmds)
			}
		})
	}
}

// TestAnotherRefusalOfAnAdminReadIsNeverSentAgain: only the four refusals that pass by
// themselves are waited out.
func TestAnotherRefusalOfAnAdminReadIsNeverSentAgain(t *testing.T) {
	for _, code := range []ringwire.Code{ringwire.CodeOwnerDown, ringwire.CodeNotOwner, ringwire.CodeStaleEpoch, ringwire.CodeNotFound, ringwire.CodeInvalidArgument} {
		t.Run(code.String(), func(t *testing.T) {
			node := startRefusingServer(t, code, 100)
			_, err := node.dial(t, nil).ShowDatabases(testContext(t), PageRequest{})
			wantNodeRefusal(t, err, code)
			if cmds, _ := node.sent(); len(cmds) != 1 {
				t.Fatalf("sent %v, want one send", cmds)
			}
		})
	}
}

// TestAPermanentRefusalOfAnAdminReadIsReturnedUnchangedAtTheDeadline: the waiting ends at the
// request timeout, and the caller gets the node's own refusal, not a bare timeout.
func TestAPermanentRefusalOfAnAdminReadIsReturnedUnchangedAtTheDeadline(t *testing.T) {
	node := startRefusingServer(t, ringwire.CodeNoQuorum, 1_000_000)
	client := node.dial(t, func(opts *Options) { opts.RequestTimeout = 600 * time.Millisecond })
	client.retryWait = func(int) time.Duration { return 50 * time.Millisecond }
	started := time.Now()
	// No deadline on the context, so Options.RequestTimeout is the bound.
	_, err := client.ShowDatabases(context.Background(), PageRequest{})
	wantNodeRefusal(t, err, ringwire.CodeNoQuorum)
	if errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("the call returned %v, want the node's refusal and not the context's error", err)
	}
	if elapsed := time.Since(started); elapsed < 500*time.Millisecond || elapsed > 3*time.Second {
		t.Fatalf("the call returned after %v, want about the 600 ms request timeout", elapsed)
	}
	if cmds, _ := node.sent(); len(cmds) < 3 || len(cmds) > 20 {
		t.Fatalf("%d sends in 600 ms with a 50 ms wait, want a few", len(cmds))
	}
}

// TestNoResendNeverSendsARefusedAdminOrListCallAgain: with Options.NoResend a request frame goes
// out at most once, so the refusal is the answer.
func TestNoResendNeverSendsARefusedAdminOrListCallAgain(t *testing.T) {
	node := startRefusingServer(t, ringwire.CodeNoQuorum, 100)
	client := node.dial(t, func(opts *Options) { opts.NoResend = true })
	_, err := client.ShowDatabases(testContext(t), PageRequest{})
	wantNodeRefusal(t, err, ringwire.CodeNoQuorum)
	_, err = client.Bucket("app", "User").Count(testContext(t), nil)
	wantNodeRefusal(t, err, ringwire.CodeNoQuorum)
	if cmds, _ := node.sent(); len(cmds) != 2 {
		t.Fatalf("sent %v, want one frame per call", cmds)
	}
}

// TestAnAdminCallLostAfterARefusalIsNotSentAgain: a connection that ends after a send is not a
// refusal, and a repeat never follows it: the first refusal is waited out, the second send is
// lost, and the call returns that failure after two frames, not three.
func TestAnAdminCallLostAfterARefusalIsNotSentAgain(t *testing.T) {
	var seen atomic.Int32
	server := startFakeServer(t, func(conn *fakeConn, frame hoarddbwire.Frame) {
		if seen.Add(1) == 1 {
			conn.refuse(frame, ringwire.CodeNoQuorum, refusalText)
			return
		}
		_ = conn.raw.Close()
	})
	client := dialWith(t, server.options())
	client.retryWait = func(int) time.Duration { return 0 }
	_, err := client.CreateDatabase(testContext(t), "app", 0)
	if err == nil {
		t.Fatal("the call succeeded against a connection that was closed")
	}
	var refusal *Error
	if errors.As(err, &refusal) {
		t.Fatalf("the call returned the refusal %v, want the failure of the lost send", err)
	}
	if seen.Load() != 2 {
		t.Fatalf("the server saw %d frames, want 2", seen.Load())
	}
}
