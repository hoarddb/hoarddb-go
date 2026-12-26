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
	"sync/atomic"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-go/hoarddbwire"
)

// quietFirstServer takes every frame of the first connection that carries a request and answers
// none of them, as a network path that drops packets without closing does; every later
// connection answers "ok". quiet is that first connection, once there is one.
func quietFirstServer(t *testing.T, logins *atomic.Int64) (server *fakeServer, quiet *atomic.Pointer[fakeConn]) {
	t.Helper()
	quiet = &atomic.Pointer[fakeConn]{}
	server = startFakeServer(t, func(conn *fakeConn, frame hoarddbwire.Frame) {
		quiet.CompareAndSwap(nil, conn)
		if quiet.Load() == conn {
			return
		}
		conn.reply(frame, []byte("ok"))
	})
	server.onAuth = func(hoarddbwire.Frame) { logins.Add(1) }
	return server, quiet
}

// pingWithin sends one ping that gives up after timeout.
func pingWithin(t *testing.T, client *Client, id [16]byte, timeout time.Duration) ([]byte, error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	return client.call(ctx, hoarddbwire.OpRingAdmin, id, []byte("ping"))
}

// TestASilentConnectionIsNotPickedAgainAfterATimeout: a request whose deadline came with
// no frame received since it was written leaves a connection that may be dead with nothing
// pending. It is ended, so the next call dials again instead of timing out on it too.
func TestASilentConnectionIsNotPickedAgainAfterATimeout(t *testing.T) {
	var logins atomic.Int64
	server, _ := quietFirstServer(t, &logins)
	client := dialWith(t, server.options())

	_, err := pingWithin(t, client, client.NextRequestID(), 50*time.Millisecond)
	var unanswered *noAnswerError
	if !errors.As(err, &unanswered) {
		t.Fatalf("the ping on the silent connection: %v, want the no-answer error", err)
	}
	if client.home.links[0].up() {
		t.Fatal("the connection that delivered nothing before the deadline is still up")
	}
	reply, err := pingWithin(t, client, client.NextRequestID(), 5*time.Second)
	if err != nil || string(reply) != "ok" {
		t.Fatalf("the next ping: %q, %v, want ok on a new connection", reply, err)
	}
	if got := logins.Load(); got != 2 {
		t.Fatalf("%d logins, want 2: the next call dials again", got)
	}
}

// TestASilentConnectionKeepsItsOtherRequests: one caller's deadline ends no other caller's
// request. The connection stays while a request waits on it, and a frame on it clears the mark.
func TestASilentConnectionKeepsItsOtherRequests(t *testing.T) {
	var logins atomic.Int64
	server, quiet := quietFirstServer(t, &logins)
	client := dialWith(t, server.options())

	patientID := client.NextRequestID()
	type answer struct {
		reply []byte
		err   error
	}
	patient := make(chan answer, 1)
	go func() {
		reply, err := pingWithin(t, client, patientID, 10*time.Second)
		patient <- answer{reply, err}
	}()
	link := client.home.links[0]
	for deadline := time.Now().Add(5 * time.Second); ; {
		if pending, _, _, _ := link.load(); pending == 1 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("the patient request never reached the connection")
		}
		time.Sleep(time.Millisecond)
	}
	if _, err := pingWithin(t, client, client.NextRequestID(), 50*time.Millisecond); err == nil {
		t.Fatal("the ping on the silent connection was answered")
	}
	if !link.up() {
		t.Fatal("the connection was ended while another request waited on it")
	}
	if _, _, _, silent := link.load(); !silent {
		t.Fatal("the connection is not marked silent after a deadline with nothing received")
	}
	quiet.Load().send(hoarddbwire.Frame{Op: hoarddbwire.OpRingReply, ID: patientID, Payload: []byte("late")})
	got := <-patient
	if got.err != nil || string(got.reply) != "late" {
		t.Fatalf("the patient request: %q, %v, want its late answer", got.reply, got.err)
	}
	if _, _, _, silent := link.load(); silent {
		t.Fatal("the connection is still marked silent after it delivered a frame")
	}
	if !link.up() || logins.Load() != 1 {
		t.Fatalf("up %v, %d logins: a connection that answers is kept", link.up(), logins.Load())
	}
}

// TestADeadlineOnAConnectionThatStillDeliversKeepsIt: a slow reply while other replies keep
// arriving is a slow server, not a dead path. The deadline ends that caller's wait and the
// connection stays, unmarked, for the next call.
func TestADeadlineOnAConnectionThatStillDeliversKeepsIt(t *testing.T) {
	var logins atomic.Int64
	server := startFakeServer(t, func(conn *fakeConn, frame hoarddbwire.Frame) {
		if string(frame.Payload) == "slow" {
			return
		}
		conn.reply(frame, []byte("ok"))
	})
	server.onAuth = func(hoarddbwire.Frame) { logins.Add(1) }
	opts := server.options()
	opts.PoolSize = 1
	client := dialWith(t, opts)

	slow := make(chan error, 1)
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
		defer cancel()
		_, err := client.call(ctx, hoarddbwire.OpRingAdmin, client.NextRequestID(), []byte("slow"))
		slow <- err
	}()
	link := client.home.links[0]
	for deadline := time.Now().Add(5 * time.Second); ; {
		if pending, _, _, _ := link.load(); pending == 1 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("the slow request never reached the connection")
		}
		time.Sleep(time.Millisecond)
	}
	if reply, err := pingWithin(t, client, client.NextRequestID(), 5*time.Second); err != nil || string(reply) != "ok" {
		t.Fatalf("the ping beside the slow request: %q, %v, want ok", reply, err)
	}
	var unanswered *noAnswerError
	if err := <-slow; !errors.As(err, &unanswered) {
		t.Fatalf("the slow request: %v, want the no-answer error", err)
	}
	if _, up, _, silent := link.load(); !up || silent {
		t.Fatalf("up %v, silent %v: a connection that delivered a frame since the request was written is kept", up, silent)
	}
	if reply, err := pingWithin(t, client, client.NextRequestID(), 5*time.Second); err != nil || string(reply) != "ok" {
		t.Fatalf("the next ping: %q, %v, want ok", reply, err)
	}
	if got := logins.Load(); got != 1 {
		t.Fatalf("%d logins, want 1: the connection was kept", got)
	}
}

// TestPickPassesOverASilentLink: a silent link gets no new request while another link is up or
// may dial, and is still used when it is all there is.
func TestPickPassesOverASilentLink(t *testing.T) {
	var logins atomic.Int64
	server, _ := quietFirstServer(t, &logins)
	opts := server.options()
	opts.PoolSize = 2
	client := dialWith(t, opts)
	pool := client.home
	first, second := pool.links[0], pool.links[1]

	first.state.Lock()
	first.silent = true
	first.pending[[16]byte{1}] = make(chan hoarddbwire.Frame, 1)
	first.state.Unlock()
	if got := pool.pick(); got != second {
		t.Fatal("pick chose the silent link although another link may dial")
	}
	second.state.Lock()
	second.nextRedialAt = time.Now().Add(time.Hour)
	second.state.Unlock()
	if got := pool.pick(); got != second {
		t.Fatal("pick chose the silent link over one whose redial is still to come")
	}
	if _, up := pool.leastBusyUpLink(); up {
		t.Fatal("a silent link was offered as the up link to fall back on")
	}
	first.state.Lock()
	delete(first.pending, [16]byte{1})
	first.state.Unlock()
}
