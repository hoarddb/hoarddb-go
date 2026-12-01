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
	"io"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-go/hoarddbwire"
)

// pipeLink is one link over one end of a net.Pipe, with the other end left to the test: a
// write on the link blocks until the test reads it, exactly as a server that has stopped
// reading does. Deadlines are honoured by net.Pipe, so the socket's write deadline is
// observable without a TLS connection.
func pipeLink(t *testing.T) (*link, net.Conn) {
	t.Helper()
	linkEnd, serverEnd := net.Pipe()
	t.Cleanup(func() {
		_ = linkEnd.Close()
		_ = serverEnd.Close()
	})
	return &link{
		client:    &Client{},
		addr:      "pipe",
		writeLock: newCtxMutex(),
		pending:   map[[16]byte]chan hoarddbwire.Frame{},
		conn:      linkEnd,
	}, serverEnd
}

// TestTheSocketDeadlineIsNeverSoonerThanTheStallFloor: the socket's write deadline is the later
// of the caller's deadline and the stall floor, so a caller that gives up quickly does not arm
// the connection with its own deadline.
func TestTheSocketDeadlineIsNeverSoonerThanTheStallFloor(t *testing.T) {
	now := time.Now()
	floor := now.Add(writeStallFloor)
	if got := writeDeadline(now, now.Add(50*time.Millisecond)); got.Before(floor) {
		t.Fatalf("a caller deadline 50 ms away gave the socket %s, want at least the stall floor of %s", got.Sub(now), writeStallFloor)
	}
	caller := now.Add(30 * time.Second)
	if got := writeDeadline(now, caller); !got.Equal(caller) {
		t.Fatalf("a caller deadline 30 s away gave the socket %s, want that deadline %s", got, caller)
	}
}

// TestACallersDeadlineDoesNotEndTheConnection: a write that the server takes after the caller's
// deadline passed returns nil and leaves the connection up. Before the change the socket was
// armed with the caller's deadline, so the connection died for every other call on it.
func TestACallersDeadlineDoesNotEndTheConnection(t *testing.T) {
	conn, serverEnd := pipeLink(t)
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	frame := hoarddbwire.Frame{Op: hoarddbwire.OpRingAdmin, ID: [16]byte{1}, Payload: []byte("stalled")}
	done := make(chan error, 1)
	go func() { done <- conn.write(ctx, frame) }()

	time.Sleep(200 * time.Millisecond)
	if !conn.up() {
		t.Fatal("the connection ended 200 ms in, though the caller only gave up at 50 ms: a caller's deadline must not end a connection")
	}

	readErr := make(chan error, 1)
	go func() {
		_, err := io.Copy(io.Discard, serverEnd)
		readErr <- err
	}()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("a write the server took returned %v, want nil", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("the write did not return within 2 s of the server reading again")
	}
	if !conn.up() {
		t.Fatal("the connection ended with a write that completed")
	}

	_ = serverEnd.Close()
	if err := <-readErr; err != nil && !errors.Is(err, io.ErrClosedPipe) {
		t.Fatalf("draining the pipe: %v", err)
	}
}

// TestAWriteTheServerNeverTakesEndsTheConnection: a socket write that times out ends the
// connection, and the reason says why a TLS connection cannot continue and what to change. It
// waits out the stall floor, not the caller's 50 ms deadline, because that is what the socket
// was given.
func TestAWriteTheServerNeverTakesEndsTheConnection(t *testing.T) {
	conn, _ := pipeLink(t)
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	frame := hoarddbwire.Frame{Op: hoarddbwire.OpRingAdmin, ID: [16]byte{2}, Payload: []byte("never taken")}

	start := time.Now()
	err := conn.write(ctx, frame)
	elapsed := time.Since(start)
	if err == nil {
		t.Fatal("a write no one took reported success")
	}
	if elapsed < 900*time.Millisecond || elapsed > 3*time.Second {
		t.Fatalf("the write gave up after %s, want about the %s stall floor", elapsed, writeStallFloor)
	}
	if conn.up() {
		t.Fatal("the connection stayed up after a socket write timed out")
	}
	if !strings.Contains(err.Error(), "Options.PoolSize") {
		t.Fatalf("the reason %q does not name Options.PoolSize", err)
	}
}
