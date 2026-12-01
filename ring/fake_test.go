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
	"bufio"
	"crypto/tls"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	ringwire "github.com/hoarddb/hoarddb-wire"

	"github.com/hoarddb/hoarddb-go/hoarddbwire"
)

// fakeServer is a TLS listener that answers AUTH itself and hands every other frame to
// handle, which replies on the connection whenever it likes.
type fakeServer struct {
	t           *testing.T
	listener    net.Listener
	tlsConfig   *tls.Config
	fingerprint string
	authFails   bool
	// onAuth, when set, sees each AUTH frame before the server answers it.
	onAuth func(frame hoarddbwire.Frame)
	// refuseAuth, when set, may answer an AUTH frame itself; it returns true when it did and
	// the server then sends nothing more for that frame.
	refuseAuth func(conn *fakeConn, frame hoarddbwire.Frame) bool
	handle     func(conn *fakeConn, frame hoarddbwire.Frame)
	// servesTopology says handle answers the topology request itself; otherwise the server
	// refuses it. Set it before the first Dial.
	servesTopology bool
	wait           sync.WaitGroup
	// conns is every connection the server accepted, closed again when the test ends.
	connsLock sync.Mutex
	conns     []net.Conn
}

type fakeConn struct {
	raw  net.Conn
	lock sync.Mutex
}

func (c *fakeConn) send(frame hoarddbwire.Frame) {
	c.lock.Lock()
	defer c.lock.Unlock()
	_ = hoarddbwire.WriteFrame(c.raw, frame)
}

func (c *fakeConn) reply(request hoarddbwire.Frame, payload []byte) {
	c.send(hoarddbwire.Frame{Op: hoarddbwire.OpRingReply, ID: request.ID, Payload: payload})
}

func (c *fakeConn) refuse(request hoarddbwire.Frame, code ringwire.Code, message string) {
	payload, err := ringwire.EncodeRingError(ringwire.RingError{Code: code, Message: message})
	if err != nil {
		panic(err) // test-only: a code this package picked
	}
	c.send(hoarddbwire.Frame{Op: hoarddbwire.OpError, ID: request.ID, Payload: payload})
}

func startFakeServer(t *testing.T, handle func(conn *fakeConn, frame hoarddbwire.Frame)) *fakeServer {
	t.Helper()
	tlsConfig, fingerprint := fakeServerTLS(t)
	return startFakeServerAt(t, "127.0.0.1:0", tlsConfig, fingerprint, handle)
}

// startTopologyFake is startFakeServer for a handler that answers the topology request itself.
func startTopologyFake(t *testing.T, handle func(conn *fakeConn, frame hoarddbwire.Frame)) *fakeServer {
	t.Helper()
	server := startFakeServer(t, handle)
	server.servesTopology = true
	return server
}

// startFakeServerAt is startFakeServer on a given address with a given key, for a test that
// brings a node back where it was: the client redials the address it knows and checks the pin
// it holds.
func startFakeServerAt(t *testing.T, addr string, tlsConfig *tls.Config, fingerprint string, handle func(conn *fakeConn, frame hoarddbwire.Frame)) *fakeServer {
	t.Helper()
	listener, err := tls.Listen("tcp", addr, tlsConfig)
	if err != nil {
		t.Fatal(err)
	}
	server := &fakeServer{t: t, listener: listener, tlsConfig: tlsConfig, fingerprint: fingerprint, handle: handle}
	server.wait.Add(1)
	go server.accept()
	t.Cleanup(func() {
		_ = listener.Close()
		// The server ends its own connections: a Client that failed to close one of its own (the
		// defect a test is there to find) must fail that test, not hang the run in this wait.
		server.connsLock.Lock()
		for _, raw := range server.conns {
			_ = raw.Close()
		}
		server.connsLock.Unlock()
		server.wait.Wait()
	})
	return server
}

func (s *fakeServer) addr() string { return s.listener.Addr().String() }

func (s *fakeServer) accept() {
	defer s.wait.Done()
	for {
		raw, err := s.listener.Accept()
		if err != nil {
			return
		}
		s.connsLock.Lock()
		s.conns = append(s.conns, raw)
		s.connsLock.Unlock()
		s.wait.Add(1)
		go func() {
			defer s.wait.Done()
			defer func() { _ = raw.Close() }()
			s.serve(&fakeConn{raw: raw})
		}()
	}
}

func (s *fakeServer) serve(conn *fakeConn) {
	reader := bufio.NewReader(conn.raw)
	for {
		frame, err := hoarddbwire.ReadFrame(reader)
		if err != nil {
			return
		}
		if frame.Op == hoarddbwire.OpAuth {
			if s.onAuth != nil {
				s.onAuth(frame)
			}
			if s.refuseAuth != nil && s.refuseAuth(conn, frame) {
				continue
			}
			if s.authFails {
				conn.send(hoarddbwire.Frame{Op: hoarddbwire.OpAuthFail, ID: frame.ID})
			} else {
				conn.send(hoarddbwire.Frame{Op: hoarddbwire.OpAuthOK, ID: frame.ID})
			}
			continue
		}
		if frame.Op == hoarddbwire.OpRingTopology && !s.servesTopology {
			// A node always answers the topology request, and a Client asks for it before its
			// first lone keyed call. A fake with no view to give refuses, and the Client then
			// sends un-routed, which is what the one-connection tests are about.
			conn.refuse(frame, ringwire.CodeUnavailable, "the fake serves no topology")
			continue
		}
		s.handle(conn, frame)
	}
}

func (s *fakeServer) options() Options {
	// The tests of this package are one-connection tests: a pool of one keeps them so.
	return Options{Addr: s.addr(), User: "root", Password: "pw", Fingerprint: s.fingerprint, PoolSize: 1}
}

func adminReplyFrame(t *testing.T, conn *fakeConn, request hoarddbwire.Frame, reply ringwire.RingAdminReply) {
	t.Helper()
	payload, err := ringwire.EncodeRingAdminReply(reply)
	if err != nil {
		t.Fatal(err)
	}
	conn.reply(request, payload)
}

func userFields() []ringwire.RingAdminReplyField {
	return []ringwire.RingAdminReplyField{{ID: 1, Name: "_id_", Type: "string"}, {ID: 2, Name: "Name", Type: "string"}, {ID: 3, Name: "Purchases", Type: "fifoStore"}}
}

// closeAtCleanup closes client when the test ends, and fails the test when Close has not returned
// within five seconds: a Close that waits for a goroutine nothing will end is a defect to report,
// not a reason for the whole run to time out.
func closeAtCleanup(t *testing.T, client *Client) {
	t.Helper()
	t.Cleanup(func() {
		closed := make(chan struct{})
		go func() {
			_ = client.Close()
			close(closed)
		}()
		select {
		case <-closed:
		case <-time.After(5 * time.Second):
			t.Errorf("Client.Close had not returned 5 s after the test ended; the driver's goroutines still running:\n%s", strings.Join(clientGoroutines(), "\n\n"))
		}
	})
}
