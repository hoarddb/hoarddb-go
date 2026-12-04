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
	"encoding/base64"
	"errors"
	"strings"
	"testing"
	"time"

	hoarddb "github.com/hoarddb/hoarddb-go"
	"github.com/hoarddb/hoarddb-go/hoarddbwire"
)

// A client runs the login exchange end to end against a fake that holds the
// credential of admin with password "fake-password" (client_test.go's URI),
// derived with the real Argon2id (internal/fakelogin).

// serveExchange logs the connection in; serverFinal turns the real
// server-final into the one sent. It answers PINGs after a login.
func serveExchange(serverFinal func(real string) string) func(*fakeConn) {
	return func(c *fakeConn) {
		proof, _, ok := c.authRequest()
		if !ok {
			return
		}
		response := c.login.Response()
		response.ServerFinal = serverFinal(response.ServerFinal)
		c.send(proof, hoarddbwire.OpAuthOK, response)
		for {
			frame, err := c.read()
			if err != nil {
				return
			}
			c.send(frame, hoarddbwire.OpPong, nil)
		}
	}
}

func TestClientLogsInWithTheExchange(t *testing.T) {
	server := startFake(t, serveExchange(func(real string) string { return real }))
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	client, err := hoarddb.Connect(ctx, server.uri(), hoarddb.WithPoolSize(4))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = client.Close() }()
	if err := client.Ping(ctx); err != nil {
		t.Fatal(err)
	}
}

func TestClientEndsOnAForgedServerFinal(t *testing.T) {
	server := startFake(t, serveExchange(func(string) string { return "v=" + base64.StdEncoding.EncodeToString(make([]byte, 32)) }))
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	_, err := hoarddb.Connect(ctx, server.uri())
	if !errors.Is(err, hoarddb.ErrServerProofFailed) {
		t.Fatalf("Connect = %v, want ErrServerProofFailed", err)
	}
	var failure *hoarddb.Error
	if !errors.As(err, &failure) || !strings.Contains(failure.Message, "could not prove it holds the credential of user \"admin\"") {
		t.Fatalf("the error does not name the failed proof: %v", err)
	}
}
