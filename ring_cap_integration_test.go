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
	"errors"
	"os"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-go/internal/servertest"
	"github.com/hoarddb/hoarddb-go/ring"
)

// TestManyClientsStayUsable runs a server whose per-source cap is 4. The first four Clients
// dial and answer a call, every dial past the cap returns ring.ErrTooManyConnections with the
// fix in it, and a Client whose server was killed and restarted answers its next call by
// redialling. The default cap (64) is the same code path with a larger number.
func TestManyClientsStayUsable(t *testing.T) {
	if os.Getenv("HOARDDB_SERVER_BIN") == "" {
		t.Skip("HOARDDB_SERVER_BIN is not set: run scripts/fetch-server.sh and export HOARDDB_SERVER_BIN=$(scripts/fetch-server.sh)")
	}
	const cap = 4
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	server := servertest.Start(t, servertest.Options{Env: map[string]string{"HOARDDB_TCP_MAX_CONNS_PER_IP": "4"}})
	options := ring.Options{Addr: server.Address, User: server.User, Password: server.Password, Fingerprint: server.Fingerprint}

	var clients []*ring.Client
	for i := 0; i < cap; i++ {
		client, err := ring.Dial(ctx, options)
		if err != nil {
			t.Fatalf("dial %d of %d: %v", i+1, cap, err)
		}
		t.Cleanup(func() { _ = client.Close() })
		clients = append(clients, client)
	}
	for i, client := range clients {
		if _, err := client.ShowDatabases(ctx, ring.PageRequest{}); err != nil {
			t.Fatalf("client %d did not answer after all %d were open: %v", i+1, cap, err)
		}
	}
	for i := 0; i < 3; i++ {
		extra, err := ring.Dial(ctx, options)
		if err == nil {
			_ = extra.Close()
			t.Fatalf("dial %d past the cap succeeded", cap+i+1)
		}
		if !errors.Is(err, ring.ErrTooManyConnections) {
			t.Fatalf("dial past the cap: %v, want ring.ErrTooManyConnections", err)
		}
	}

	server.Kill()
	if _, err := clients[0].ShowDatabases(ctx, ring.PageRequest{}); err == nil {
		t.Fatal("a call on a killed server succeeded")
	}
	server.Restart(t)
	if _, err := clients[0].ShowDatabases(ctx, ring.PageRequest{}); err != nil {
		t.Fatalf("the Client did not redial the restarted server: %v", err)
	}
}
