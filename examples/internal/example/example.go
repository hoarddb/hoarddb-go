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

// Package example is the part every example shares: dialling the node the
// HOARDDB_* variables name and readying the database the examples use, so each
// program is the lesson it teaches and nothing else.
package example

import (
	"context"
	"errors"
	"fmt"
	"log"
	"os"

	ringwire "github.com/hoarddb/hoarddb-wire"

	"github.com/hoarddb/hoarddb-go/ring"
)

// Database is the database every example creates its buckets in. A database is
// a real thing on the ring: it holds the replication factor and the slots the
// buckets are placed in, so an example creates it before its first bucket.
const Database = "examples"

// Dial connects to the node the environment names: HOARDDB_ADDR is the
// host:port the node listens on for drivers, HOARDDB_ROOT_USER the account
// (admin when empty), HOARDDB_ROOT_PASSWORD its password, and
// HOARDDB_FINGERPRINT the fingerprint the node printed when it started, which
// is checked before the password is sent.
func Dial(ctx context.Context) (*ring.Client, error) {
	addr := os.Getenv("HOARDDB_ADDR")
	if addr == "" {
		return nil, errors.New("HOARDDB_ADDR is not set. Set it to the host:port hoarddb-server listens on for drivers, for example " +
			"HOARDDB_ADDR=localhost:7433, and set HOARDDB_ROOT_PASSWORD and HOARDDB_FINGERPRINT to the values the server printed when it started")
	}
	user := os.Getenv("HOARDDB_ROOT_USER")
	if user == "" {
		user = "admin"
	}
	return ring.Dial(ctx, ring.Options{
		Addr:        addr,
		User:        user,
		Password:    os.Getenv("HOARDDB_ROOT_PASSWORD"),
		Fingerprint: os.Getenv("HOARDDB_FINGERPRINT"),
	})
}

// Ready is Dial plus the examples' database. The second run of an example finds
// the database already there, which the server answers CONFLICT: that is not an
// error here, because an example is meant to be run twice.
func Ready(ctx context.Context) (*ring.Client, error) {
	client, err := Dial(ctx)
	if err != nil {
		return nil, err
	}
	if _, err := client.CreateDatabase(ctx, Database, 0); err != nil {
		var refusal *ring.Error
		if !errors.As(err, &refusal) || refusal.Code != ringwire.CodeConflict {
			_ = client.Close()
			return nil, fmt.Errorf("creating the database %q: %w", Database, err)
		}
	}
	return client, nil
}

// Fail ends the example with what it was doing; the driver's own message says
// what to do next.
func Fail(doing string, err error) {
	if err != nil {
		log.Fatalf("%s: %v", doing, err)
	}
}
