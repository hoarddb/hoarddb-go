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

// Command alter changes how many copies of a database a cluster keeps. The
// ring's replication factor belongs to the database, not to a bucket: every
// document of the database keeps the same number of copies, wherever its key
// places it. On a single node there is no second member to copy to: the server
// refuses, and its sentence names the way to a cluster.
//
//	export HOARDDB_ADDR=localhost:7433 HOARDDB_ROOT_PASSWORD=PASSWORD HOARDDB_FINGERPRINT=SHA256:...
//	go run ./examples/alter
package main

import (
	"context"
	"errors"
	"fmt"
	"time"

	ringwire "github.com/hoarddb/hoarddb-wire"

	"github.com/hoarddb/hoarddb-go/examples/internal/example"
	"github.com/hoarddb/hoarddb-go/ring"
)

func main() {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	client, err := example.Ready(ctx)
	example.Fail("connecting", err)
	defer func() { _ = client.Close() }()
	_, err = client.CreateBucket(ctx, example.Database, "Invoices", []ring.FieldDecl{{Name: "Number", Type: "string"}})
	example.Fail("creating the bucket", err)

	result, err := client.AlterDatabase(ctx, example.Database, 3)
	var refusal *ring.Error
	switch {
	case errors.As(err, &refusal) && refusal.Code == ringwire.CodeRFUnsupported:
		// An operator must act (add members): the sentence names the fix.
		fmt.Println("refused:", err)
	case err != nil:
		// The driver waited out what passes by itself; this one did not, so try again later.
		example.Fail("raising the copies", err)
	default:
		fmt.Printf("the database keeps %d copies (was %d); %d of %d copies ready\n",
			result.RF, result.WasRF, result.CopiesReady, result.CopiesTotal)
	}
}
