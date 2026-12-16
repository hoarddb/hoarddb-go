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

// Command errors shows the two refusals a program most often handles: a bucket
// that is not there, whose message names the fix, and a document id that is
// taken, which a program branches on by code.
//
//	export HOARDDB_ADDR=localhost:7433 HOARDDB_ROOT_PASSWORD=PASSWORD HOARDDB_FINGERPRINT=SHA256:...
//	go run ./examples/errors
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

	// The message is the server's own sentence: what is missing, then the command that fixes it.
	_, err = client.Bucket(example.Database, "no-such-bucket").Get(ctx, "ada")
	if errors.Is(err, ring.ErrNotFound) {
		fmt.Println("not found:", err)
	}

	members := client.Bucket(example.Database, "Members")
	_, err = client.CreateBucket(ctx, example.Database, "Members", []ring.FieldDecl{{Name: "Email", Type: "string"}})
	example.Fail("creating the bucket", err)
	_, err = members.Delete(ctx, "ada") // start clean, so the example can run again
	example.Fail("clearing ada", err)
	_, err = members.Insert(ctx, "ada", ring.Doc{"Email": "ada@example.com"})
	example.Fail("storing ada", err)
	// A bucket declares no unique index on the ring yet, so the duplicate it
	// answers is an insert of an id that is taken.
	_, err = members.Insert(ctx, "ada", ring.Doc{"Email": "ada@example.com"})
	var refusal *ring.Error
	if errors.As(err, &refusal) && refusal.Code == ringwire.CodeDocumentExists { // matched by code, never by message text
		fmt.Println("duplicate id: ada is taken")
	} else {
		example.Fail("storing a second ada", err)
	}
}
