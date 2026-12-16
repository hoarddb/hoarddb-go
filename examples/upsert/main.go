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

// Command upsert shows the three ways to write a document under a key: Insert
// refuses a key that is taken, Upsert replaces the document, and Update changes
// some of its fields.
//
//	export HOARDDB_ADDR=localhost:7433 HOARDDB_ROOT_PASSWORD=PASSWORD HOARDDB_FINGERPRINT=SHA256:...
//	go run ./examples/upsert
package main

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/hoarddb/hoarddb-bson/bson"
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
	people := client.Bucket(example.Database, "People")
	_, err = client.CreateBucket(ctx, example.Database, "People", []ring.FieldDecl{
		{Name: "Name", Type: "string"}, {Name: "Age", Type: "int"}})
	example.Fail("creating the bucket", err)

	_, err = people.Delete(ctx, "ada") // start clean, so the example can run again
	example.Fail("clearing ada", err)
	_, err = people.Insert(ctx, "ada", ring.Doc{"Name": "Ada", "Age": int64(36)})
	example.Fail("inserting ada", err)
	_, err = people.Insert(ctx, "ada", ring.Doc{"Name": "Ada Lovelace"})
	var refusal *ring.Error
	if errors.As(err, &refusal) && refusal.Code == ringwire.CodeDocumentExists {
		fmt.Println("insert refused: ada is taken") // nothing was overwritten; safe to retry
	}
	_, err = people.Upsert(ctx, "ada", ring.Doc{"Name": "Ada Lovelace"})
	example.Fail("replacing ada", err)
	_, err = people.Update(ctx, "ada", ring.Update{Set: bson.D{{Key: "Age", Value: int64(37)}}})
	example.Fail("updating ada", err)
	ada, err := people.Get(ctx, "ada")
	example.Fail("reading ada", err)
	fmt.Println("ada is now:", ada.Lookup("Name").StringValue())
}
