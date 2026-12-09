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

// Command hash stores, reads and deletes a document, the ring's lookup by key:
// a document is the entity the data is about, and its id is the key it is read
// by, wherever the ring places it.
//
//	export HOARDDB_ADDR=localhost:7433 HOARDDB_ROOT_PASSWORD=PASSWORD HOARDDB_FINGERPRINT=SHA256:...
//	go run ./examples/hash
package main

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/hoarddb/hoarddb-bson/bson"

	"github.com/hoarddb/hoarddb-go/examples/internal/example"
	"github.com/hoarddb/hoarddb-go/ring"
)

type account struct {
	Name string `bson:"Name"`
	Age  int64  `bson:"Age"`
}

func main() {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	client, err := example.Ready(ctx)
	example.Fail("connecting", err)
	defer func() { _ = client.Close() }()
	accounts := client.Bucket(example.Database, "Accounts")
	_, err = client.CreateBucket(ctx, example.Database, "Accounts", []ring.FieldDecl{
		{Name: "Name", Type: "string"}, {Name: "Age", Type: "int"}})
	example.Fail("creating the bucket", err)

	_, err = accounts.Upsert(ctx, "ada", ring.Doc{"Name": "Ada", "Age": int64(36)})
	example.Fail("storing ada", err)
	fmt.Println("stored ada")
	stored, err := accounts.Get(ctx, "ada")
	example.Fail("reading ada", err)
	var ada account
	example.Fail("decoding ada", bson.Unmarshal(stored, &ada))
	fmt.Printf("read back: %s, %d\n", ada.Name, ada.Age)
	deleted, err := accounts.Delete(ctx, "ada")
	example.Fail("deleting ada", err)
	fmt.Println("deleted ada:", deleted.Applied())
	if _, err = accounts.Get(ctx, "ada"); errors.Is(err, ring.ErrNotFound) {
		fmt.Println("gone: not found") // a miss is an error, never an empty document
	}
}
