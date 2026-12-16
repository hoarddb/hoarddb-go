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

// Command btree keeps elements in key order in a btree store and reads them
// back in that order, the way a sorted index is read.
//
//	export HOARDDB_ADDR=localhost:7433 HOARDDB_ROOT_PASSWORD=PASSWORD HOARDDB_FINGERPRINT=SHA256:...
//	go run ./examples/btree
package main

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/hoarddb/hoarddb-bson/bson"

	"github.com/hoarddb/hoarddb-go/examples/internal/example"
	"github.com/hoarddb/hoarddb-go/ring"
)

func main() {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	client, err := example.Ready(ctx)
	example.Fail("connecting", err)
	defer func() { _ = client.Close() }()
	pantry := client.Bucket(example.Database, "Pantry")
	_, err = client.CreateBucket(ctx, example.Database, "Pantry", []ring.FieldDecl{
		{Name: "Name", Type: "string"}, {Name: "Fruit", Type: "btreeStore"}})
	example.Fail("creating the bucket", err)
	_, err = pantry.Upsert(ctx, "kitchen", ring.Doc{"Name": "kitchen"}) // the document owns the tree
	example.Fail("creating the document", err)
	fruit := pantry.Field("kitchen", "Fruit")

	for _, name := range []string{"pear", "cherry", "apple", "banana"} {
		_, err = fruit.Put(ctx, name, bson.D{{Key: "Name", Value: name}})
		example.Fail("storing "+name, err)
	}
	page, err := fruit.List(ctx, 100, nil) // a store is read a page at a time, in key order
	example.Fail("listing the keys", err)
	fmt.Println("smallest key:", page.Keys[0], "largest key:", page.Keys[len(page.Keys)-1])

	var names []string
	for _, element := range page.Elements {
		// A store read takes no bounds: the window is the caller's, applied to the page.
		if name := element.Lookup("Name").StringValue(); name >= "a" && name <= "d" {
			names = append(names, name)
		}
	}
	fmt.Println("a to c:", strings.Join(names, ", "))
}
