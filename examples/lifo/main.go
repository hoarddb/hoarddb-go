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

// Command lifo uses a last-in-first-out store as a stack, here the browsing
// history of the document "browser": the newest page comes back first.
//
//	export HOARDDB_ADDR=localhost:7433 HOARDDB_ROOT_PASSWORD=PASSWORD HOARDDB_FINGERPRINT=SHA256:...
//	go run ./examples/lifo
package main

import (
	"context"
	"fmt"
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
	browser := client.Bucket(example.Database, "Browser")
	_, err = client.CreateBucket(ctx, example.Database, "Browser", []ring.FieldDecl{
		{Name: "Name", Type: "string"}, {Name: "History", Type: "lifoStore"}})
	example.Fail("creating the bucket", err)
	_, err = browser.Upsert(ctx, "tabs", ring.Doc{"Name": "one window"}) // the document owns the stack
	example.Fail("creating the document", err)
	history := browser.Field("tabs", "History")

	for page := 1; page <= 3; page++ {
		_, err = history.Push(ctx, bson.D{{Key: "Page", Value: int64(page)}})
		example.Fail("pushing a page", err)
	}
	fmt.Println("pushed 3 pages")
	for {
		visited, err := history.PopN(ctx, 1) // one document by default, in a list
		example.Fail("popping", err)
		if len(visited) == 0 { // nothing left is an empty list, not an error
			fmt.Println("stack drained")
			return
		}
		fmt.Println("back to page", visited[0].Lookup("Page").Int64())
	}
}
