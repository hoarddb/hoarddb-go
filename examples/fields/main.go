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

// Command fields shows the idea hoardDB is built on: every user document
// carries stores of its own, Purchases a queue and Friends a hash table.
//
//	export HOARDDB_ADDR=localhost:7433 HOARDDB_ROOT_PASSWORD=PASSWORD HOARDDB_FINGERPRINT=SHA256:...
//	go run ./examples/fields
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
	users := client.Bucket(example.Database, "User")
	_, err = client.CreateBucket(ctx, example.Database, "User", []ring.FieldDecl{
		{Name: "Name", Type: "string"},
		{Name: "Purchases", Type: "fifoStore"}, {Name: "Friends", Type: "hashStore"}})
	example.Fail("creating the bucket", err)

	for _, name := range []string{"ada", "bob"} {
		_, err = users.Upsert(ctx, name, ring.Doc{"Name": name}) // the parent document comes first; Upsert, so the example can run again
		example.Fail("storing "+name, err)
		queue := users.Field(name, "Purchases") // no I/O: a handle costs a few bytes
		_, err = queue.Push(ctx, bson.D{{Key: "Item", Value: "tea for " + name}})
		example.Fail("pushing a purchase", err)
		waiting, err := queue.Count(ctx) // this user's queue, not the other's
		example.Fail("counting purchases", err)
		fmt.Printf("%s's purchases: %d\n", name, waiting)
		bought, err := queue.Pop(ctx) // leaves the queue as found, so the example can run again
		example.Fail("popping", err)
		fmt.Printf("%s bought: %s\n", name, bought.Lookup("Item").StringValue())
	}
	friends := users.Field("bob", "Friends")
	_, err = friends.Put(ctx, "ada", bson.D{{Key: "Name", Value: "Ada"}})
	example.Fail("adding a friend", err)
	friend, err := friends.Get(ctx, "ada")
	example.Fail("reading a friend", err)
	fmt.Println("bob's friend:", friend.Lookup("Name").StringValue())
}
