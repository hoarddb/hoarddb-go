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

// Command fifo uses a first-in-first-out store as a work queue: the document
// "desk" owns an orders queue, and orders come back oldest first until the
// queue says it is empty.
//
//	export HOARDDB_ADDR=localhost:7433 HOARDDB_ROOT_PASSWORD=PASSWORD HOARDDB_FINGERPRINT=SHA256:...
//	go run ./examples/fifo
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
	desk := client.Bucket(example.Database, "Desk")
	_, err = client.CreateBucket(ctx, example.Database, "Desk", []ring.FieldDecl{
		{Name: "Name", Type: "string"}, {Name: "Orders", Type: "fifoStore"}})
	example.Fail("creating the bucket", err)
	_, err = desk.Upsert(ctx, "desk", ring.Doc{"Name": "dispatch"}) // the document owns the queue
	example.Fail("creating the document", err)
	orders := desk.Field("desk", "Orders")

	for number := 1; number <= 3; number++ {
		_, err = orders.Push(ctx, bson.D{{Key: "Number", Value: int64(number)}})
		example.Fail("pushing an order", err)
	}
	fmt.Println("pushed 3 orders")
	for {
		batch, err := orders.PopN(ctx, 2) // up to two at once; a pop removes, so it is never retried
		example.Fail("popping", err)
		if len(batch) == 0 { // nothing left is an empty list, not an error
			fmt.Println("queue drained")
			return
		}
		for _, order := range batch { // in pop order
			fmt.Println("shipping order", order.Lookup("Number").Int64())
		}
	}
}
