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

// Command placement shows where a bucket's documents live. The ring has no
// per-bucket placement to choose: a bucket's documents are spread by key over
// the database's slots, and the database's replication factor says how many
// copies of each are kept.
//
//	export HOARDDB_ADDR=localhost:7433 HOARDDB_ROOT_PASSWORD=PASSWORD HOARDDB_FINGERPRINT=SHA256:...
//	go run ./examples/placement
package main

import (
	"context"
	"fmt"
	"time"

	"github.com/hoarddb/hoarddb-go/examples/internal/example"
	"github.com/hoarddb/hoarddb-go/ring"
)

func main() {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	client, err := example.Ready(ctx)
	example.Fail("connecting", err)
	defer func() { _ = client.Close() }()
	events := client.Bucket(example.Database, "Events")
	_, err = client.CreateBucket(ctx, example.Database, "Events", []ring.FieldDecl{{Name: "Kind", Type: "string"}})
	example.Fail("creating the bucket", err)
	for number := 1; number <= 4; number++ {
		_, err = events.Upsert(ctx, fmt.Sprintf("e%d", number), ring.Doc{"Kind": "click"})
		example.Fail("storing an event", err)
	}

	database, err := client.DescribeDatabase(ctx, example.Database, ring.PageRequest{})
	example.Fail("reading the database", err)
	node, err := client.DescribeNode(ctx)
	example.Fail("reading the node", err)
	fmt.Println("events placement: spread by key over the ring, one placement for the whole database")
	fmt.Printf("the database's replication factor is %d on %d member(s); a bucket has no placement of its own\n", database.RF, node.Members)
}
