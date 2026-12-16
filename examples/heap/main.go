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

// Command heap uses a heap store as a priority queue: the job with the highest
// priority is popped first, whatever order the jobs went in.
//
//	export HOARDDB_ADDR=localhost:7433 HOARDDB_ROOT_PASSWORD=PASSWORD HOARDDB_FINGERPRINT=SHA256:...
//	go run ./examples/heap
package main

import (
	"context"
	"fmt"
	"time"

	"github.com/hoarddb/hoarddb-bson/bson"

	"github.com/hoarddb/hoarddb-go/examples/internal/example"
	"github.com/hoarddb/hoarddb-go/ring"
)

type job struct {
	Task     string `bson:"Task"`
	Priority int64  `bson:"Priority"`
}

func main() {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	client, err := example.Ready(ctx)
	example.Fail("connecting", err)
	defer func() { _ = client.Close() }()
	runner := client.Bucket(example.Database, "Runner")
	_, err = client.CreateBucket(ctx, example.Database, "Runner", []ring.FieldDecl{
		{Name: "Name", Type: "string"}, {Name: "Jobs", Type: "heapStore"}})
	example.Fail("creating the bucket", err)
	_, err = runner.Upsert(ctx, "nightly", ring.Doc{"Name": "nightly"}) // the document owns the heap
	example.Fail("creating the document", err)
	jobs := runner.Field("nightly", "Jobs")

	for _, queued := range []job{{"cleanup", 1}, {"backup", 9}, {"report", 5}} {
		_, err = jobs.PushHeap(ctx, queued.Task, queued.Priority, queued) // a heap push needs a priority
		example.Fail("pushing "+queued.Task, err)
	}
	fmt.Println("pushed 3 jobs")
	for {
		popped, err := jobs.PopN(ctx, 1) // a heap pops into a list, highest priority first
		example.Fail("popping", err)
		if len(popped) == 0 { // nothing left is an empty list, not an error
			fmt.Println("heap drained")
			return
		}
		var next job
		example.Fail("decoding a job", bson.Unmarshal(popped[0], &next))
		fmt.Printf("next job: %s (priority %d)\n", next.Task, next.Priority)
	}
}
