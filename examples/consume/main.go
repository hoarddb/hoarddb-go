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

// Command consume works a queue without losing a job: claim under a lease,
// acknowledge what is done, and claim again. A job whose worker dies returns
// when its lease runs out.
//
//	export HOARDDB_ADDR=localhost:7433 HOARDDB_ROOT_PASSWORD=PASSWORD HOARDDB_FINGERPRINT=SHA256:...
//	go run ./examples/consume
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
	_, err = client.CreateBucket(ctx, example.Database, "Worker", []ring.FieldDecl{
		{Name: "Name", Type: "string"}, {Name: "Jobs", Type: "fifoStore"}})
	example.Fail("creating the bucket", err)
	worker := client.Bucket(example.Database, "Worker")
	_, err = worker.Upsert(ctx, "worker", ring.Doc{"Name": "worker"}) // the document owns the queue
	example.Fail("creating the document", err)
	jobs := worker.Field("worker", "Jobs")
	for number := 1; number <= 4; number++ {
		_, err = jobs.Push(ctx, bson.D{{Key: "Number", Value: int64(number)}})
		example.Fail("pushing a job", err)
	}
	claimed, err := jobs.Claim(ctx, 2) // still in the queue, hidden until it is acked or the lease ends
	example.Fail("claiming", err)
	fmt.Println("claimed", len(claimed.Elements), "jobs")
	done, err := jobs.Ack(ctx, claimed.ID) // only now are they gone
	example.Fail("acknowledging", err)
	fmt.Printf("acknowledged %d jobs: applied %v\n", len(claimed.Elements), done.Write.Applied())

	// The ring package has no consume loop: the worker writes it, claim by claim.
	handled := 0
	for handled < 2 {
		next, err := jobs.Claim(ctx, 1)
		example.Fail("claiming", err)
		if len(next.Elements) == 0 {
			time.Sleep(10 * time.Millisecond) // a real worker waits for work here instead
			continue
		}
		handled += len(next.Elements)
		_, err = jobs.Ack(ctx, next.ID) // an error here leaves the job for redelivery
		example.Fail("acknowledging", err)
	}
	fmt.Println("consumed", handled, "jobs")
}
