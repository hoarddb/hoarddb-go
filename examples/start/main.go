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

// Command start is the first program of skills/hoarddb-go/SKILL.md. It can be run again.
package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"os"
	"time"

	"github.com/hoarddb/hoarddb-bson/bson"
	ringwire "github.com/hoarddb/hoarddb-wire"
	"github.com/hoarddb/hoarddb-go/ring"
)

func check(doing string, err error) {
	if err != nil {
		log.Fatalf("%s: %v", doing, err)
	}
}

func main() {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	client, err := ring.Dial(ctx, ring.Options{Addr: os.Getenv("HOARDDB_ADDR"), User: "admin",
		Password: os.Getenv("HOARDDB_ROOT_PASSWORD"), Fingerprint: os.Getenv("HOARDDB_FINGERPRINT")})
	check("connecting", err)
	defer client.Close()
	_, err = client.CreateDatabase(ctx, "shop", 0)
	var refusal *ring.Error
	if !errors.As(err, &refusal) || refusal.Code != ringwire.CodeConflict { // CONFLICT: it exists already
		check("creating the database", err)
	}
	_, err = client.CreateBucket(ctx, "shop", "Customer", []ring.FieldDecl{ // the same create again succeeds
		{Name: "Name", Type: "string"}, {Name: "ToShip", Type: "fifoStore"},
		{Name: "Orders", Type: "hashStore", Aggregates: []ring.AggregateDecl{{Kind: "sum", Field: "Cents"}}}})
	check("creating the bucket", err)
	ada := client.Bucket("shop", "Customer").Entity("ada")
	_, err = ada.Upsert(ctx, ring.Doc{"Name": "Ada"}) // the document owns its stores, so it comes first
	check("storing ada", err)
	_, err = ada.Store("Orders").Put(ctx, "order-1", bson.D{{Key: "Cents", Value: int64(450)}}) // a repeat replaces order-1
	check("storing the order", err)
	_, err = ada.Store("ToShip").Push(ctx, bson.D{{Key: "Order", Value: "order-1"}})
	check("queueing the order", err)
	job, err := ada.Store("ToShip").Claim(ctx, 1) // hidden from other workers for 30 seconds, not removed
	check("claiming", err)
	for _, order := range job.Elements {
		fmt.Println("shipping", order.Lookup("Order").StringValue())
	}
	if len(job.Elements) > 0 {
		_, err = ada.Store("ToShip").Ack(ctx, job.ID) // the work is done: now remove it
		check("acknowledging", err)
	}
	total, err := ada.Store("Orders").Sum(ctx, "Cents")
	check("adding up", err)
	fmt.Println("ada spent", total.Int, "cents")
}
