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

package ring_test

import (
	"context"
	"fmt"
	"log"

	"github.com/hoarddb/hoarddb-bson/bson"

	"github.com/hoarddb/hoarddb-go/ring"
)

// ExampleBucket_SumAll adds up a store field over every user, then over the users of one city,
// then per product. Nothing is declared for these reads: the server reads the elements on every
// call and says how many. It needs a server at cluster version 9 with
//
//	create bucket User in app { Name string, City string, Purchases fifoStore }
//
// so it is compiled by go test and not run.
func ExampleBucket_SumAll() {
	ctx := context.Background()
	client, err := ring.Dial(ctx, ring.Options{
		Addr: "localhost:7433", User: "admin", Password: "the admin password", Insecure: true, // local development only
	})
	if err != nil {
		log.Fatal(err)
	}
	defer func() {
		if err := client.Close(); err != nil {
			log.Printf("closing the client: %v", err)
		}
	}()
	users := client.Bucket("app", "User")

	spent, err := users.SumAll(ctx, "Purchases", "cents", nil) // every user's purchases
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println("all users spent", spent.Int, "cents")

	oslo := bson.D{{Key: "City", Value: "Oslo"}}
	inOslo, err := users.SumAll(ctx, "Purchases", "cents", oslo) // only the users the filter matches
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println("users in Oslo spent", inOslo.Int, "cents")

	var after []byte
	for {
		page, err := users.SumByAll(ctx, "Purchases", "cents", "sku", nil, 100, after)
		if err != nil {
			log.Fatal(err)
		}
		fmt.Println(page.Document, "from", page.Scanned, "purchases") // {values: [{by, sum, n}, ...]}
		if !page.More {
			break
		}
		after = page.Cursor // every page reads the purchases again
	}
}
