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

	"github.com/hoarddb/hoarddb-go/ring"
)

// ExampleClient_DropDatabase drops the database "staging" with every bucket in it. The name is
// passed twice, and here the second one is typed out and not read from the variable that holds
// the first: that is what confirm is for. It needs a server at cluster version 9, so it is
// compiled by go test and not run.
func ExampleClient_DropDatabase() {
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

	target := "staging"
	dropped, err := client.DropDatabase(ctx, target, "staging")
	if ring.IsUnknownOutcome(err) {
		// The driver does not send a drop twice. Look before running it again: if the first one
		// was committed and the name was created since, a second drop removes the new database.
		log.Fatalf("the drop may or may not have happened: list the databases with ShowDatabases before dropping again: %v", err)
	}
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println("dropped database", dropped.DatabaseID)
	if dropped.GrantsKept > 0 {
		// No grant was removed: a database created as "staging" later takes them on.
		fmt.Println(dropped.GrantsKept, "grants still name staging, held by", dropped.LoginsKept, "users")
	}
}
