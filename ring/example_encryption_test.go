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
	"errors"
	"fmt"
	"log"

	ringwire "github.com/hoarddb/hoarddb-wire"

	"github.com/hoarddb/hoarddb-go/ring"
)

// ExampleClient_CreateDatabaseWithEncryption creates the encrypted database "vault", lists which
// databases are encrypted, and reads a document from it. Reads and writes are the calls any
// database takes. It needs a server at cluster version 9 whose nodes run with encryption on, so
// it is compiled by go test and not run.
func ExampleClient_CreateDatabaseWithEncryption() {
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

	// Encryption is chosen here and never changes: no call turns it on for a database that exists.
	vault, err := client.CreateDatabaseWithEncryption(ctx, "vault", 0, "")
	if err != nil {
		// The server's text says why (the nodes run without encryption, a data node is down, the
		// cluster version is too low) and what to run. Nothing was created.
		log.Fatal(err)
	}
	fmt.Println("created database", vault.ID, "encrypted:", vault.Encrypted)

	page, err := client.ShowDatabases(ctx, ring.PageRequest{})
	if err != nil {
		log.Fatal(err)
	}
	for _, database := range page.Databases {
		fmt.Println(database.Name, "encrypted:", database.Encrypted)
	}

	_, err = client.Bucket("vault", "Secret").Get(ctx, "u-1")
	var refusal *ring.Error
	switch {
	case errors.Is(err, ring.ErrNotFound):
		fmt.Println("no document u-1")
	case errors.As(err, &refusal) && refusal.Code == ringwire.CodeEncryptionKeyLost:
		// No node holds the key any more. The driver did not send the read again, and the
		// message names the restore that loads a dump into a database of a new name.
		log.Fatal(refusal.Message)
	case errors.As(err, &refusal) && refusal.Code == ringwire.CodeValueUnreadable:
		// The stored value did not open on the node that answered. The document is not missing:
		// the message names the node, so read through another one.
		log.Fatal(refusal.Message)
	case err != nil:
		log.Fatal(err)
	}
}
