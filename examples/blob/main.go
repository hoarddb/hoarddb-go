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

// Command blob declares a blob store field: the field that keeps a file's bytes
// beside its document, with metadata, so a large file never counts against the
// document size limit.
//
// The ring package has no blob read or write yet: a blobStore field takes a
// count and nothing else, so this example declares one and counts it. When the
// calls arrive this example grows with them.
//
//	export HOARDDB_ADDR=localhost:7433 HOARDDB_ROOT_PASSWORD=PASSWORD HOARDDB_FINGERPRINT=SHA256:...
//	go run ./examples/blob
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
	files := client.Bucket(example.Database, "Files")
	_, err = client.CreateBucket(ctx, example.Database, "Files", []ring.FieldDecl{
		{Name: "Name", Type: "string"}, {Name: "Data", Type: "blobStore"}})
	example.Fail("creating the bucket", err)
	fmt.Println("declared a blobStore field: Data keeps a file's bytes beside the document")

	_, err = files.Upsert(ctx, "greeting", ring.Doc{"Name": "greeting.txt"}) // the document owns the blobs
	example.Fail("storing the document", err)
	stored, err := files.Field("greeting", "Data").Count(ctx) // the one blob call the ring has
	example.Fail("counting the blobs", err)
	fmt.Println("blob files counted:", stored)
	fmt.Println("the ring package has no blob put or get yet: a blobStore field takes a count")
}
