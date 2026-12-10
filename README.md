# hoarddb-go: the Go driver for hoardDB

The Go driver for hoardDB. hoardDB is a distributed database where every document can carry its own queues, stacks, keyed stores and heaps. The driver connects to a hoardDB ring over TLS and checks the server's key before it sends anything.

- Pre-release: the API can still change.
- Needs Go 1.26 or later.
- `ring.Dial` in the package `github.com/hoarddb/hoarddb-go/ring` is the entry point.
- Licensed under Apache 2.0. See `LICENSE`.

```bash
go get github.com/hoarddb/hoarddb-go
```

## Quickstart

1. Build `hoarddb-server` from [github.com/hoarddb/hoarddb-server](https://github.com/hoarddb/hoarddb-server) and start it with a password:

```bash
HOARDDB_ROOT_PASSWORD='choose-a-long-password' hoarddb-server
```

It logs its key fingerprint on one line:

```text
{"msg":"TCP driver listener listening","address":"127.0.0.1:7433","fingerprint":"SHA256:8c63...2796", ...}
```

2. In a second terminal, set the password and the fingerprint. Copy the fingerprint whole, from `SHA256:` to the last character:

```bash
export HOARDDB_ROOT_PASSWORD='choose-a-long-password'
export HOARDDB_FINGERPRINT='SHA256:8c63...2796'
```

3. Make a module:

```bash
mkdir hello && cd hello && go mod init hello
```

4. Save this as `main.go`:

```go
package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"time"

	"github.com/hoarddb/hoarddb-bson/bson"

	"github.com/hoarddb/hoarddb-go/ring"
)

func main() {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	client, err := ring.Dial(ctx, ring.Options{
		Addr:        "localhost:7433",
		User:        "admin",
		Password:    os.Getenv("HOARDDB_ROOT_PASSWORD"),
		Fingerprint: os.Getenv("HOARDDB_FINGERPRINT"),
	})
	if err != nil {
		log.Fatal(err)
	}
	defer client.Close()

	if _, err := client.CreateDatabase(ctx, "app", 0); err != nil {
		log.Fatal(err)
	}
	if _, err := client.CreateBucket(ctx, "app", "User", []ring.FieldDecl{
		{Name: "Name", Type: "string"},
		{Name: "Purchases", Type: "fifoStore"},
	}); err != nil {
		log.Fatal(err)
	}

	ada := client.Bucket("app", "User").Entity("ada")
	if _, err := ada.Insert(ctx, ring.Doc{"Name": "Ada"}); err != nil {
		log.Fatal(err)
	}
	purchases := ada.Store("Purchases") // Ada's own queue
	if _, err := purchases.Push(ctx, bson.D{{Key: "item", Value: "coffee"}}); err != nil {
		log.Fatal(err)
	}
	profile, err := ada.Get(ctx)
	if err != nil {
		log.Fatal(err)
	}
	waiting, err := purchases.Count(ctx)
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println(profile.Lookup("Name").StringValue(), "has", waiting, "purchase")
}
```

5. Run it:

```bash
go mod tidy
go run .
```

It prints `Ada has 1 purchase`. A second run fails with `CONFLICT`, because the database `app` already exists.

## Store fields

A bucket declares fields, and a field can be a store. Every document gets its own: Ada's `Purchases` and Bob's `Purchases` are separate queues. `ada.Store("Purchases")` is a handle on Ada's queue; it sends nothing until you call a method on it.

| Field type | Calls on a store |
|---|---|
| `fifoStore`, `lifoStore` | `Push`, `PushMany`, `Pop`, `PopN`, `Peek`, `Claim`, `Ack`, `Release`, `Extend`, `LeaseGet` |
| `heapStore` | `PushHeap`, `PushHeapMany`, `PopN`, `Peek`, `PeekKeyed` |
| `hashStore`, `btreeStore` | `Put`, `PutMany`, `Inc`, `IncAfter`, `Take`, `Get` |

- `Count`, `List`, `Sum`, `SumBy`, `CountBy` and `Describe` work on any of these stores.
- A `blobStore` field can be declared and counted. The driver has no call that writes or reads its bytes.
- Every store call also exists on `Bucket`, with the document id and the field name as arguments (`users.Push(ctx, "ada", "Purchases", element)`).

## Other calls

- **Databases and buckets:** `CreateDatabase`, `ShowDatabases`, `DescribeDatabase`, `AlterDatabase`, `CreateBucket`, `AlterBucket`, `DropBucket`, `DescribeBucket`, `ShowBuckets`.
- **Documents:** `Insert`, `Upsert`, `Update`, `Delete`, `Get`, `GetFields` on an entity or a bucket; `GetMany` on the client.
- **Batches:** `NewBatch` sends many writes at once, one frame per node that owns some of them. It is not a transaction, and operations on different documents are not ordered. A frame carries at most 255 operations, so a larger batch goes as several frames. `WithRequestID` works on a batch only when one frame carries all of it: at most 255 operations, all owned by one node.
- **Users:** `CreateUser`, `AlterUser`, `DropUser`, `GrantRole`, `RevokeRole`, `ShowUsers`, `DescribeUser`.
- **Cluster:** `Topology`, `DescribeNode`, `Join`, `Promote`, `Leave`, `RemoveNode`, `ReplaceNode`, `Finalize`.

## Trusting a server

The driver sends nothing, your password included, before it has checked the server's key. `ring.Dial` checks, in order:

1. `Options.Fingerprint`, and `Options.Fingerprints` for more nodes. Every node that answers must match one.
2. With no pin, `Options.KnownServers`: the file `~/.hoarddb/known_servers`, which the `hoarddb` command-line tool writes when you trust a server there.
3. `Options.Insecure` skips the check. Use it only for a server on your own machine.

`examples/trust` shows the same connection written out. From a clone of this repository:

```bash
export HOARDDB_ADDR='localhost:7433'
go run ./examples/trust
```

It prints `connected: hoardDB <version> on localhost:7433, 1 member(s), serving ok`.

## Things to know

- **Share one `Client`.** It is safe across goroutines and keeps up to 8 connections per node (`Options.PoolSize`).
- **Set a deadline on every call.** Without one, `Options.RequestTimeout` (30 seconds) applies.
- **The driver retries some failures for you,** always under the same request id. If `ring.IsUnknownOutcome(err)` is true, the write may or may not have happened. Read the data back, or retry with the same `WithRequestID`.
- **Pin every node in a cluster.** List their fingerprints in `Options.Fingerprints` so the client can talk to each one directly.

## Examples

`examples/` holds one runnable program per store type: `fifo`, `lifo`, `hash`, `btree` and `heap`, plus `fields`, `upsert`, `alter`, `consume`, `errors`, `placement` and `trust`. Each needs a running server and these variables:

```bash
export HOARDDB_ADDR=localhost:7433
go run ./examples/fifo
```

## More

- [API guide](handbook/api-go.md)
- [Errors](handbook/errors.md)
- [Trusting a server](handbook/trust.md)
- Package reference: `go doc github.com/hoarddb/hoarddb-go/ring`

## Licence

Apache 2.0. See `LICENSE`.
