# hoardDB Go client

The Go driver for hoardDB, a database where each document can carry its own queues, stacks, heaps and maps.
Pre-release: the API can still change.

    go get github.com/hoarddb/hoarddb-go

You need Go 1.26 or later.

## Quick start

### 1. Start a server

Build `hoarddb-server` from
[hoarddb-server](https://github.com/hoarddb/hoarddb-server), then run it:

    HOARDDB_ROOT_PASSWORD='choose-a-long-password' hoarddb-server

The server logs a fingerprint when it starts:

    {"msg":"TCP driver listener listening","address":"127.0.0.1:7433","fingerprint":"SHA256:8c63...2796", ...}

### 2. Set the password and fingerprint

In another shell, copy the whole fingerprint from that line:

    export HOARDDB_ROOT_PASSWORD='choose-a-long-password'
    export HOARDDB_FINGERPRINT='SHA256:8c63...2796'

The driver uses the fingerprint to check it is talking to your server.

### 3. Write and read

    mkdir hello && cd hello && go mod init hello

Save this as `main.go`:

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

Then run it:

    go mod tidy
    go run .
    Ada has 1 purchase

Running it twice fails with `CONFLICT`, because `app` already exists.

## Store fields

A bucket declares fields, and a field can be a store. Every document gets its
own: Ada's `Purchases` and Bob's `Purchases` are separate queues.

| Field type | Calls |
|---|---|
| `fifoStore`, `lifoStore` | `Push`, `PushMany`, `Pop`, `PopN`, `Peek`, `Claim`, `Ack`, `Release`, `Extend` |
| `heapStore` | `PushHeap`, `PopN`, `Peek`, `PeekKeyed`, `StoreGet` |
| `hashStore`, `btreeStore` | `Put`, `PutMany`, `Inc`, `Take`, `StoreGet` |

Use `StoreCount` on any store. Use `StoreList` on any of the stores in this table.

## Other calls

- **Databases and buckets:** `CreateDatabase`, `ShowDatabases`, `DescribeDatabase`,
  `CreateBucket`, `AlterBucket`, `DropBucket`, `DescribeBucket`, `ShowBuckets`
- **Documents:** `Insert`, `Upsert`, `Update`, `Delete`, `Get`, `GetFields`,
  `GetMany`, `List`, `Count`
- **Batches:** `NewBatch` sends up to 255 writes at once. It is not a transaction.
- **Users:** `CreateUser`, `AlterUser`, `DropUser`, `GrantRole`, `RevokeRole`,
  `ShowUsers`, `DescribeUser`

## Things to know

**Share one `Client`.** It is safe across goroutines and keeps up to 8
connections per node (`Options.PoolSize`). The server allows 64 per source
address by default.

**Set a deadline on every call.** Without one, `Options.RequestTimeout`
(30 seconds) applies.

**The driver retries some failures for you.** If `ring.IsUnknownOutcome(err)` is true, the
write may or may not have happened. Read the data back, or retry with the same
`WithRequestID`.

**Pin every node in a cluster.** List their fingerprints in
`Options.Fingerprints` so the client can talk to each one directly.

## More

- [API guide](handbook/api-go.md)
- [Errors](handbook/errors.md)
- [Trusting a server](handbook/trust.md)
- Package reference: `go doc github.com/hoarddb/hoarddb-go/ring`

Licensed under Apache 2.0. See `LICENSE`.
