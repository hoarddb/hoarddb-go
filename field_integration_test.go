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

package hoarddb_test

import (
	"fmt"
	"runtime"
	"testing"

	hoarddb "github.com/hoarddb/hoarddb-go"
)

// A field handle is a few strings: no I/O, no goroutine, and nothing kept per
// document, so a million documents' stores cost the client nothing until used.
func TestFieldHandlesDoNoIO(t *testing.T) {
	server := startServer(t)
	client, proxy := connectThroughProxy(t, server)
	users := client.Database("app").Bucket("User")
	before, goroutinesBefore, exchangesBefore := client.PoolStats(), runtime.NumGoroutine(), len(proxy.Exchanges())

	var kept *hoarddb.FieldStore
	for number := range 1_000_000 {
		kept = users.Field(fmt.Sprintf("user-%d", number%4096), "Purchases")
	}
	if kept == nil {
		t.Fatal("no handle")
	}
	if after := client.PoolStats(); after != before || len(proxy.Exchanges()) != exchangesBefore {
		t.Fatalf("PoolStats %+v -> %+v, %d -> %d requests; a handle must do no I/O", before, after, exchangesBefore, len(proxy.Exchanges()))
	}
	if goroutinesAfter := runtime.NumGoroutine(); goroutinesAfter > goroutinesBefore {
		t.Fatalf("%d goroutines before a million handles, %d after", goroutinesBefore, goroutinesAfter)
	}
	if allocations := testing.AllocsPerRun(1000, func() { kept = users.Field("ada", "Purchases") }); allocations > 1 {
		t.Fatalf("a field handle costs %v allocations; one small struct is the bound", allocations)
	}
	if size := reflectSize(kept); size > 64 {
		t.Fatalf("a field handle is %d bytes; a few tens of bytes is the bound", size)
	}
}
