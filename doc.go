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

// Package hoarddb is the root of the Go driver for hoardDB. It declares
// nothing: the driver is package ring.
//
//	import "github.com/hoarddb/hoarddb-go/ring"
//
//	client, err := ring.Dial(ctx, ring.Options{
//		Addr:        "localhost:7433",
//		User:        "admin",
//		Password:    os.Getenv("HOARDDB_ROOT_PASSWORD"),
//		Fingerprint: os.Getenv("HOARDDB_FINGERPRINT"),
//	})
//
// Read it with:
//
//	go doc github.com/hoarddb/hoarddb-go/ring
//
// README.md has a quickstart that runs, and examples/ holds one program per
// store type.
package hoarddb
