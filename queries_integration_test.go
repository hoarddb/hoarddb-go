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
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"

	hoarddb "github.com/hoarddb/hoarddb-go"
	"github.com/hoarddb/hoarddb-go/hoarddbwire"
	"github.com/hoarddb/hoarddb-go/internal/codec"
	"github.com/hoarddb/hoarddb-go/internal/servertest"
)

// Real-server tests of queries (handbook/build-go.md step 8). Each starts its
// own server and needs HOARDDB_SERVER_BIN.

// connectThroughProxy connects a client to server through a relay that records
// the frames the driver sends, so a test can say how many requests a query
// took and what each asked for.
func connectThroughProxy(t *testing.T, server *servertest.Server, opts ...hoarddb.Option) (*hoarddb.Client, *servertest.Proxy) {
	t.Helper()
	proxy := servertest.StartProxy(t, server)
	uri := fmt.Sprintf("hoarddb://%s:%s@%s/?fingerprint=%s", server.User, server.Password, proxy.Address, proxy.Fingerprint)
	return mustConnect(t, uri, opts...), proxy
}

// The attempts per page are capped at log2(PageSize)+1: a server that refuses
// every size ends the cursor after exactly that many requests. The fake turns a
// runaway into a different error after 100 requests so the test fails instead
// of hanging.
func TestCursorHalvingIsCappedPerPage(t *testing.T) {
	var asked []int64
	server := startFake(t, serveFrames(func(c *fakeConn, request hoarddbwire.Frame, _ int) bool {
		var scan hoarddbwire.ScanRequest
		if err := codec.Unmarshal(request.Payload, &scan); err != nil {
			t.Error(err)
			return false
		}
		asked = append(asked, scan.Limit)
		if len(asked) > 100 {
			c.errorFrame(request, int32(hoarddbwire.CodeInternal), "runaway: the cursor kept asking")
			return true
		}
		c.errorWith(request, map[string]any{"code": int32(hoarddbwire.CodeResultTooLarge), "message": "too big", "max_result_bytes": int64(1048576)})
		return true
	}))
	client := mustConnect(t, server.uri())
	_, err := client.Database("app").Bucket("people").Find(testContext(t), nil, hoarddb.PageSize(100))
	if !errors.Is(err, hoarddb.ErrResultTooLarge) {
		t.Fatalf("Find = %v, want ErrResultTooLarge", err)
	}
	if want := []int64{100, 50, 25, 12, 6, 3, 1}; !slices.Equal(asked, want) {
		t.Fatalf("page sizes asked %v, want %v: log2(100)+1 = 7 attempts, down to 1 document", asked, want)
	}
	if !strings.Contains(err.Error(), "100") || !strings.Contains(err.Error(), "1 document") {
		t.Fatalf("the message should name the first size and the last: %v", err)
	}
}
