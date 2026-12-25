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

package ring

import (
	"context"
	"strings"
	"sync/atomic"
	"testing"

	ringwire "github.com/hoarddb/hoarddb-wire"

	"github.com/hoarddb/hoarddb-go/hoarddbwire"
)

// TestAlterBucketRefusesWhatAnAlterCannotAdd: an alter carries a field's name, type and "of"
// and nothing else, so an added field's aggregates or expiry path never reached the server
// while AlterBucket returned the altered bucket. The program then read sums that were never
// kept, or kept elements it believed were expiring. The alter is now refused before it is sent.
func TestAlterBucketRefusesWhatAnAlterCannotAdd(t *testing.T) {
	cases := map[string]struct {
		field FieldDecl
		names string
	}{
		"aggregates":  {FieldDecl{Name: "Orders", Type: "fifoStore", Aggregates: []AggregateDecl{{Kind: "sum", Field: "cents"}}}, "aggregates"},
		"expiry path": {FieldDecl{Name: "Feed", Type: "lifoStore", ExpirePath: "until"}, "ExpirePath"},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			var alters atomic.Int32
			server := startFakeServer(t, func(conn *fakeConn, frame hoarddbwire.Frame) {
				if frame.Op != hoarddbwire.OpRingAdmin {
					return
				}
				request, err := ringwire.DecodeRingAdmin(frame.Payload)
				if err != nil {
					t.Error(err)
					return
				}
				if request.Cmd == ringwire.AdminAlterBucket {
					alters.Add(1)
				}
				adminReplyFrame(t, conn, frame, ringwire.RingAdminReply{Cmd: request.Cmd, BucketID: 41, State: "active", DeclVersion: 2, SchemaVersionSeen: 2,
					Fields: []ringwire.RingAdminReplyField{{ID: 1, Name: "_id_", Type: "string"}, {ID: 2, Name: tc.field.Name, Type: tc.field.Type}}})
			})
			client := dialFake(t, server)

			_, err := client.AlterBucket(context.Background(), "app", "User", AlterChange{Add: []FieldDecl{tc.field}})
			if err == nil {
				t.Fatalf("AlterBucket returned success for a field whose %s it did not send", name)
			}
			if !strings.Contains(err.Error(), tc.field.Name) || !strings.Contains(err.Error(), tc.names) {
				t.Errorf("error = %q, want it to name field %q and %q", err, tc.field.Name, tc.names)
			}
			if sent := alters.Load(); sent != 0 {
				t.Errorf("%d alter requests were sent, want none", sent)
			}
		})
	}
}
