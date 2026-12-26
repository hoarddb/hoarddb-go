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
	"bytes"
	"context"
	"testing"

	"github.com/hoarddb/hoarddb-go/hoarddbwire"
)

// TestLeaveCancelSendsTheVectorBytes: CancelLeave sends the leave cancelled row byte for
// byte and returns its committed position and line.
func TestLeaveCancelSendsTheVectorBytes(t *testing.T) {
	checkMembershipCall(t, "ring admin: leave cancelled",
		MembershipResult{Epoch: 2, StateSeq: 9, Result: "node-b stays a member: the leave was cancelled and nothing moved. The copies made for it are deleted. Run 'nodes' to see the members."},
		func(ctx context.Context, client *Client) (MembershipResult, error) {
			return client.CancelLeave(ctx, "node-b")
		})
}

// checkAdminExchange sends one vector's request bytes and answers with its response bytes, so a
// test can hold a driver call to the frozen bytes.
func checkAdminExchange(t *testing.T, vector string, call func(context.Context, *Client) error) {
	t.Helper()
	wantRequest, response := membershipVector(t, vector)
	sent := make(chan hoarddbwire.Frame, 1)
	server := startFakeServer(t, func(conn *fakeConn, frame hoarddbwire.Frame) {
		sent <- frame
		conn.reply(frame, response)
	})
	client, err := Dial(testContext(t), server.options())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = client.Close() }()
	if err := call(testContext(t), client); err != nil {
		t.Fatalf("%s: %v", vector, err)
	}
	select {
	case frame := <-sent:
		if !bytes.Equal(frame.Payload, wantRequest) {
			t.Errorf("%s sent\n  %x\nand the vector's request is\n  %x", vector, frame.Payload, wantRequest)
		}
	default:
		t.Fatalf("%s sent no frame", vector)
	}
}

// TestAlterClusterSetsTwoSettings checks the multi-setting row, its row values and that the
// driver sends the canonical setting order.
func TestAlterClusterSetsTwoSettings(t *testing.T) {
	stepDown, interval := int64(3000), int64(1500)
	var got ClusterSettings
	checkAdminExchange(t, "ring admin: alter_cluster sets two settings", func(ctx context.Context, client *Client) error {
		var err error
		got, err = client.AlterCluster(ctx, ClusterChange{StepDownMS: &stepDown, ProbeIntervalMS: &interval})
		return err
	})
	if got.Node != "node-a" || got.StateSeq != 43 || len(got.Settings) != 8 {
		t.Fatalf("AlterCluster answered %+v", got)
	}
	if row := got.Settings[2]; row.Key != "step_down_ms" || row.Value != int64(3000) || row.Was != int64(2000) || row.Default != int64(2000) || row.Source != "set" {
		t.Errorf("step_down_ms row is %+v", row)
	}
	if row := got.Settings[5]; row.Key != "probe_interval_ms" || row.Value != int64(1500) || row.Was != int64(1000) || row.Source != "set" {
		t.Errorf("probe_interval_ms row is %+v", row)
	}
}

// TestAlterClusterResetAndShowClusterSettings checks the reset row (the caller's order is sorted
// to the canonical order) and the read of the applied settings.
func TestAlterClusterResetAndShowClusterSettings(t *testing.T) {
	var got ClusterSettings
	checkAdminExchange(t, "ring admin: alter_cluster resets a setting", func(ctx context.Context, client *Client) error {
		var err error
		got, err = client.AlterCluster(ctx, ClusterChange{Reset: []string{"probe_interval_ms", "step_down_ms"}})
		return err
	})
	if row := got.Settings[2]; row.Key != "step_down_ms" || row.Value != int64(2000) || row.Was != int64(3000) || row.Source != "default" {
		t.Errorf("reset step_down_ms row is %+v", row)
	}
	if row := got.Settings[5]; row.Key != "probe_interval_ms" || row.Value != int64(1000) || row.Was != int64(1500) {
		t.Errorf("reset probe_interval_ms row is %+v", row)
	}

	var shown ClusterSettings
	checkAdminExchange(t, "ring admin: show_cluster_settings", func(ctx context.Context, client *Client) error {
		var err error
		shown, err = client.ShowClusterSettings(ctx)
		return err
	})
	if shown.Node != "node-a" || shown.StateSeq != 41 || len(shown.Settings) != 8 {
		t.Fatalf("ShowClusterSettings answered %+v", shown)
	}
	if row := shown.Settings[0]; row.Key != "stale_reads" || row.Value != true || row.Default != false || row.Source != "set" || row.Was != nil {
		t.Errorf("stale_reads row is %+v", row)
	}
}

// TestShowMembersRows checks both show_members rows, including a down member's down_ms and the
// down_ms_minimum flag.
func TestShowMembersRows(t *testing.T) {
	for _, row := range []struct {
		vector string
		min    bool
	}{
		{"ring admin: show_members", false},
		{"ring admin: show_members from a node that started after the member went down", true},
	} {
		var got MemberList
		checkAdminExchange(t, row.vector, func(ctx context.Context, client *Client) error {
			var err error
			got, err = client.ShowMembers(ctx)
			return err
		})
		if got.NodeID != "node-a" || got.StateSeq != 41 || len(got.Members) != 3 {
			t.Fatalf("%s: ShowMembers answered %+v", row.vector, got)
		}
		if member := got.Members[1]; member.ID != "node-b" || member.State != "down" || member.DownMS != 250000 || member.DownMSMinimum != row.min {
			t.Errorf("%s: node-b row is %+v, want down_ms_minimum %t", row.vector, member, row.min)
		}
		if member := got.Members[0]; member.ID != "node-a" || member.State != "active" || member.DownMS != 0 {
			t.Errorf("%s: node-a row is %+v", row.vector, member)
		}
	}
}

// TestListSortSendsTheVectorBytesAndReadsScanned checks a sorted list sends the vector's request
// and reads the sorted page's count and cursor.
func TestListSortSendsTheVectorBytesAndReadsScanned(t *testing.T) {
	wantRequest, response := membershipVector(t, "ring list: sorted by one field, descending")
	sent := make(chan hoarddbwire.Frame, 1)
	server := startFakeServer(t, func(conn *fakeConn, frame hoarddbwire.Frame) {
		sent <- frame
		conn.reply(frame, response)
	})
	client, err := Dial(testContext(t), server.options())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = client.Close() }()
	page, err := client.Bucket("app", "User").List(testContext(t), nil, PageRequest{Sort: []SortKey{{Field: "Age", Direction: SortDescending}}, Limit: 2})
	if err != nil {
		t.Fatal(err)
	}
	if frame := <-sent; !bytes.Equal(frame.Payload, wantRequest) {
		t.Errorf("sorted list sent\n  %x\nand the vector's request is\n  %x", frame.Payload, wantRequest)
	}
	if page.Scanned != 4 || !page.More || len(page.Cursor) == 0 || len(page.Entries) != 2 {
		t.Errorf("sorted list page is %+v, want 2 entries, more, cursor and scanned 4", page)
	}
}
