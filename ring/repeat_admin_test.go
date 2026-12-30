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
	"slices"
	"testing"

	ringwire "github.com/hoarddb/hoarddb-wire"
)

// TestEveryAdminVerbHasARepeatClass names the class of each RING_ADMIN verb and enumerates the
// verbs from ringwire.AdminCommands, so a verb added to the wire without a decision here fails
// this test instead of being sent once by accident.
func TestEveryAdminVerbHasARepeatClass(t *testing.T) {
	repeats := []string{ringwire.AdminCreateDatabase, ringwire.AdminCreateBucket, ringwire.AdminDescribeBucket, ringwire.AdminShowBuckets,
		ringwire.AdminShowDatabases, ringwire.AdminDescribeDatabase, ringwire.AdminDescribeNode, ringwire.AdminSeedingStatus, ringwire.AdminUpgradeStatus,
		ringwire.AdminShowUsers, ringwire.AdminDescribeUser, ringwire.AdminSyncDatabase,
		ringwire.AdminShowClusterSettings, ringwire.AdminShowMembers,
		ringwire.AdminDumpKeepalive, ringwire.AdminDumpClose}
	// A second dump_open opens a second session. alter_database is sent once: a repeat after an unknown outcome could answer "already at N" or
	// a refusal that hides the first result. The membership verbs change who the cluster is, the
	// seeding verbs act on a node's pull state, and the account verbs carry a drop sequence.
	// A repeated drop_database could drop a new database created under the name since the first one.
	// A second join_token or replace_node would make a second token.
	// create_global_index is sent once: a second one that meets the first still building counts under it.
	once := []string{ringwire.AdminCreateGlobalIndex, ringwire.AdminAlterBucket, ringwire.AdminAlterDatabase, ringwire.AdminDropBucket, ringwire.AdminDropDatabase, ringwire.AdminJoin, ringwire.AdminPromote,
		ringwire.AdminLeave, ringwire.AdminRemoveNode, ringwire.AdminReplaceNode, ringwire.AdminJoinToken, ringwire.AdminSeedingRetry, ringwire.AdminSeedingForget,
		ringwire.AdminCreateUser, ringwire.AdminAlterUser, ringwire.AdminDropUser, ringwire.AdminGrantRole, ringwire.AdminRevokeRole, ringwire.AdminFinalize, ringwire.AdminAlterCluster,
		ringwire.AdminDumpOpen}
	for _, cmd := range ringwire.AdminCommands() {
		inRepeats, inOnce := slices.Contains(repeats, cmd), slices.Contains(once, cmd)
		if inRepeats == inOnce {
			t.Errorf("%s has no repeat decision here (or two): add it to repeats or once", cmd)
		}
		if got := adminRepeats(cmd); got != inRepeats {
			t.Errorf("adminRepeats(%s) = %v, the decision here is %v", cmd, got, inRepeats)
		}
	}
	if len(repeats)+len(once) != len(ringwire.AdminCommands()) {
		t.Errorf("the decisions here name %d verbs and the wire has %d", len(repeats)+len(once), len(ringwire.AdminCommands()))
	}
	if adminRepeats("a_verb_added_later") {
		t.Error("an unknown verb is repeated; it must never be assumed safe")
	}
}

// TestEveryAdminWriteEndsUnknownOnUnavailable pins adminWrites for every RING_ADMIN verb: a
// write that ends on an answered UNAVAILABLE must be declared unknown (the driver's retry rule),
// and a verb dropped from adminWrites would silently answer IsUnknownOutcome false. The writes are
// every verb that is sent once plus the two creates that repeat; the rest are reads.
func TestEveryAdminWriteEndsUnknownOnUnavailable(t *testing.T) {
	writes := []string{ringwire.AdminCreateGlobalIndex, ringwire.AdminCreateDatabase, ringwire.AdminCreateBucket, ringwire.AdminAlterBucket, ringwire.AdminAlterDatabase,
		ringwire.AdminDropBucket, ringwire.AdminDropDatabase, ringwire.AdminJoin, ringwire.AdminPromote, ringwire.AdminLeave, ringwire.AdminRemoveNode,
		ringwire.AdminReplaceNode, ringwire.AdminJoinToken, ringwire.AdminSeedingRetry, ringwire.AdminSeedingForget, ringwire.AdminCreateUser,
		ringwire.AdminAlterUser, ringwire.AdminDropUser, ringwire.AdminGrantRole, ringwire.AdminRevokeRole, ringwire.AdminFinalize, ringwire.AdminAlterCluster}
	reads := []string{ringwire.AdminDescribeBucket, ringwire.AdminShowBuckets, ringwire.AdminShowDatabases,
		ringwire.AdminDescribeDatabase, ringwire.AdminDescribeNode, ringwire.AdminSeedingStatus, ringwire.AdminUpgradeStatus,
		ringwire.AdminShowUsers, ringwire.AdminDescribeUser, ringwire.AdminDumpOpen, ringwire.AdminDumpKeepalive, ringwire.AdminDumpClose,
		ringwire.AdminShowClusterSettings, ringwire.AdminShowMembers,
		ringwire.AdminSyncDatabase} // sync_database changes no state: it only waits for logs to reach disk
	for _, cmd := range ringwire.AdminCommands() {
		isWrite, isRead := slices.Contains(writes, cmd), slices.Contains(reads, cmd)
		if isWrite == isRead {
			t.Errorf("%s is not classed here as exactly one of write or read: add it to one list", cmd)
		}
		if got := adminWrites(cmd); got != isWrite {
			t.Errorf("adminWrites(%s) = %v, the decision here is %v: an answered UNAVAILABLE that ends a write must be unknown", cmd, got, isWrite)
		}
	}
	if len(writes)+len(reads) != len(ringwire.AdminCommands()) {
		t.Errorf("the decisions here name %d verbs and the wire has %d", len(writes)+len(reads), len(ringwire.AdminCommands()))
	}
}
