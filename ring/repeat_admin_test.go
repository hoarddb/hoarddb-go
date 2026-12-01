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
		ringwire.AdminShowDatabases, ringwire.AdminDescribeDatabase, ringwire.AdminDescribeNode, ringwire.AdminSeedingStatus,
		ringwire.AdminShowUsers, ringwire.AdminDescribeUser}
	// alter_database is sent once: a repeat after an unknown outcome could answer "already at N" or
	// a refusal that hides the first result. The membership verbs change who the cluster is, the
	// seeding verbs act on a node's pull state, and the account verbs carry a drop sequence.
	once := []string{ringwire.AdminAlterBucket, ringwire.AdminAlterDatabase, ringwire.AdminDropBucket, ringwire.AdminJoin, ringwire.AdminPromote,
		ringwire.AdminLeave, ringwire.AdminRemoveNode, ringwire.AdminReplaceNode, ringwire.AdminSeedingRetry, ringwire.AdminSeedingForget,
		ringwire.AdminCreateUser, ringwire.AdminAlterUser, ringwire.AdminDropUser, ringwire.AdminGrantRole, ringwire.AdminRevokeRole}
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
