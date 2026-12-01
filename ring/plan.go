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
	"cmp"
	"slices"
)

// getManySplitMin is the fewest keys a GetMany must hold before the driver splits it by owner.
// Measured on clusters of 3 and 5 nodes at replication factors 1 and 3: splitting by owner was
// faster at every batch from 2 to 255 keys.
const getManySplitMin = 2

// planKey is one key of a get-many as the plan sees it: the key's place in the caller's list, the
// member ids of its copy set best first with the members the cluster marks down removed, and
// whether it was sent with [Key.Local].
type planKey struct {
	index  int
	copies []string
	local  bool
}

// planFrame is the keys one frame carries and the member that should answer it; member "" is the
// dialled node, un-routed.
type planFrame struct {
	member string
	keys   []int
}

// framePlan is what [planFrames] made of one get-many call.
type framePlan struct {
	// frames are the frames to send, ordered by member id ascending with "" last, and the keys
	// ascending inside a frame.
	frames []planFrame
	// unreachable are the keys no frame could carry.
	unreachable []int
}

// planFrames turns the keys of one get-many into the frames that carry them. A call under splitMin
// keys is one frame to the dialled node. From splitMin up, a key that was not sent with Local goes
// to the first member of its copy set that usable accepts, and to the dialled node when there is
// none; the keys sent with Local are then covered with as few members as their copy sets allow
// (placeLocalKeys). The function has no connection, no clock and no Client, so the other drivers
// can share its rules through the committed routing vectors.
//
// usable says whether this client can use a member for the call, and is asked about "" for the
// dialled node. The dialled node carries its keys only while it is usable: otherwise they move to
// the usable member with the smallest id among members, the ids of every member of the view,
// which forwards them as the dialled node would have; and with no member usable they are
// unreachable. A key is never sent to a member outside its copy set while the dialled node can
// take it.
func planFrames(keys []planKey, splitMin int, usable func(member string) bool, members []string) framePlan {
	keysByMember := make(map[string][]int)
	switch {
	case len(keys) == 0: // a call of no keys has no frame
	case len(keys) < splitMin:
		keysByMember[""] = planKeyIndexes(keys)
	default:
		var local []planKey
		for _, key := range keys {
			if key.local {
				local = append(local, key)
				continue
			}
			member := keyPlanMember(key, usable)
			keysByMember[member] = append(keysByMember[member], key.index)
		}
		placeLocalKeys(local, usable, keysByMember)
	}
	var plan framePlan
	if dialled := keysByMember[""]; len(dialled) > 0 && !usable("") {
		delete(keysByMember, "")
		if stand, ok := smallestUsable(members, usable); ok {
			keysByMember[stand] = append(keysByMember[stand], dialled...)
		} else {
			plan.unreachable = dialled
			slices.Sort(plan.unreachable)
		}
	}
	carriers := make([]string, 0, len(keysByMember))
	for member := range keysByMember {
		carriers = append(carriers, member)
	}
	slices.SortFunc(carriers, planMemberOrder)
	for _, member := range carriers {
		slices.Sort(keysByMember[member]) // local and moved keys were added after the member's own
		plan.frames = append(plan.frames, planFrame{member: member, keys: keysByMember[member]})
	}
	return plan
}

// smallestUsable is the usable member with the smallest id (byte order), and whether there is one.
func smallestUsable(members []string, usable func(member string) bool) (string, bool) {
	smallest, found := "", false
	for _, member := range members {
		if usable(member) && (!found || member < smallest) {
			smallest, found = member, true
		}
	}
	return smallest, found
}

// placeLocalKeys adds the keys sent with Local to keysByMember. Any copy may answer such a key, so
// the keys are covered greedily: the member that is a usable copy of the most keys still unplaced
// takes them all, and so on until none is left. A tie goes to the smallest member id (byte order),
// which makes the plan the same in every driver. A key with no usable copy goes to the dialled
// node, "".
func placeLocalKeys(local []planKey, usable func(member string) bool, keysByMember map[string][]int) {
	unplaced := make([]planKey, 0, len(local))
	for _, key := range local {
		if keyPlanMember(key, usable) == "" {
			keysByMember[""] = append(keysByMember[""], key.index)
			continue
		}
		unplaced = append(unplaced, key)
	}
	for len(unplaced) > 0 {
		covers := make(map[string]int)
		for _, key := range unplaced {
			for _, member := range key.copies {
				if usable(member) {
					covers[member]++
				}
			}
		}
		chosen := ""
		for member, count := range covers {
			if chosen == "" || count > covers[chosen] || (count == covers[chosen] && member < chosen) {
				chosen = member
			}
		}
		rest := unplaced[:0]
		for _, key := range unplaced {
			if slices.Contains(key.copies, chosen) {
				keysByMember[chosen] = append(keysByMember[chosen], key.index)
				continue
			}
			rest = append(rest, key)
		}
		unplaced = rest
	}
}

// planKeyIndexes is the indexes of keys in the caller's order.
func planKeyIndexes(keys []planKey) []int {
	indexes := make([]int, 0, len(keys))
	for _, key := range keys {
		indexes = append(indexes, key.index)
	}
	return indexes
}

// keyPlanMember is the member a key is sent to: the first of its copy set usable accepts, or "" for
// the dialled node when there is none, and also when the copy set is empty because the key's
// database is not in the client's view or every member of the set is down.
func keyPlanMember(key planKey, usable func(member string) bool) string {
	for _, member := range key.copies {
		if usable(member) {
			return member
		}
	}
	return ""
}

// planMemberOrder orders frames by member id ascending with the dialled node, "", last.
func planMemberOrder(a, b string) int {
	switch {
	case a == b:
		return 0
	case a == "":
		return 1
	case b == "":
		return -1
	}
	return cmp.Compare(a, b)
}
