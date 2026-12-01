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
	mathrand "math/rand/v2"
	"reflect"
	"slices"
	"testing"
)

// planTestKeys builds keys 0..n-1 whose copy sets come from copiesFor.
func planTestKeys(n int, copiesFor func(index int) []string) []planKey {
	keys := make([]planKey, n)
	for index := range keys {
		keys[index] = planKey{index: index, copies: copiesFor(index)}
	}
	return keys
}

// oneCopyOf is the copy set of a key one member holds at RF 1.
func oneCopyOf(member string) []string { return []string{member} }

// planTestUsable is a usable that accepts every member but refused.
func planTestUsable(refused ...string) func(member string) bool {
	return func(member string) bool { return !slices.Contains(refused, member) }
}

// planIndexes is the ascending index list 0..n-1.
func planIndexes(n int) []int {
	indexes := make([]int, n)
	for i := range indexes {
		indexes[i] = i
	}
	return indexes
}

// planCyclingOwners gives key index the owner owners[index%len(owners)].
func planCyclingOwners(owners []string) func(index int) []string {
	return func(index int) []string { return oneCopyOf(owners[index%len(owners)]) }
}

func TestASmallBatchIsOneFrameToTheDialledNode(t *testing.T) {
	keys := planTestKeys(15, planCyclingOwners([]string{"node-a", "node-b", "node-c"}))
	plan := planFrames(keys, 16, planTestUsable(), nil)
	want := []planFrame{{member: "", keys: planIndexes(15)}}
	if !reflect.DeepEqual(plan.frames, want) {
		t.Fatalf("15 keys at splitMin 16 made %+v, want one un-routed frame %+v", plan.frames, want)
	}
	if len(plan.unreachable) != 0 {
		t.Fatalf("unreachable %v, want none", plan.unreachable)
	}
}

func TestABatchIsSplitByOwnerInRequestOrder(t *testing.T) {
	keys := planTestKeys(20, planCyclingOwners([]string{"node-a", "node-b", "node-c"}))
	plan := planFrames(keys, 16, planTestUsable(), nil)
	want := []planFrame{
		{member: "node-a", keys: []int{0, 3, 6, 9, 12, 15, 18}},
		{member: "node-b", keys: []int{1, 4, 7, 10, 13, 16, 19}},
		{member: "node-c", keys: []int{2, 5, 8, 11, 14, 17}},
	}
	if !reflect.DeepEqual(plan.frames, want) {
		t.Fatalf("20 keys at splitMin 16 made %+v, want %+v", plan.frames, want)
	}
	if len(plan.unreachable) != 0 {
		t.Fatalf("unreachable %v, want none", plan.unreachable)
	}
}

func TestAKeyWithNoCopiesGoesToTheDialledNode(t *testing.T) {
	keyless := func(index int) []string {
		if index == 5 {
			return nil
		}
		return oneCopyOf([]string{"node-a", "node-b", "node-c"}[index%3])
	}
	keys := planTestKeys(20, keyless)
	plan := planFrames(keys, 16, planTestUsable(), nil)
	want := []planFrame{
		{member: "node-a", keys: []int{0, 3, 6, 9, 12, 15, 18}},
		{member: "node-b", keys: []int{1, 4, 7, 10, 13, 16, 19}},
		{member: "node-c", keys: []int{2, 8, 11, 14, 17}},
		{member: "", keys: []int{5}},
	}
	if !reflect.DeepEqual(plan.frames, want) {
		t.Fatalf("a key with no copies made %+v, want it in the un-routed frame last, %+v", plan.frames, want)
	}
	if len(plan.unreachable) != 0 {
		t.Fatalf("unreachable %v, want none", plan.unreachable)
	}
}

func TestAKeyWhoseOwnerIsNotUsableGoesToTheNextCopy(t *testing.T) {
	keys := planTestKeys(4, func(int) []string { return []string{"node-a", "node-b"} })
	plan := planFrames(keys, 2, planTestUsable("node-a"), nil)
	want := []planFrame{{member: "node-b", keys: planIndexes(4)}}
	if !reflect.DeepEqual(plan.frames, want) {
		t.Fatalf("an unusable owner made %+v, want the next copy per key, %+v", plan.frames, want)
	}
	if len(plan.unreachable) != 0 {
		t.Fatalf("unreachable %v, want none", plan.unreachable)
	}
}

// planRingCopies gives key index the three members that follow each other on a ring of five,
// starting at members[index%5]: the copy sets of five nodes at RF 3.
func planRingCopies(members []string) func(index int) []string {
	return func(index int) []string {
		first := index % len(members)
		return []string{members[first], members[(first+1)%len(members)], members[(first+2)%len(members)]}
	}
}

// planLocalKeys marks every key as sent with Local.
func planLocalKeys(keys []planKey) []planKey {
	for index := range keys {
		keys[index].local = true
	}
	return keys
}

// TestLocalKeysAreCoveredByTheFewestMembers: keys sent with Local may be answered by any copy, so
// they are grouped by copy holder and fewer frames cover them than one per owner.
func TestLocalKeysAreCoveredByTheFewestMembers(t *testing.T) {
	members := []string{"node-a", "node-b", "node-c", "node-d", "node-e"}
	keys := planLocalKeys(planTestKeys(30, planRingCopies(members)))
	plan := planFrames(keys, 16, planTestUsable(), nil)
	if len(plan.frames) > 3 {
		t.Fatalf("30 local keys on five members at RF 3 made %d frames, want at most 3: %+v", len(plan.frames), plan.frames)
	}
	placed := 0
	for _, frame := range plan.frames {
		if !slices.IsSorted(frame.keys) {
			t.Fatalf("the keys of the frame for %s are not ascending: %v", frame.member, frame.keys)
		}
		for _, index := range frame.keys {
			placed++
			if !slices.Contains(keys[index].copies, frame.member) {
				t.Fatalf("key %d went to %q, which is not one of its copies %v", index, frame.member, keys[index].copies)
			}
		}
	}
	if placed != len(keys) || len(plan.unreachable) != 0 {
		t.Fatalf("%d of %d keys placed, unreachable %v", placed, len(keys), plan.unreachable)
	}
}

// TestLocalKeysTieBreakOnTheSmallestMemberID: when two members cover the same number of local
// keys the smaller id is taken, so every driver makes the same plan from the same view.
func TestLocalKeysTieBreakOnTheSmallestMemberID(t *testing.T) {
	keys := planLocalKeys(planTestKeys(4, func(int) []string { return []string{"node-c", "node-b"} }))
	plan := planFrames(keys, 2, planTestUsable(), nil)
	want := []planFrame{{member: "node-b", keys: planIndexes(4)}}
	if !reflect.DeepEqual(plan.frames, want) {
		t.Fatalf("a tie between node-b and node-c made %+v, want %+v", plan.frames, want)
	}
	// A local key none of whose copies is usable goes to the dialled node.
	plan = planFrames(keys, 2, planTestUsable("node-b", "node-c"), nil)
	want = []planFrame{{member: "", keys: planIndexes(4)}}
	if !reflect.DeepEqual(plan.frames, want) {
		t.Fatalf("local keys with no usable copy made %+v, want the un-routed frame %+v", plan.frames, want)
	}
}

// TestLocalAndPlainKeysOfOneMemberShareItsFrame: a member gets one frame, with the keys it owns
// and the local keys it was chosen for together, in request order.
func TestLocalAndPlainKeysOfOneMemberShareItsFrame(t *testing.T) {
	keys := []planKey{
		{index: 0, copies: []string{"node-b", "node-a"}, local: true},
		{index: 1, copies: []string{"node-a", "node-b"}},
		{index: 2, copies: []string{"node-c", "node-a"}, local: true},
		{index: 3, copies: []string{"node-c", "node-a"}},
	}
	plan := planFrames(keys, 2, planTestUsable(), nil)
	want := []planFrame{{member: "node-a", keys: []int{0, 1, 2}}, {member: "node-c", keys: []int{3}}}
	if !reflect.DeepEqual(plan.frames, want) {
		t.Fatalf("mixed local and plain keys made %+v, want %+v", plan.frames, want)
	}
}

// planFiveMembers is the member list of a view of five nodes, as rule 6 gets it.
var planFiveMembers = []string{"node-a", "node-b", "node-c", "node-d", "node-e"}

// TestAnUnusableOwnersKeysGoToTheNextCopyNeverPastRF: a member this client cannot use is skipped
// for the next name of the copy set, and the copy set is where it ends: a member that holds no
// copy is never asked for the key while the dialled node can forward it.
func TestAnUnusableOwnersKeysGoToTheNextCopyNeverPastRF(t *testing.T) {
	keys := planTestKeys(4, func(int) []string { return []string{"node-a", "node-b"} }) // RF 2; node-c ranks third
	plan := planFrames(keys, 2, planTestUsable("node-a"), planFiveMembers)
	want := []planFrame{{member: "node-b", keys: planIndexes(4)}}
	if !reflect.DeepEqual(plan.frames, want) || len(plan.unreachable) != 0 {
		t.Fatalf("an unusable owner made %+v (unreachable %v), want the second copy, %+v", plan.frames, plan.unreachable, want)
	}
	plan = planFrames(keys, 2, planTestUsable("node-a", "node-b"), planFiveMembers)
	want = []planFrame{{member: "", keys: planIndexes(4)}}
	if !reflect.DeepEqual(plan.frames, want) || len(plan.unreachable) != 0 {
		t.Fatalf("two unusable copies made %+v (unreachable %v), want the dialled node and never the third-ranked member, %+v", plan.frames, plan.unreachable, want)
	}
}

// TestWithNoUsableCopyAndNoDialledNodeTheSmallestUsableMemberCarriesTheKeys: when the dialled node
// cannot be used either, any member can still forward, and the smallest usable id is the one
// every driver picks.
func TestWithNoUsableCopyAndNoDialledNodeTheSmallestUsableMemberCarriesTheKeys(t *testing.T) {
	keys := planTestKeys(4, func(index int) []string {
		if index == 3 {
			return []string{"node-d", "node-e"} // a key node-d owns shares node-d's frame with the keys moved to it
		}
		return []string{"node-a", "node-b"}
	})
	plan := planFrames(keys, 2, planTestUsable("node-a", "node-b", "node-c", ""), []string{"node-e", "node-d", "node-c", "node-b", "node-a"})
	want := []planFrame{{member: "node-d", keys: planIndexes(4)}}
	if !reflect.DeepEqual(plan.frames, want) || len(plan.unreachable) != 0 {
		t.Fatalf("no usable copy and no dialled node made %+v (unreachable %v), want %+v", plan.frames, plan.unreachable, want)
	}
	// Under the threshold the one frame is the dialled node's, and it moves the same way.
	plan = planFrames(keys, 16, planTestUsable("node-a", "node-b", "node-c", ""), planFiveMembers)
	if !reflect.DeepEqual(plan.frames, want) || len(plan.unreachable) != 0 {
		t.Fatalf("a small batch with no dialled node made %+v (unreachable %v), want %+v", plan.frames, plan.unreachable, want)
	}
}

// TestWithNothingUsableTheKeysAreUnreachable: with no member usable there is no frame to send, and
// the keys are named so the caller can be told.
func TestWithNothingUsableTheKeysAreUnreachable(t *testing.T) {
	keys := planTestKeys(4, func(int) []string { return []string{"node-a", "node-b"} })
	plan := planFrames(keys, 2, func(string) bool { return false }, planFiveMembers)
	if len(plan.frames) != 0 || !reflect.DeepEqual(plan.unreachable, planIndexes(4)) {
		t.Fatalf("nothing usable made frames %+v and unreachable %v, want no frame and every key unreachable", plan.frames, plan.unreachable)
	}
}

// TestPlanFramesPlacesEveryKeyExactlyOnce: over random calls (up to 700 keys, so a member gets
// more than one frame's worth; local and plain keys mixed; copy sets of 0 to 3 names; any member
// and the dialled node unusable at random) the plan is a partition of the keys, and every key is
// where the rules put it. A key planned twice would be read twice and one planned never would be
// answered with nothing, so this is the property the answers of a get-many rest on.
func TestPlanFramesPlacesEveryKeyExactlyOnce(t *testing.T) {
	random := mathrand.New(mathrand.NewPCG(48, 2026))
	for round := range 3000 {
		keys := make([]planKey, random.IntN(700))
		for index := range keys {
			var copies []string
			for _, place := range random.Perm(len(planFiveMembers))[:random.IntN(4)] {
				copies = append(copies, planFiveMembers[place])
			}
			keys[index] = planKey{index: index, copies: copies, local: random.IntN(3) == 0}
		}
		unusable := map[string]bool{}
		for _, member := range append([]string{""}, planFiveMembers...) {
			unusable[member] = random.IntN(4) == 0
		}
		usable := func(member string) bool { return !unusable[member] }
		splitMin := 1 + random.IntN(20)
		plan := planFrames(keys, splitMin, usable, planFiveMembers)

		stand, anyUsable := smallestUsable(planFiveMembers, usable)
		placedAt := make(map[int]string, len(keys))
		times := make([]int, len(keys))
		for place, frame := range plan.frames {
			if len(frame.keys) == 0 || !slices.IsSorted(frame.keys) {
				t.Fatalf("round %d: the frame for %q has keys %v, want some, ascending", round, frame.member, frame.keys)
			}
			if !usable(frame.member) {
				t.Fatalf("round %d: a frame for %q, which is not usable", round, frame.member)
			}
			if place > 0 && planMemberOrder(plan.frames[place-1].member, frame.member) >= 0 {
				t.Fatalf("round %d: frames out of order: %q before %q", round, plan.frames[place-1].member, frame.member)
			}
			for _, index := range frame.keys {
				times[index]++
				placedAt[index] = frame.member
			}
		}
		if !slices.IsSorted(plan.unreachable) {
			t.Fatalf("round %d: unreachable %v is not ascending", round, plan.unreachable)
		}
		for _, index := range plan.unreachable {
			times[index]++
			if usable("") || anyUsable {
				t.Fatalf("round %d: key %d is unreachable while a node is usable", round, index)
			}
		}
		for index, count := range times {
			if count != 1 {
				t.Fatalf("round %d: key %d is placed %d times, want exactly once (%d keys, splitMin %d, unusable %v)", round, index, count, len(keys), splitMin, unusable)
			}
		}
		// Where a key with no usable copy, and every key of a call under the threshold, ends up.
		fallback, reachable := "", usable("")
		if !reachable && anyUsable {
			fallback, reachable = stand, true
		}
		for index, key := range keys {
			member, placed := placedAt[index]
			if !placed {
				continue // unreachable, checked above
			}
			var usableCopies []string
			for _, holder := range key.copies {
				if usable(holder) {
					usableCopies = append(usableCopies, holder)
				}
			}
			switch {
			case len(keys) < splitMin || len(usableCopies) == 0:
				if !reachable || member != fallback {
					t.Fatalf("round %d: key %d with no usable copy (or under the threshold) is at %q, want %q", round, index, member, fallback)
				}
			case key.local:
				// A local key may also sit with the member that stands in for the dialled node,
				// when that member is one of its copies: then it is simply at a copy.
				if !slices.Contains(usableCopies, member) {
					t.Fatalf("round %d: local key %d is at %q, which is not one of its usable copies %v", round, index, member, usableCopies)
				}
			case member != usableCopies[0]:
				t.Fatalf("round %d: key %d is at %q, want its first usable copy %q", round, index, member, usableCopies[0])
			}
		}
	}
}
