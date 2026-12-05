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
	"errors"
	"fmt"
	"testing"
	"time"

	ringwire "github.com/hoarddb/hoarddb-wire"
)

// TestEveryWriteClassHasARepeatKind: every write class, store verb and update operator of the
// wire module is named here with how it may be sent again after a refusal that passes by itself.
// A class this driver does not know is never assumed safe to repeat.
func TestEveryWriteClassHasARepeatKind(t *testing.T) {
	storeVerb := func(verbs ...byte) ringwire.Op {
		op := ringwire.Op{Class: ringwire.OpStoreVerb}
		for _, verb := range verbs {
			op.Fields = append(op.Fields, ringwire.FieldOp{Verb: verb})
		}
		return op
	}
	update := func(codes ...byte) ringwire.Op {
		op := ringwire.Op{Class: ringwire.OpUpdate}
		for _, code := range codes {
			op.Fields = append(op.Fields, ringwire.FieldOp{OpCode: code})
		}
		return op
	}
	rows := []struct {
		name string
		op   ringwire.Op
		want repeatKind
	}{
		{"insert", ringwire.Op{Class: ringwire.OpInsert}, repeatUntilDeadline},
		{"upsert", ringwire.Op{Class: ringwire.OpUpsert}, repeatUntilDeadline},
		{"delete", ringwire.Op{Class: ringwire.OpDelete}, repeatUntilDeadline},
		{"ack", ringwire.Op{Class: ringwire.OpAck}, repeatUntilDeadline},
		{"release", ringwire.Op{Class: ringwire.OpRelease}, repeatUntilDeadline},
		{"extend", ringwire.Op{Class: ringwire.OpExtend}, repeatUntilDeadline},
		{"claim", ringwire.Op{Class: ringwire.OpClaim}, repeatOnce},

		{"store put", storeVerb(ringwire.VerbPut), repeatUntilDeadline},
		{"store push", storeVerb(ringwire.VerbPush), repeatOnce},
		{"store pop", storeVerb(ringwire.VerbPop), repeatOnce},
		{"store take", storeVerb(ringwire.VerbTake), repeatOnce},
		{"store inc", storeVerb(ringwire.VerbInc), repeatOnce},
		{"store push many", storeVerb(ringwire.VerbPushMany), repeatOnce},
		{"store put many", storeVerb(ringwire.VerbPutMany), repeatOnce},
		{"two store puts in one request", storeVerb(ringwire.VerbPut, ringwire.VerbPut), repeatOnce},
		{"a store verb with no field", storeVerb(), repeatOnce},

		{"update set", update(ringwire.UpdateSet), repeatUntilDeadline},
		{"update unset", update(ringwire.UpdateUnset), repeatUntilDeadline},
		{"update rename", update(ringwire.UpdateRenameTo), repeatUntilDeadline},
		{"update set, unset and rename together", update(ringwire.UpdateSet, ringwire.UpdateUnset, ringwire.UpdateRenameTo), repeatUntilDeadline},
		{"update inc", update(ringwire.UpdateInc), repeatOnce},
		{"update mul", update(ringwire.UpdateMul), repeatOnce},
		{"update push", update(ringwire.UpdatePush), repeatOnce},
		{"update add to set", update(ringwire.UpdateAddToSet), repeatOnce},
		{"update min", update(ringwire.UpdateMin), repeatOnce},
		{"update max", update(ringwire.UpdateMax), repeatOnce},
		{"update set beside an inc", update(ringwire.UpdateSet, ringwire.UpdateInc), repeatOnce},

		{"a class this driver does not know", ringwire.Op{Class: 0x7F}, repeatOnce},
	}
	for _, row := range rows {
		if got := opRepeatKind(row.op); got != row.want {
			t.Errorf("%s: repeat kind %d, want %d", row.name, got, row.want)
		}
		if got := keyedRepeatKind(ringwire.RingKeyedRequest{Op: row.op}); got != row.want {
			t.Errorf("%s as a keyed request: repeat kind %d, want %d", row.name, got, row.want)
		}
	}
}

// TestAReadRepeatsUntilTheDeadline: a read changes nothing, so it may be sent again for as long as
// the caller waits, whatever the request's write half holds.
func TestAReadRepeatsUntilTheDeadline(t *testing.T) {
	request := ringwire.RingKeyedRequest{Read: &ringwire.RingRead{Class: ringwire.RingClassGet}, Op: ringwire.Op{Class: ringwire.OpClaim}}
	if got := keyedRepeatKind(request); got != repeatUntilDeadline {
		t.Fatalf("a read has repeat kind %d, want repeatUntilDeadline", got)
	}
}

// TestOnlyNoQuorumLeaseLapsedDeclUnavailableAndUnavailablePassByThemselves: the driver sends a
// request that is safe to repeat again by itself after exactly four refusals, each expected to
// pass in seconds: the three decided at admission, and UNAVAILABLE for a request the owner
// dedupes under the request id. Every other refusal goes back to the caller at once; OWNER_DOWN
// above all, which a driver must never paper over.
func TestOnlyNoQuorumLeaseLapsedDeclUnavailableAndUnavailablePassByThemselves(t *testing.T) {
	passing := []ringwire.Code{ringwire.CodeNoQuorum, ringwire.CodeLeaseLapsed, ringwire.CodeDeclUnavailable, ringwire.CodeUnavailable}
	for _, code := range passing {
		if !passesByItself(&Error{Code: code}) {
			t.Errorf("%s does not pass by itself, want the driver to send again after it", code)
		}
		if !passesByItself(fmt.Errorf("insert into app.users: %w", &Error{Code: code})) {
			t.Errorf("a wrapped %s is not recognised", code)
		}
	}
	returned := []ringwire.Code{ringwire.CodeOwnerDown, ringwire.CodeNotOwner, ringwire.CodeStaleEpoch,
		ringwire.CodeNotFound, ringwire.CodeInvalidArgument, ringwire.CodeSchemaNotCurrent}
	for _, code := range returned {
		if passesByItself(&Error{Code: code}) {
			t.Errorf("%s passes by itself, want it returned to the caller at once", code)
		}
	}
	if passesByItself(errors.New("ring: the connection ended")) || passesByItself(nil) {
		t.Error("an error that is not a refusal, or no error, passes by itself")
	}
}

// TestTheBackoffDoublesFromAHundredMillisecondsToFiveSeconds: the wait before the next send is a
// random duration below a limit that starts at 100 ms, doubles per refusal and stops at 5 s.
func TestTheBackoffDoublesFromAHundredMillisecondsToFiveSeconds(t *testing.T) {
	for failures := 1; failures <= 10; failures++ {
		limit := min(retryBackoffBase<<(failures-1), retryBackoffMax)
		longest := time.Duration(0)
		for range 200 {
			wait := backoffDelay(failures)
			if wait < 0 || wait >= limit {
				t.Fatalf("after %d refusals a wait of %v, want one below %v", failures, wait, limit)
			}
			longest = max(longest, wait)
		}
		if failures == 8 && longest <= time.Second {
			t.Fatalf("after 8 refusals the longest of 200 waits was %v, want some above 1 s (the limit is %v)", longest, limit)
		}
	}
	if retryBackoffBase != 100*time.Millisecond || retryBackoffMax != 5*time.Second {
		t.Fatalf("the backoff runs from %v to %v, want 100 ms to 5 s", retryBackoffBase, retryBackoffMax)
	}
}
