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

	ringwire "github.com/hoarddb/hoarddb-wire"
)

// The write_outcome word of an error frame describes the frame it came on, one attempt. A request
// sent more than once under one request id can be answered applied by the first attempt and
// not_applied by a later one (the owner held the pair when the resend arrived), so no single
// frame's word is the request's. The driver keeps the least certain word across all the attempts
// of one request id: unknown over applied over not_applied, and a frame with no member counts as
// unknown, because an older node says nothing. It resends only under that same id.

// outcomeRank orders the words by how little they claim. A word this driver does not know ranks as
// unknown, which claims nothing.
func outcomeRank(word ringwire.WriteOutcome) int {
	switch word {
	case ringwire.WriteNotApplied:
		return 0
	case ringwire.WriteApplied:
		return 1
	}
	return 2
}

// outcomeTrail is the least certain word seen across the attempts of one request id. Its zero
// value has seen none.
type outcomeTrail struct{ word ringwire.WriteOutcome }

// note adds one attempt's word to the trail.
func (t *outcomeTrail) note(word ringwire.WriteOutcome) {
	if t.word == "" || outcomeRank(word) > outcomeRank(t.word) {
		t.word = word
	}
}

// noteAnswered adds the word of err, when err is the server's answered UNAVAILABLE of a write: an
// absent member is unknown.
func (t *outcomeTrail) noteAnswered(err error) {
	if refusal := unavailableRefusal(err); refusal != nil {
		t.note(wordOf(refusal))
		return
	}
	// STOPPING is refused before the write is ordered: this attempt wrote nothing, by meaning. It says
	// nothing of an attempt before it, so it can only add not_applied to the trail.
	var refusal *Error
	if errors.As(err, &refusal) && refusal.Code == ringwire.CodeStopping {
		t.note(ringwire.WriteNotApplied)
	}
}

// wordOf is the word of a refusal, unknown when the server stated none.
func wordOf(refusal *Error) ringwire.WriteOutcome {
	if refusal.Outcome == "" {
		return ringwire.WriteUnknown
	}
	return refusal.Outcome
}

// unavailableRefusal is the *Error of err when err is the server's UNAVAILABLE, else nil.
func unavailableRefusal(err error) *Error {
	var refusal *Error
	if errors.As(err, &refusal) && refusal.Code == ringwire.CodeUnavailable {
		return refusal
	}
	return nil
}

// settleWriteUnavailable is the failure a write hands back when its sends ended on the server's
// answered UNAVAILABLE, for a request sent under id. trail holds the words of all its attempts,
// err's included.
//
//   - not_applied on every attempt: nothing was written, so the refusal is returned as it came.
//   - applied or not_applied, at least one applied: the write took its position, so the refusal
//     is returned with Outcome applied and is not declared unknown.
//   - unknown on any attempt, or no member (an older node): declared unknown, as before.
func settleWriteUnavailable(err error, id [16]byte, trail *outcomeTrail) error {
	if declaredUnknownOutcome(err) {
		return err
	}
	refusal := unavailableRefusal(err)
	if refusal == nil {
		return err
	}
	trail.noteAnswered(err)
	if refusal.Outcome != "" {
		refusal.Outcome = trail.word
	}
	if trail.word == ringwire.WriteNotApplied || trail.word == ringwire.WriteApplied {
		return err
	}
	return unknownWriteError(err, id)
}

// foldTrail is the final failure of a write whose attempts under one request id ended on something
// other than the answered UNAVAILABLE settleWriteUnavailable handles (NO_QUORUM, LEASE_LAPSED,
// NOT_OWNER, a failed dial): an earlier attempt that left the outcome unknown, or applied, must not
// be dropped because the last attempt was refused or never sent. A write that said unknown, or an
// error that is not a refusal after an applied attempt, is declared unknown; a refusal after an
// applied attempt carries Outcome applied; with nothing or only not_applied seen, err is unchanged.
func foldTrail(err error, id [16]byte, trail *outcomeTrail) error {
	if trail.word == "" || trail.word == ringwire.WriteNotApplied || declaredUnknownOutcome(err) || IsUnknownOutcome(err) {
		return err
	}
	var refusal *Error
	if trail.word == ringwire.WriteApplied && errors.As(err, &refusal) {
		refusal.Outcome = ringwire.WriteApplied
		return err
	}
	return unknownWriteError(err, id)
}

// withoutOutcome clears the write_outcome word of a refusal that answers a read: a read has no
// write to be unsure of, and the driver does not read the member there.
func withoutOutcome(err error) error {
	var refusal *Error
	if errors.As(err, &refusal) {
		refusal.Outcome = ""
	}
	return err
}
