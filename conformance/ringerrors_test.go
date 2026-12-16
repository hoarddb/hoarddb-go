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

package conformance_test

import (
	"encoding/hex"
	"strings"
	"testing"

	ringwire "github.com/hoarddb/hoarddb-wire"
)

// TestRingErrorRowsDecodeAsTheVectorsSay holds the ring's ERROR answers to their
// vectors. The three ring rows pass as whole exchanges, read with hoarddb-wire,
// and the legacy client's error decoder reads the same payloads to the same
// code.
func TestRingErrorRowsDecodeAsTheVectorsSay(t *testing.T) {
	file := loadVectors(t)
	for _, name := range []string{
		"ring keyed: the slot belongs to another node",
		"ring keyed: the client's epoch is behind",
		"ring keyed: the client's declaration is stale",
	} {
		vector := vectorNamed(t, file, name)
		if err := checkVector(vector); err != nil {
			t.Errorf("%s: %v", name, err)
		}
		payload, err := hex.DecodeString(vector.Response.PayloadHex)
		if err != nil {
			t.Fatalf("%s: payload_hex: %v", name, err)
		}
		if err := checkErrorAnswer(vector, payload); err != nil {
			t.Errorf("%s: %v", name, err)
		}
	}
}

// TestWriteOutcomeRowsDecode holds the write_outcome rows of the corpus to what the codec says:
// the three words on UNAVAILABLE, the member on another code, each refusal by name, the
// answers of a batch, and the three create_bucket rows of RING_ADMIN: a create says not_applied
// only when no step ran (alter_bucket and drop_bucket carry the server's word too, and the Go
// driver does not read it because it never sends them again).
func TestWriteOutcomeRowsDecode(t *testing.T) {
	file := loadVectors(t)
	payloadOf := func(t *testing.T, name string) []byte {
		t.Helper()
		payload, err := hex.DecodeString(vectorNamed(t, file, name).Response.PayloadHex)
		if err != nil {
			t.Fatalf("%s: payload_hex: %v", name, err)
		}
		return payload
	}
	for name, word := range map[string]string{
		"ring error: UNAVAILABLE of a write, not_applied":   "not_applied",
		"ring error: UNAVAILABLE of a write, applied":       "applied",
		"ring error: UNAVAILABLE of a write, unknown":       "unknown",
		"ring error: write_outcome on another code decodes": "not_applied",
		"ring admin: create_bucket that did not start":      "not_applied",
		"ring admin: create_bucket unknown outcome":         "unknown",
		"ring admin: create_bucket that partly ran":         "unknown",
	} {
		t.Run(name, func(t *testing.T) {
			refusal, err := ringwire.DecodeRingError(payloadOf(t, name))
			if err != nil {
				t.Fatalf("the driver's codec refused the row: %v", err)
			}
			if got := string(refusal.WriteOutcome); got != word {
				t.Fatalf("WriteOutcome is %q, the row says %q", got, word)
			}
		})
	}
	for _, name := range []string{
		"ring error refused: write_outcome with a word outside the three",
		"ring error refused: write_outcome empty",
		"ring error refused: write_outcome before detail",
	} {
		t.Run(name, func(t *testing.T) {
			_, err := ringwire.DecodeRingError(payloadOf(t, name))
			if err == nil || !strings.Contains(err.Error(), "write_outcome") {
				t.Fatalf("the driver's codec returned %v, want a refusal that names write_outcome", err)
			}
		})
	}
	t.Run("ring batch: the not-attempted tail carries not_applied", func(t *testing.T) {
		reply, err := ringwire.DecodeRingReply(payloadOf(t, "ring batch: the not-attempted tail carries not_applied"))
		if err != nil {
			t.Fatalf("the driver's codec refused the row: %v", err)
		}
		if len(reply.Answers) != 3 || reply.Answers[0].Reply == nil {
			t.Fatalf("the row has %d answers, want a reply and two refusals", len(reply.Answers))
		}
		for _, answer := range reply.Answers[1:] {
			if answer.Error == nil || answer.Error.WriteOutcome != ringwire.WriteNotApplied {
				t.Fatalf("a tail answer is %+v, want an error with not_applied", answer)
			}
		}
	})
}
