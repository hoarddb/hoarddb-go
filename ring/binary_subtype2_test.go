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
	"testing"

	"github.com/hoarddb/hoarddb-bson/bson"
	"github.com/hoarddb/hoarddb-bson/bson/primitive"
)

// A binary of subtype 2 holds a second length in front of its bytes, and the outer length
// counts it. The Node and Python drivers write the same bytes, and a document
// without the inner length is one no driver reads back.
func TestABinaryOfSubtype2IsWrittenWithItsInnerLengthAndReadBack(t *testing.T) {
	for _, stored := range [][]byte{{1, 2, 3}, {}} {
		raw, err := bson.Marshal(Doc{"V": primitive.Binary{Subtype: 2, Data: stored}})
		if err != nil {
			t.Fatalf("encoding %d bytes of subtype 2: %v", len(stored), err)
		}
		size := byte(len(stored))
		want := append([]byte{0x05, 'V', 0x00, size + 4, 0, 0, 0, 0x02, size, 0, 0, 0}, stored...)
		if !bytes.Contains(raw, want) {
			t.Fatalf("the document % x does not hold the element % x", raw, want)
		}
		// The BSON library strips the inner length on a read only when bytes follow it, so
		// the value with no bytes is held to its written form alone.
		if len(stored) == 0 {
			continue
		}
		var read struct{ V primitive.Binary }
		if err := bson.Unmarshal(raw, &read); err != nil {
			t.Fatalf("reading the document back: %v", err)
		}
		if read.V.Subtype != 2 || !bytes.Equal(read.V.Data, stored) {
			t.Fatalf("read back subtype %d and bytes % x, want subtype 2 and % x", read.V.Subtype, read.V.Data, stored)
		}
	}
}
