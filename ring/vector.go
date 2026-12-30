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
	"encoding/binary"
	"math"

	ringwire "github.com/hoarddb/hoarddb-wire"
)

// Vector returns values as the bytes a vector holds on the wire: little-endian float32. It is
// the value of a field declared vector or vector(n), of the vector field of a store element,
// and of NearestQuery.Vector:
//
//	_, err := articles.Insert(ctx, "a1", ring.Doc{"Embedding": ring.Vector(embedding)})
//
// A []byte in a document is written as BSON binary of subtype 0x00, which is what a vector
// field takes. The server checks the value against the declaration (the dimension of
// vector(n), finite values) and answers FIELD_TYPE naming the fix.
func Vector(values []float32) []byte {
	raw := make([]byte, 0, 4*len(values))
	for _, value := range values {
		raw = binary.LittleEndian.AppendUint32(raw, math.Float32bits(value))
	}
	return raw
}

// VectorValues reads the float32 values of a vector's bytes, as Get returns them for a vector
// field:
//
//	_, raw := doc.Lookup("Embedding").Binary()
//	values, err := ring.VectorValues(raw)
//
// Bytes that are not a whole number of float32 values are an error.
func VectorValues(raw []byte) ([]float32, error) {
	if len(raw)%4 != 0 {
		return nil, refuse(ringwire.CodeInvalidArgument, "%d bytes are not a whole number of float32 values, so they are not a vector. Pass the bytes of a vector field, 4 per value", len(raw))
	}
	values := make([]float32, len(raw)/4)
	for i := range values {
		values[i] = math.Float32frombits(binary.LittleEndian.Uint32(raw[4*i:]))
	}
	return values, nil
}
