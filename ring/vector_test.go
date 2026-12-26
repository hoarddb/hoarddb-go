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
	"math"
	"slices"
	"strings"
	"testing"
)

// Vector writes the values as the bytes a vector field and a nearest query hold, and
// VectorValues reads them back.
func TestVectorRoundTripsItsValues(t *testing.T) {
	values := []float32{1, 0, -0.5, 3.25, math.MaxFloat32}
	raw := Vector(values)
	want := []byte{0, 0, 0x80, 0x3f, 0, 0, 0, 0, 0, 0, 0, 0xbf, 0, 0, 0x50, 0x40, 0xff, 0xff, 0x7f, 0x7f}
	if !bytes.Equal(raw, want) {
		t.Fatalf("Vector(%v) is % x, want % x: little-endian float32 values", values, raw, want)
	}
	back, err := VectorValues(raw)
	if err != nil || !slices.Equal(back, values) {
		t.Fatalf("VectorValues read %v, %v; want %v", back, err, values)
	}
	if got := Vector(nil); len(got) != 0 {
		t.Fatalf("Vector(nil) is %d bytes, want none", len(got))
	}
}

// Bytes that are not whole float32 values are not a vector, and the refusal says what is.
func TestVectorValuesRefusesBytesThatAreNotAVector(t *testing.T) {
	for _, size := range []int{1, 3, 6, 9} {
		_, err := VectorValues(make([]byte, size))
		if err == nil || !strings.Contains(err.Error(), "not a whole number of float32 values") {
			t.Fatalf("VectorValues of %d bytes: %v; want a refusal that names float32 values", size, err)
		}
	}
	if values, err := VectorValues(nil); err != nil || len(values) != 0 {
		t.Fatalf("VectorValues(nil) = %v, %v; want no values", values, err)
	}
}
