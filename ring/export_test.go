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

// UnknownOutcome is the error a write returns when the server's refusal does not say whether it
// was applied, for the tests outside this package.
func UnknownOutcome(refusal *Error) error {
	return &unknownOutcome{cause: refusal, message: "the write may or may not have been applied: " + refusal.Error()}
}
