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

package auth

import "sync/atomic"

// The real-server tests are an external package (auth_test), because
// internal/servertest logs in with this package; these are the internals they
// read.

// CountDerivations makes login count its derivations into the returned
// counter, still deriving with the real Argon2id.
func CountDerivations(login *Login) *atomic.Int32 {
	var runs atomic.Int32
	login.derive = func(password, salt []byte, params Params) [keyLen]byte {
		runs.Add(1)
		return deriveSaltedPassword(password, salt, params)
	}
	return &runs
}

// HoldsPassword reports whether login still holds the password, and whether
// it holds derived keys.
func HoldsPassword(login *Login) (password, keys bool) {
	login.mu.Lock()
	defer login.mu.Unlock()
	return login.password != nil, login.keys != nil
}

// ClientFirst is the client-first message of user with nonce.
func ClientFirst(user, nonce string) string { return gs2Header + clientFirstBare(user, nonce) }
