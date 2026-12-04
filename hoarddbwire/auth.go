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

package hoarddbwire

// AuthResponse is the payload of an OpAuthOK frame, the server's answer to a
// client-final that proved the account. It is not the client-side login type:
// that one has no success field.
type AuthResponse struct {
	Success         bool     `bson:"success"`
	Message         string   `bson:"message"`
	ProtocolVersion uint32   `bson:"protocol_version"`
	ServerVersion   string   `bson:"server_version"`
	Capabilities    []string `bson:"capabilities"`
	// PasswordMinLength is the server's shortest accepted new password, in
	// characters (handbook/auth.md section 5). Zero or absent means the server
	// reported none. ring.Client.PasswordMinLength returns it, so a caller that
	// takes a new password for CreateUser or AlterUser can check its length.
	PasswordMinLength int32 `bson:"password_min_length,omitempty"`
	// ServerFinal is "v=" and the base64 ServerSignature of a login exchange.
	// A client checks it before it reads any other field.
	ServerFinal string `bson:"server_final,omitempty"`
}

// MechanismScramArgon2id is the login mechanism of the challenge-response
// exchange: RFC 5802's messages with Argon2id as the derivation.
const MechanismScramArgon2id = "scram-argon2id"

// AuthExchangeRequest is the payload of an OpAuth frame, the first frame on
// every connection, which opens the login exchange. Message is the
// client-first message; no password or token is ever sent.
type AuthExchangeRequest struct {
	Mechanism       string   `bson:"mechanism"`
	Message         string   `bson:"message"`
	ProtocolVersion uint32   `bson:"protocol_version"`
	Capabilities    []string `bson:"capabilities"`
	Client          string   `bson:"client"`
}

// AuthExchangeMessage is the payload of OpAuthChallenge (the server-first
// message) and of OpAuthProof (the client-final message).
type AuthExchangeMessage struct {
	Message string `bson:"message"`
}
