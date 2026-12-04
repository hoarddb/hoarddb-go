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

// The client half of scram-argon2id: RFC 5802's messages and proof with
// Argon2id as the derivation, written from the hoardDB login exchange spec and
// checked against the shared vectors (testdata/driver-vectors/scram-argon2id.json).

import (
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"unicode"
	"unicode/utf8"

	"golang.org/x/crypto/argon2"
)

// keyLen is the length of SaltedPassword and of every key and signature.
const keyLen = 32

// clientNonceBytes is the random bytes behind a client nonce: 24, sent as 32
// characters of standard base64.
const clientNonceBytes = 24

// minServerNonceChars is the shortest server half of the combined nonce a
// client accepts (RFC 5802 section 5.1 asks the client to check it).
const minServerNonceChars = 24

// maxUsernameBytes is the longest account name the server accepts.
const maxUsernameBytes = 1021

// The client window: the Argon2id work factors and salt lengths a client
// derives at. A challenge outside it is refused before anything is derived, so
// a hostile node cannot make the client allocate gigabytes or spin for minutes.
// The bounds are the server's credential window, pinned by the window rows of
// scram-argon2id.json.
const (
	minMemoryKiB   = 65536
	maxMemoryKiB   = 131072
	minIterations  = 3
	maxIterations  = 6
	minParallelism = 1
	maxParallelism = 16
	minSaltLen     = 16
	maxSaltLen     = 64
)

// The HMAC labels of RFC 5802.
const (
	clientKeyLabel = "Client Key"
	serverKeyLabel = "Server Key"
)

// gs2Header opens every client-first message: no channel binding, no authzid.
const gs2Header = "n,,"

// channelBindingNone is "c=" with the base64 of gs2Header, the first attribute
// of client-final.
const channelBindingNone = "c=biws"

// Params are the Argon2id work factors a challenge names.
type Params struct {
	Iterations  uint32 // i, passes
	MemoryKiB   uint32 // k, memory in KiB
	Parallelism uint32 // l, lanes
}

// challenge is a server-first message the client accepted.
type challenge struct {
	// nonce is the combined nonce: the client's, then the server's.
	nonce  string
	salt   []byte
	params Params
}

// scramKeys are what one derivation leaves. The password and SaltedPassword
// are not among them.
type scramKeys struct {
	clientKey [keyLen]byte
	storedKey [keyLen]byte
	serverKey [keyLen]byte
}

// windowViolation says why a challenge's work factors or salt length lie
// outside the client window, or "" when they lie inside it.
func windowViolation(params Params, saltLen int) string {
	switch {
	case params.MemoryKiB < minMemoryKiB || params.MemoryKiB > maxMemoryKiB:
		return fmt.Sprintf("its memory cost is %d KiB and this driver derives at %d to %d KiB", params.MemoryKiB, minMemoryKiB, maxMemoryKiB)
	case params.Iterations < minIterations || params.Iterations > maxIterations:
		return fmt.Sprintf("it takes %d iterations and this driver derives at %d to %d", params.Iterations, minIterations, maxIterations)
	case params.Parallelism < minParallelism || params.Parallelism > maxParallelism:
		return fmt.Sprintf("its parallelism is %d and this driver derives at %d to %d", params.Parallelism, minParallelism, maxParallelism)
	case saltLen < minSaltLen || saltLen > maxSaltLen:
		return fmt.Sprintf("its salt is %d bytes and this driver derives at %d to %d", saltLen, minSaltLen, maxSaltLen)
	}
	return ""
}

// checkUsername refuses an account name no server accepts, so a client that
// cannot log in says so without a connection.
func checkUsername(username string) error {
	switch {
	case username == "":
		return errors.New("the user name is empty")
	case len(username) > maxUsernameBytes:
		return fmt.Errorf("the user name is %d bytes and a server accepts at most %d", len(username), maxUsernameBytes)
	case !utf8.ValidString(username):
		return errors.New("the user name is not valid UTF-8")
	case strings.ContainsFunc(username, unicode.IsControl):
		return errors.New("the user name holds a control character")
	}
	return nil
}

// escapeUsername is RFC 5802's saslname: "," as "=2C" and "=" as "=3D".
func escapeUsername(username string) string {
	return strings.NewReplacer("=", "=3D", ",", "=2C").Replace(username)
}

// newClientNonce draws a client nonce from crypto/rand.
func newClientNonce() (string, error) {
	var drawn [clientNonceBytes]byte
	if _, err := rand.Read(drawn[:]); err != nil {
		return "", fmt.Errorf("drawing the login nonce: %w", err)
	}
	return base64.StdEncoding.EncodeToString(drawn[:]), nil
}

// clientFirstBare is client-first without its GS2 header.
func clientFirstBare(username, clientNonce string) string {
	return "n=" + escapeUsername(username) + ",r=" + clientNonce
}

// parseServerFirst checks a server-first message against the nonce this
// client sent and the client window, and returns what it names. Nothing may
// be derived or sent for a message it refuses.
func parseServerFirst(serverFirst, clientNonce string) (challenge, error) {
	attributes := strings.Split(serverFirst, ",")
	names := []string{"r", "s", "i", "k", "l"}
	if len(attributes) != len(names) {
		return challenge{}, fmt.Errorf("the challenge has %d attributes, not the five r, s, i, k, l", len(attributes))
	}
	values := make([]string, len(names))
	for index, attribute := range attributes {
		name, value, found := strings.Cut(attribute, "=")
		if !found || name != names[index] {
			return challenge{}, fmt.Errorf("attribute %d of the challenge is not %q", index+1, names[index]+"=")
		}
		values[index] = value
	}
	nonce := values[0]
	if !strings.HasPrefix(nonce, clientNonce) {
		return challenge{}, errors.New("the challenge's nonce does not start with the nonce this client sent")
	}
	if len(nonce)-len(clientNonce) < minServerNonceChars {
		return challenge{}, fmt.Errorf("the server's part of the challenge's nonce is %d characters, under %d", len(nonce)-len(clientNonce), minServerNonceChars)
	}
	if strings.IndexFunc(nonce, func(char rune) bool { return char < 0x21 || char > 0x7E }) >= 0 {
		return challenge{}, errors.New("the challenge's nonce holds a character that is not printable ASCII")
	}
	salt, err := base64.StdEncoding.Strict().DecodeString(values[1])
	if err != nil || base64.StdEncoding.EncodeToString(salt) != values[1] {
		return challenge{}, errors.New("the challenge's salt is not canonical standard base64")
	}
	var numbers [3]uint32
	for index, text := range values[2:] {
		number, err := strconv.ParseUint(text, 10, 32)
		if err != nil || strconv.FormatUint(number, 10) != text {
			return challenge{}, fmt.Errorf("the challenge's %q is not a decimal number", names[index+2])
		}
		numbers[index] = uint32(number)
	}
	params := Params{Iterations: numbers[0], MemoryKiB: numbers[1], Parallelism: numbers[2]}
	if violation := windowViolation(params, len(salt)); violation != "" {
		return challenge{}, fmt.Errorf("the challenge is outside the work this driver derives at: %s", violation)
	}
	return challenge{nonce: nonce, salt: salt, params: params}, nil
}

// clientFinalWithoutProof is client-final up to its proof, the last part of
// AuthMessage.
func clientFinalWithoutProof(nonce string) string {
	return channelBindingNone + ",r=" + nonce
}

// authMessage is RFC 5802's AuthMessage, built from the messages as they were
// sent and received, never re-encoded.
func authMessage(clientFirstBare, serverFirst, nonce string) []byte {
	return []byte(clientFirstBare + "," + serverFirst + "," + clientFinalWithoutProof(nonce))
}

// clientFinal is the client-final message carrying proof.
func clientFinal(nonce string, proof [keyLen]byte) string {
	return clientFinalWithoutProof(nonce) + ",p=" + base64.StdEncoding.EncodeToString(proof[:])
}

// deriveSaltedPassword is the one Argon2id run of a login. The window has been
// checked, so Parallelism fits a uint8.
func deriveSaltedPassword(password, salt []byte, params Params) [keyLen]byte {
	var salted [keyLen]byte
	derived := argon2.IDKey(password, salt, params.Iterations, params.MemoryKiB, uint8(params.Parallelism), keyLen)
	copy(salted[:], derived)
	clear(derived)
	return salted
}

// keysFromSaltedPassword is RFC 5802's ClientKey, StoredKey and ServerKey.
func keysFromSaltedPassword(salted [keyLen]byte) scramKeys {
	var keys scramKeys
	copy(keys.clientKey[:], hmacSHA256(salted[:], []byte(clientKeyLabel)))
	keys.storedKey = sha256.Sum256(keys.clientKey[:])
	copy(keys.serverKey[:], hmacSHA256(salted[:], []byte(serverKeyLabel)))
	return keys
}

// clientProof is ClientKey XOR HMAC(StoredKey, AuthMessage).
func clientProof(keys scramKeys, message []byte) [keyLen]byte {
	var proof [keyLen]byte
	signature := hmacSHA256(keys.storedKey[:], message)
	for index := range proof {
		proof[index] = keys.clientKey[index] ^ signature[index]
	}
	return proof
}

// serverSignature is HMAC(ServerKey, AuthMessage).
func serverSignature(serverKey [keyLen]byte, message []byte) []byte {
	return hmacSHA256(serverKey[:], message)
}

// parseServerFinal reads "v=" and a base64 signature of keyLen bytes.
func parseServerFinal(serverFinal string) ([]byte, error) {
	encoded, found := strings.CutPrefix(serverFinal, "v=")
	if !found {
		return nil, errors.New("its server_final does not start with \"v=\"")
	}
	signature, err := base64.StdEncoding.Strict().DecodeString(encoded)
	if err != nil || len(signature) != keyLen {
		return nil, fmt.Errorf("its server_final is not the base64 of a %d-byte signature", keyLen)
	}
	return signature, nil
}

// serverSignatureChecks reports whether signature is the ServerSignature of
// message under serverKey, compared in constant time.
func serverSignatureChecks(serverKey [keyLen]byte, message, signature []byte) bool {
	return hmac.Equal(serverSignature(serverKey, message), signature)
}

func hmacSHA256(key, message []byte) []byte {
	mac := hmac.New(sha256.New, key)
	mac.Write(message)
	return mac.Sum(nil)
}

// CredentialKeys derives the credential an account is created or given a new
// password with: Argon2id over password with salt at params, then RFC 5802's
// StoredKey and ServerKey. Only those two leave this function: the Argon2id
// output (SaltedPassword) and ClientKey log in, so they are wiped here and
// never sent (an administrator's create or alter carries the two keys only).
// The caller wipes password.
func CredentialKeys(password, salt []byte, params Params) (storedKey, serverKey [keyLen]byte) {
	salted := deriveSaltedPassword(password, salt, params)
	keys := keysFromSaltedPassword(salted)
	clear(salted[:])
	clear(keys.clientKey[:])
	return keys.storedKey, keys.serverKey
}
