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

import (
	"bytes"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"os"
	"strconv"
	"strings"
	"testing"

	"golang.org/x/crypto/pbkdf2"

	"github.com/hoarddb/hoarddb-go/hoarddbwire"
)

// scramVectors is testdata/driver-vectors/scram-argon2id.json, the shared
// known answers of the login's arithmetic.
type scramVectors struct {
	Mechanism string `json:"mechanism"`
	RFC7677   struct {
		Username         string `json:"username"`
		Password         string `json:"password"`
		Salt             string `json:"salt"`
		PBKDF2Iterations int    `json:"pbkdf2_iterations"`
		ClientFirstBare  string `json:"client_first_bare"`
		ServerFirst      string `json:"server_first"`
		ClientFinal      string `json:"client_final"`
		ServerFinal      string `json:"server_final"`
		AuthMessage      string `json:"auth_message"`
		SaltedPassword   string `json:"salted_password"`
		ClientKey        string `json:"client_key"`
		StoredKey        string `json:"stored_key"`
		ServerKey        string `json:"server_key"`
		ClientProof      string `json:"client_proof"`
		ServerSignature  string `json:"server_signature"`
	} `json:"rfc7677"`
	Labels struct {
		ClientKey string `json:"client_key"`
		ServerKey string `json:"server_key"`
	} `json:"labels"`
	Exchanges []scramExchangeRow `json:"exchanges"`
	Window    []struct {
		Name        string `json:"name"`
		Iterations  uint32 `json:"iterations"`
		MemoryKiB   uint32 `json:"memory_kib"`
		Parallelism uint32 `json:"parallelism"`
		SaltLen     int    `json:"salt_len"`
		Accepted    bool   `json:"accepted"`
	} `json:"window"`
}

type scramExchangeRow struct {
	Name            string `json:"name"`
	Username        string `json:"username"`
	Password        string `json:"password"`
	Salt            string `json:"salt"`
	Iterations      uint32 `json:"iterations"`
	MemoryKiB       uint32 `json:"memory_kib"`
	Parallelism     uint32 `json:"parallelism"`
	ClientNonce     string `json:"client_nonce"`
	ServerNonce     string `json:"server_nonce"`
	ClientFirst     string `json:"client_first"`
	ServerFirst     string `json:"server_first"`
	ClientFinal     string `json:"client_final"`
	ServerFinal     string `json:"server_final"`
	AuthMessage     string `json:"auth_message"`
	SaltedPassword  string `json:"salted_password"`
	ClientKey       string `json:"client_key"`
	StoredKey       string `json:"stored_key"`
	ServerKey       string `json:"server_key"`
	ClientProof     string `json:"client_proof"`
	ServerSignature string `json:"server_signature"`
}

func loadScramVectors(t *testing.T) scramVectors {
	t.Helper()
	text, err := os.ReadFile(findSharedVectors(t, "driver-vectors/scram-argon2id.json"))
	if err != nil {
		t.Fatal(err)
	}
	var vectors scramVectors
	if err := json.Unmarshal(text, &vectors); err != nil {
		t.Fatal(err)
	}
	if vectors.Mechanism != hoarddbwire.MechanismScramArgon2id || len(vectors.Exchanges) == 0 || len(vectors.Window) == 0 {
		t.Fatalf("the vector file is not the one expected: mechanism %q, %d exchanges, %d window rows",
			vectors.Mechanism, len(vectors.Exchanges), len(vectors.Window))
	}
	return vectors
}

func fromHex(t *testing.T, text string) []byte {
	t.Helper()
	decoded, err := hex.DecodeString(text)
	if err != nil {
		t.Fatal(err)
	}
	return decoded
}

func fromBase64(t *testing.T, text string) []byte {
	t.Helper()
	decoded, err := base64.StdEncoding.DecodeString(text)
	if err != nil {
		t.Fatal(err)
	}
	return decoded
}

func requireKeys(t *testing.T, keys scramKeys, clientKey, storedKey, serverKey string) {
	t.Helper()
	for name, pair := range map[string][2][]byte{
		"ClientKey": {keys.clientKey[:], fromHex(t, clientKey)},
		"StoredKey": {keys.storedKey[:], fromHex(t, storedKey)},
		"ServerKey": {keys.serverKey[:], fromHex(t, serverKey)},
	} {
		if !bytes.Equal(pair[0], pair[1]) {
			t.Errorf("%s = %x, want %x", name, pair[0], pair[1])
		}
	}
}

// TestProofArithmeticMatchesRFC7677 checks the labels, the XOR and the
// signatures with RFC 7677's vector; PBKDF2 stands in for Argon2id there.
func TestProofArithmeticMatchesRFC7677(t *testing.T) {
	vectors := loadScramVectors(t)
	row := vectors.RFC7677
	if vectors.Labels.ClientKey != clientKeyLabel || vectors.Labels.ServerKey != serverKeyLabel {
		t.Fatalf("labels %q, %q; the vectors say %q, %q", clientKeyLabel, serverKeyLabel, vectors.Labels.ClientKey, vectors.Labels.ServerKey)
	}
	var salted [keyLen]byte
	copy(salted[:], pbkdf2.Key([]byte(row.Password), fromBase64(t, row.Salt), row.PBKDF2Iterations, keyLen, sha256.New))
	if !bytes.Equal(salted[:], fromHex(t, row.SaltedPassword)) {
		t.Fatalf("SaltedPassword = %x", salted)
	}
	keys := keysFromSaltedPassword(salted)
	requireKeys(t, keys, row.ClientKey, row.StoredKey, row.ServerKey)

	nonce := strings.TrimPrefix(strings.Split(row.ServerFirst, ",")[0], "r=")
	if got := clientFirstBare(row.Username, strings.TrimPrefix(row.ClientFirstBare, "n=user,r=")); got != row.ClientFirstBare {
		t.Errorf("client-first-bare = %q, want %q", got, row.ClientFirstBare)
	}
	message := authMessage(row.ClientFirstBare, row.ServerFirst, nonce)
	if string(message) != row.AuthMessage {
		t.Fatalf("AuthMessage = %q, want %q", message, row.AuthMessage)
	}
	proof := clientProof(keys, message)
	if got := base64.StdEncoding.EncodeToString(proof[:]); got != row.ClientProof {
		t.Errorf("ClientProof = %s, want %s", got, row.ClientProof)
	}
	if got := clientFinal(nonce, proof); got != row.ClientFinal {
		t.Errorf("client-final = %q, want %q", got, row.ClientFinal)
	}
	if got := base64.StdEncoding.EncodeToString(serverSignature(keys.serverKey, message)); got != row.ServerSignature {
		t.Errorf("ServerSignature = %s, want %s", got, row.ServerSignature)
	}
	signature, err := parseServerFinal(row.ServerFinal)
	if err != nil || !serverSignatureChecks(keys.serverKey, message, signature) {
		t.Errorf("server-final %q does not check: %v", row.ServerFinal, err)
	}
}

// TestScramArgon2idRowsMatch runs the real Argon2id at each exchange row's
// inputs and checks every message and key the driver computes.
func TestScramArgon2idRowsMatch(t *testing.T) {
	for _, row := range loadScramVectors(t).Exchanges {
		t.Run(row.Name, func(t *testing.T) {
			params := Params{Iterations: row.Iterations, MemoryKiB: row.MemoryKiB, Parallelism: row.Parallelism}
			salted := deriveSaltedPassword([]byte(row.Password), fromBase64(t, row.Salt), params)
			if !bytes.Equal(salted[:], fromHex(t, row.SaltedPassword)) {
				t.Fatalf("SaltedPassword = %x, want %s", salted, row.SaltedPassword)
			}
			keys := keysFromSaltedPassword(salted)
			requireKeys(t, keys, row.ClientKey, row.StoredKey, row.ServerKey)

			bare := clientFirstBare(row.Username, row.ClientNonce)
			if gs2Header+bare != row.ClientFirst {
				t.Errorf("client-first = %q, want %q", gs2Header+bare, row.ClientFirst)
			}
			offered, err := parseServerFirst(row.ServerFirst, row.ClientNonce)
			if err != nil {
				t.Fatalf("the row's server-first is refused: %v", err)
			}
			if offered.nonce != row.ClientNonce+row.ServerNonce || !bytes.Equal(offered.salt, fromBase64(t, row.Salt)) || offered.params != params {
				t.Fatalf("parsed %+v", offered)
			}
			message := authMessage(bare, row.ServerFirst, offered.nonce)
			if string(message) != row.AuthMessage {
				t.Fatalf("AuthMessage = %q, want %q", message, row.AuthMessage)
			}
			proof := clientProof(keys, message)
			if got := clientFinal(offered.nonce, proof); got != row.ClientFinal {
				t.Errorf("client-final = %q, want %q", got, row.ClientFinal)
			}
			if got := base64.StdEncoding.EncodeToString(proof[:]); got != row.ClientProof {
				t.Errorf("ClientProof = %s, want %s", got, row.ClientProof)
			}
			if got := "v=" + base64.StdEncoding.EncodeToString(serverSignature(keys.serverKey, message)); got != row.ServerFinal {
				t.Errorf("server-final = %s, want %s", got, row.ServerFinal)
			}
		})
	}
}

// TestClientWindowMatchesTheVectors checks every window row: the client
// derives at an accepted row's parameters and refuses the others.
func TestClientWindowMatchesTheVectors(t *testing.T) {
	const clientNonce = "AAECAwQFBgcICQoLDA0ODxAREhMUFRYX"
	for _, row := range loadScramVectors(t).Window {
		t.Run(row.Name, func(t *testing.T) {
			serverFirst := "r=" + clientNonce + strings.Repeat("s", 32) +
				",s=" + base64.StdEncoding.EncodeToString(make([]byte, row.SaltLen)) +
				",i=" + itoa(row.Iterations) + ",k=" + itoa(row.MemoryKiB) + ",l=" + itoa(row.Parallelism)
			_, err := parseServerFirst(serverFirst, clientNonce)
			if (err == nil) != row.Accepted {
				t.Fatalf("accepted = %v (%v), the vectors say %v", err == nil, err, row.Accepted)
			}
		})
	}
}

func TestSaslnameEscaping(t *testing.T) {
	for username, want := range map[string]string{
		"ada": "ada", "ops,team=blue": "ops=2Cteam=3Dblue", "=,": "=3D=2C", "a=2C": "a=3D2C",
	} {
		if got := escapeUsername(username); got != want {
			t.Errorf("escape(%q) = %q, want %q", username, got, want)
		}
	}
}

// TestServerFirstGrammar refuses every message that is not exactly r, s, i, k,
// l in that order, canonical, with a nonce that extends the client's (M25).
func TestServerFirstGrammar(t *testing.T) {
	const clientNonce = "cccccccccccccccccccccccccccccccc"
	serverPart := strings.Repeat("s", 32)
	salt := base64.StdEncoding.EncodeToString(saltOf(1))
	valid := "r=" + clientNonce + serverPart + ",s=" + salt + ",i=3,k=65536,l=4"
	if _, err := parseServerFirst(valid, clientNonce); err != nil {
		t.Fatalf("the valid message is refused: %v", err)
	}
	for name, message := range map[string]string{
		"foreign nonce":         "r=" + strings.Repeat("d", 32) + serverPart + ",s=" + salt + ",i=3,k=65536,l=4",
		"client nonce alone":    "r=" + clientNonce + ",s=" + salt + ",i=3,k=65536,l=4",
		"short server nonce":    "r=" + clientNonce + strings.Repeat("s", 23) + ",s=" + salt + ",i=3,k=65536,l=4",
		"nonce with a space":    "r=" + clientNonce + serverPart + " ,s=" + salt + ",i=3,k=65536,l=4",
		"attributes reordered":  "r=" + clientNonce + serverPart + ",s=" + salt + ",k=65536,i=3,l=4",
		"rfc iteration only":    "r=" + clientNonce + serverPart + ",s=" + salt + ",i=4096",
		"an extension":          valid + ",x=1",
		"m attribute":           "r=" + clientNonce + serverPart + ",s=" + salt + ",i=3,m=65536,l=4",
		"salt not base64":       "r=" + clientNonce + serverPart + ",s=***,i=3,k=65536,l=4",
		"salt unpadded":         "r=" + clientNonce + serverPart + ",s=" + strings.TrimRight(salt, "=") + ",i=3,k=65536,l=4",
		"salt with a newline":   "r=" + clientNonce + serverPart + ",s=" + salt[:8] + "\n" + salt[8:] + ",i=3,k=65536,l=4",
		"leading zero":          "r=" + clientNonce + serverPart + ",s=" + salt + ",i=03,k=65536,l=4",
		"signed number":         "r=" + clientNonce + serverPart + ",s=" + salt + ",i=+3,k=65536,l=4",
		"number over 32 bits":   "r=" + clientNonce + serverPart + ",s=" + salt + ",i=3,k=4294967296,l=4",
		"lanes over a byte":     "r=" + clientNonce + serverPart + ",s=" + salt + ",i=3,k=65536,l=260",
		"error attribute":       "e=other-error",
		"empty":                 "",
		"missing equals":        "r" + clientNonce + serverPart + ",s=" + salt + ",i=3,k=65536,l=4",
		"memory over the limit": "r=" + clientNonce + serverPart + ",s=" + salt + ",i=3,k=131073,l=4",
	} {
		if _, err := parseServerFirst(message, clientNonce); err == nil {
			t.Errorf("%s: %q was accepted", name, message)
		}
	}
}

func TestServerFinalGrammar(t *testing.T) {
	good := "v=" + base64.StdEncoding.EncodeToString(make([]byte, keyLen))
	if _, err := parseServerFinal(good); err != nil {
		t.Fatalf("a well-formed server-final is refused: %v", err)
	}
	for _, text := range []string{"", "v=", "e=invalid-proof", "v=" + base64.StdEncoding.EncodeToString(make([]byte, 31)),
		"v=" + base64.StdEncoding.EncodeToString(make([]byte, 33)), strings.TrimRight(good, "=")} {
		if _, err := parseServerFinal(text); err == nil {
			t.Errorf("%q was accepted", text)
		}
	}
}

func itoa(number uint32) string { return strconv.FormatUint(uint64(number), 10) }

// saltOf is a 16-byte test salt filled with fill.
func saltOf(fill byte) []byte {
	salt := make([]byte, 16)
	for index := range salt {
		salt[index] = fill
	}
	return salt
}
