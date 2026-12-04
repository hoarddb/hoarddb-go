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

package hoarddb

import (
	"errors"
	"strings"
	"testing"

	"github.com/hoarddb/hoarddb-go/hoarddbwire"
	"github.com/hoarddb/hoarddb-go/internal/auth"
)

// TestExchangeLoginErrorsAreClassified pins how each error of the login
// exchange reaches a caller: its code, whether another host is tried, and the
// text that says what to do.
func TestExchangeLoginErrorsAreClassified(t *testing.T) {
	d := &dialer{settings: &config{}}
	const address = "node.example:7433"
	exchangeRefused := &auth.Rejection{Username: "ada", Method: hoarddbwire.MechanismScramArgon2id,
		Reason: hoarddbwire.AuthFailExchange, Message: "the login exchange was refused: the client-final nonce is not the one this server sent"}
	for _, testCase := range []struct {
		name     string
		err      error
		code     Code
		final    bool
		contains string
	}{
		{"password changed", &auth.PasswordChangedError{Username: "ada"}, CodePasswordChanged, true,
			`the password for user "ada" changed; reconnect with the new password (create a new Client with it)`},
		{"server proof", &auth.ServerProofError{Address: address, Username: "ada", Detail: "its AUTH_OK carries no server_final"},
			CodeServerProofFailed, true, `could not prove it holds the credential of user "ada"`},
		{"lagging node", &auth.LaggingNodeError{Address: address, Username: "ada"}, CodeUnavailable, false,
			"may not have applied the account's latest change"},
		{"refused challenge", &auth.ChallengeRefusedError{Address: address, Detail: "the challenge's nonce does not start with the nonce this client sent"},
			CodeInternal, false, "nothing was derived or sent"},
		{"exchange refused", exchangeRefused, CodeAuthFailed, true, "the client-final nonce is not the one this server sent"},
		{"exchange refused earlier", &auth.EndedError{Refused: exchangeRefused}, CodeAuthFailed, true, "refused earlier"},
		{"retired reason", &auth.Rejection{Username: "ada", Method: hoarddbwire.MechanismScramArgon2id, Reason: 2, Message: "old"},
			CodeAuthFailed, true, "a reason this driver does not know (UNKNOWN(2)); it is not reported as a credential failure"},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			classified := d.classify(address, testCase.err, false)
			var failure *Error
			if !errors.As(classified, &failure) || failure.Code != testCase.code {
				t.Fatalf("classified as %v, want code %s", classified, testCase.code)
			}
			if !errors.Is(classified, testCase.err) {
				t.Errorf("the classified error does not wrap the login's own error")
			}
			if isFinal(classified) != testCase.final {
				t.Errorf("final = %v, want %v", !testCase.final, testCase.final)
			}
			if !strings.Contains(failure.Message, testCase.contains) {
				t.Errorf("message %q lost %q", failure.Message, testCase.contains)
			}
		})
	}
	if !errors.Is(d.classify(address, &auth.PasswordChangedError{Username: "ada"}, false), ErrPasswordChanged) {
		t.Error("errors.Is(err, ErrPasswordChanged) is false")
	}
	if !errors.Is(d.classify(address, &auth.ServerProofError{Address: address, Username: "ada"}, false), ErrServerProofFailed) {
		t.Error("errors.Is(err, ErrServerProofFailed) is false")
	}
}

// TestPasswordChangedCodesFollowTheClientSideCodes pins the two new codes after
// the last client-side code, so no earlier number moves.
func TestPasswordChangedCodesFollowTheClientSideCodes(t *testing.T) {
	if CodePasswordChanged != CodeLeaseExpired+1 || CodeServerProofFailed != CodeLeaseExpired+2 {
		t.Fatalf("CodePasswordChanged = %#x, CodeServerProofFailed = %#x; want the two codes after CodeLeaseExpired (%#x)",
			uint16(CodePasswordChanged), uint16(CodeServerProofFailed), uint16(CodeLeaseExpired))
	}
	if CodePasswordChanged.String() != "password changed" || CodeServerProofFailed.String() != "server proof failed" {
		t.Errorf("names %q, %q", CodePasswordChanged, CodeServerProofFailed)
	}
}
