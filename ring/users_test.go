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
	"crypto/hmac"
	"crypto/sha256"
	"errors"
	"strings"
	"sync"
	"testing"

	"golang.org/x/crypto/argon2"

	ringwire "github.com/hoarddb/hoarddb-wire"

	"github.com/hoarddb/hoarddb-go/hoarddbwire"
	"github.com/hoarddb/hoarddb-go/internal/fakelogin"
)

const (
	loginPassword = "the-login-password-of-root"
	newPassword   = "a-new-account-password-never-sent"
)

// userServer is a fake server that answers every user command with a canned reply and records every frame
// that arrives after AUTH_OK, so a test can search them for a password.
type userServer struct {
	*fakeServer
	lock     sync.Mutex
	frames   []hoarddbwire.Frame
	requests []ringwire.RingAdminRequest
}

func startUserServer(t *testing.T, minLength int32) *userServer {
	t.Helper()
	recorder := &userServer{}
	recorder.fakeServer = startFakeServer(t, func(conn *fakeConn, frame hoarddbwire.Frame) {
		recorder.lock.Lock()
		recorder.frames = append(recorder.frames, frame)
		recorder.lock.Unlock()
		request, err := ringwire.DecodeRingAdmin(frame.Payload)
		if err != nil {
			t.Errorf("the request did not decode: %v", err)
			return
		}
		recorder.lock.Lock()
		recorder.requests = append(recorder.requests, request)
		recorder.lock.Unlock()
		row := ringwire.RingUserRow{Name: "ada", Roles: []ringwire.RingUserGrant{{Role: "reader", DB: "app"}}, Enabled: true, LoginGeneration: 2,
			CreatedMs: 1_700_000_000_000, PasswordChangedMs: 1_700_000_500_000, Revision: 12}
		switch request.Cmd {
		case ringwire.AdminShowUsers:
			adminReplyFrame(t, conn, frame, ringwire.RingAdminReply{Cmd: request.Cmd, Users: &ringwire.RingAdminUsers{Revision: 12, DropSeq: 3, Users: []ringwire.RingUserRow{row}}})
		case ringwire.AdminDescribeUser:
			adminReplyFrame(t, conn, frame, ringwire.RingAdminReply{Cmd: request.Cmd, Users: &ringwire.RingAdminUsers{DropSeq: 3, User: &row}})
		default:
			adminReplyFrame(t, conn, frame, ringwire.RingAdminReply{Cmd: request.Cmd, Users: &ringwire.RingAdminUsers{Name: request.User.Name, Revision: 13, Result: "done"}})
		}
	})
	recorder.account = fakelogin.For("root", loginPassword)
	recorder.authOK = func(response *hoarddbwire.AuthResponse) { response.PasswordMinLength = minLength }
	return recorder
}

func (s *userServer) dial(t *testing.T) *Client {
	t.Helper()
	options := s.options()
	options.Password = loginPassword
	client, err := Dial(testContext(t), options)
	if err != nil {
		t.Fatal(err)
	}
	closeAtCleanup(t, client)
	return client
}

func (s *userServer) sent() []ringwire.RingAdminRequest {
	s.lock.Lock()
	defer s.lock.Unlock()
	return append([]ringwire.RingAdminRequest(nil), s.requests...)
}

// TestPasswordMinLengthIsWhatTheServerReported: A1. The shortest new password is the value of AUTH_OK, and a
// server that reports none gives 0.
func TestPasswordMinLengthIsWhatTheServerReported(t *testing.T) {
	if got := startUserServer(t, 14).dial(t).PasswordMinLength(); got != 14 {
		t.Fatalf("PasswordMinLength is %d, the server reported 14", got)
	}
	plain := startFakeServer(t, func(*fakeConn, hoarddbwire.Frame) {})
	client, err := Dial(testContext(t), plain.options())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = client.Close() }()
	if got := client.PasswordMinLength(); got != 0 {
		t.Fatalf("PasswordMinLength is %d for a server that reported none", got)
	}
}

// TestACreateAndAnAlterNeverSendThePassword: A1. After AUTH_OK no frame holds the new account's password or the
// login password, and the credential the create sends is Argon2id of the password with the salt it sends, at the
// work factors of the floor of the server's window.
func TestACreateAndAnAlterNeverSendThePassword(t *testing.T) {
	server := startUserServer(t, 0)
	client := server.dial(t)
	roles := []UserGrant{{Role: "reader", DB: "app"}}
	if _, err := client.CreateUser(testContext(t), "ada", newPassword, roles, 3); err != nil {
		t.Fatal(err)
	}
	changed := newPassword + "-changed"
	enabled := false
	if _, err := client.AlterUser(testContext(t), "ada", UserChange{Password: &changed, Enabled: &enabled}); err != nil {
		t.Fatal(err)
	}
	server.lock.Lock()
	defer server.lock.Unlock()
	if len(server.frames) != 2 {
		t.Fatalf("%d frames arrived after AUTH_OK, want 2", len(server.frames))
	}
	for _, frame := range server.frames {
		for _, secret := range []string{newPassword, changed, loginPassword} {
			if bytes.Contains(frame.Payload, []byte(secret)) {
				t.Fatalf("a frame of %d bytes holds a password", len(frame.Payload))
			}
		}
	}
	for i, password := range []string{newPassword, changed} {
		credential := server.requests[i].User.Credential
		if credential == nil || credential.Algo != "scram-argon2id" || credential.Memory != 64*1024 || credential.Iterations != 3 || credential.Parallelism != 4 ||
			len(credential.Salt) != 16 || len(credential.StoredKey) != 32 || len(credential.ServerKey) != 32 {
			t.Fatalf("request %d carries the credential %+v", i, credential)
		}
		// RFC 5802's keys, computed here from the primitives, not by the code under test.
		salted := argon2.IDKey([]byte(password), credential.Salt, 3, 64*1024, 4, 32)
		clientKey := hmac.New(sha256.New, salted)
		clientKey.Write([]byte("Client Key"))
		storedKey := sha256.Sum256(clientKey.Sum(nil))
		serverKey := hmac.New(sha256.New, salted)
		serverKey.Write([]byte("Server Key"))
		if !bytes.Equal(storedKey[:], credential.StoredKey) || !bytes.Equal(serverKey.Sum(nil), credential.ServerKey) {
			t.Fatalf("request %d: the keys are not RFC 5802's StoredKey and ServerKey of Argon2id of the password with the salt it sends", i)
		}
		// The Argon2id output logs in (ClientKey follows from it), so no frame may carry it (review F5).
		for _, frame := range server.frames {
			if bytes.Contains(frame.Payload, salted) {
				t.Fatalf("request %d: a frame carries the Argon2id output of the password", i)
			}
		}
	}
	if bytes.Equal(server.requests[0].User.Credential.Salt, server.requests[1].User.Credential.Salt) {
		t.Fatal("two credentials share a salt")
	}
}

// TestACreateRetriedWithTheSameIDDerivesAFreshSalt: the retry of a create is the same request id and another
// salt, which is safe because the server answers a user command from its memory of the id.
func TestACreateRetriedWithTheSameIDDerivesAFreshSalt(t *testing.T) {
	server := startUserServer(t, 0)
	client := server.dial(t)
	id := client.NextRequestID()
	for range 2 {
		if _, err := client.CreateUser(testContext(t), "ada", newPassword, []UserGrant{}, 3, WithRequestID(id)); err != nil {
			t.Fatal(err)
		}
	}
	server.lock.Lock()
	defer server.lock.Unlock()
	if len(server.frames) != 2 || server.frames[0].ID != id || server.frames[1].ID != id {
		t.Fatalf("the frames carried the ids %x and %x, want %x twice", server.frames[0].ID, server.frames[1].ID, id)
	}
	if bytes.Equal(server.requests[0].User.Credential.Salt, server.requests[1].User.Credential.Salt) {
		t.Fatal("a retried create reused its salt")
	}
}

// TestEveryUserCallTakesTheCallersRequestID: the five changes carry WithRequestID; a call without one draws a
// fresh id.
func TestEveryUserCallTakesTheCallersRequestID(t *testing.T) {
	server := startUserServer(t, 0)
	client := server.dial(t)
	id := client.NextRequestID()
	grant := UserGrant{Role: "reader", DB: "app"}
	calls := []func() error{
		func() error {
			_, err := client.CreateUser(testContext(t), "ada", newPassword, nil, 0, WithRequestID(id))
			return err
		},
		func() error {
			_, err := client.AlterUser(testContext(t), "ada", UserChange{Enabled: ptr(true)}, WithRequestID(id))
			return err
		},
		func() error { _, err := client.DropUser(testContext(t), "ada", nil, WithRequestID(id)); return err },
		func() error {
			_, err := client.GrantRole(testContext(t), "ada", grant, nil, WithRequestID(id))
			return err
		},
		func() error {
			_, err := client.RevokeRole(testContext(t), "ada", grant, nil, WithRequestID(id))
			return err
		},
	}
	for i, call := range calls {
		if err := call(); err != nil {
			t.Fatalf("call %d: %v", i, err)
		}
	}
	if _, err := client.DropUser(testContext(t), "ada", nil); err != nil {
		t.Fatal(err)
	}
	server.lock.Lock()
	defer server.lock.Unlock()
	for i := range calls {
		if server.frames[i].ID != id {
			t.Errorf("call %d sent id %x, want %x", i, server.frames[i].ID, id)
		}
	}
	if server.frames[len(calls)].ID == id {
		t.Error("a call without WithRequestID reused the caller's id")
	}
}

func ptr[T any](value T) *T { return &value }

// TestTheUserCallsSendTheirMembersAndTypeTheReplies: each call sends exactly its command and members, and the
// replies come back as the types of the API.
func TestTheUserCallsSendTheirMembersAndTypeTheReplies(t *testing.T) {
	server := startUserServer(t, 0)
	client := server.dial(t)
	ctx := testContext(t)
	grant := UserGrant{Role: "writer", DB: "*"}
	seq := int64(12)
	roles := []UserGrant{{Role: "reader", DB: "app"}}
	result, err := client.GrantRole(ctx, "ada", grant, &seq)
	if err != nil || result != (UserResult{Revision: 13, Result: "done"}) {
		t.Fatalf("GrantRole gave %+v, %v", result, err)
	}
	if _, err := client.RevokeRole(ctx, "ada", grant, nil); err != nil {
		t.Fatal(err)
	}
	if _, err := client.AlterUser(ctx, "ada", UserChange{Roles: &roles, ExpectSeq: &seq}); err != nil {
		t.Fatal(err)
	}
	if _, err := client.DropUser(ctx, "ada", &seq); err != nil {
		t.Fatal(err)
	}
	list, err := client.ShowUsers(ctx)
	if err != nil || list.Revision != 12 || list.DropSeq != 3 || len(list.Users) != 1 {
		t.Fatalf("ShowUsers gave %+v, %v", list, err)
	}
	info := list.Users[0]
	if info.Name != "ada" || !info.Enabled || info.LoginGeneration != 2 || info.Revision != 12 || len(info.Roles) != 1 || info.Roles[0] != (UserGrant{Role: "reader", DB: "app"}) ||
		info.Created.UnixMilli() != 1_700_000_000_000 || info.PasswordChanged.UnixMilli() != 1_700_000_500_000 || info.Created.Location().String() != "UTC" {
		t.Fatalf("a user came back as %+v", info)
	}
	described, err := client.DescribeUser(ctx, "ada")
	if err != nil || described.DropSeq != 3 || described.User.Name != "ada" {
		t.Fatalf("DescribeUser gave %+v, %v", described, err)
	}
	sent := server.sent()
	want := []struct {
		cmd  string
		seq  *int64
		role string
	}{
		{ringwire.AdminGrantRole, &seq, "writer"}, {ringwire.AdminRevokeRole, nil, "writer"}, {ringwire.AdminAlterUser, &seq, ""},
		{ringwire.AdminDropUser, &seq, ""}, {ringwire.AdminShowUsers, nil, ""}, {ringwire.AdminDescribeUser, nil, ""},
	}
	if len(sent) != len(want) {
		t.Fatalf("%d requests were sent, want %d", len(sent), len(want))
	}
	for i, expected := range want {
		got := sent[i]
		if got.Cmd != expected.cmd || got.User != nil && (got.User.Grant.Role != expected.role || (got.User.ExpectSeq == nil) != (expected.seq == nil)) {
			t.Errorf("request %d was %s %+v, want %s", i, got.Cmd, got.User, expected.cmd)
		}
	}
	if sent[2].User.Roles == nil || len(*sent[2].User.Roles) != 1 || sent[2].User.Credential != nil || sent[2].User.Enabled != nil {
		t.Errorf("an alter of the roles sent %+v", sent[2].User)
	}
}

// TestALocalRefusalSendsNothingAndNamesTheFix: what the server would refuse is refused before a frame is sent,
// with the fix in the text, and no text holds the password.
func TestALocalRefusalSendsNothingAndNamesTheFix(t *testing.T) {
	server := startUserServer(t, 0)
	client := server.dial(t)
	ctx := testContext(t)
	tooMany := make([]UserGrant, 65)
	for i := range tooMany {
		tooMany[i] = UserGrant{Role: "reader", DB: "app"}
	}
	empty := ""
	cases := []struct {
		name string
		call func() error
		want []string
	}{
		{"an empty password", func() error { _, err := client.CreateUser(ctx, "ada", "", nil, 0); return err }, []string{"password is empty", "Pass the password"}},
		{"an empty password on an alter", func() error {
			_, err := client.AlterUser(ctx, "ada", UserChange{Password: &empty})
			return err
		}, []string{"password is empty"}},
		{"an empty name", func() error { _, err := client.CreateUser(ctx, "", newPassword, nil, 0); return err }, []string{"create_user", "name", "1 to 1021"}},
		{"65 grants", func() error { _, err := client.CreateUser(ctx, "ada", newPassword, tooMany, 0); return err }, []string{"65 grants", "at most 64", "Send fewer grants"}},
		{"an alter that changes nothing", func() error { _, err := client.AlterUser(ctx, "ada", UserChange{}); return err }, []string{"alter_user changes nothing"}},
		{"a grant without a database", func() error {
			_, err := client.GrantRole(ctx, "ada", UserGrant{Role: "reader"}, nil)
			return err
		}, []string{"grant_role", "db"}},
		{"a negative revision", func() error { seq := int64(-1); _, err := client.DropUser(ctx, "ada", &seq); return err }, []string{"expect_seq", "0 or more"}},
		{"a negative drop fence", func() error { _, err := client.CreateUser(ctx, "ada", newPassword, nil, -1); return err }, []string{"expect_drop_seq", "0 or more"}},
	}
	for _, c := range cases {
		err := c.call()
		if err == nil {
			t.Errorf("%s: accepted", c.name)
			continue
		}
		for _, want := range c.want {
			if !strings.Contains(err.Error(), want) {
				t.Errorf("%s: %q does not name %q", c.name, err, want)
			}
		}
		if strings.Contains(err.Error(), newPassword) {
			t.Errorf("%s: the refusal repeats the password", c.name)
		}
	}
	if sent := server.sent(); len(sent) != 0 {
		t.Fatalf("%d requests were sent for calls that are refused locally", len(sent))
	}
}

// TestAServerRefusalOfAUserCallIsItsOwnError: the server's refusal comes back as *Error with its code and
// words, once.
func TestAServerRefusalOfAUserCallIsItsOwnError(t *testing.T) {
	var lock sync.Mutex
	sent := 0
	server := startFakeServer(t, func(conn *fakeConn, frame hoarddbwire.Frame) {
		lock.Lock()
		sent++
		lock.Unlock()
		conn.refuse(frame, ringwire.CodeConflict, `create_user: the user "ada" exists. Run 'show users' to list the accounts`)
	})
	client, err := Dial(testContext(t), server.options())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = client.Close() }()
	_, err = client.CreateUser(testContext(t), "ada", newPassword, []UserGrant{}, 0)
	var refusal *Error
	if !errors.As(err, &refusal) || refusal.Code != ringwire.CodeConflict || !strings.Contains(refusal.Message, "show users") {
		t.Fatalf("the refusal came back as %v", err)
	}
	if strings.Contains(err.Error(), newPassword) {
		t.Fatal("the error repeats the password")
	}
	lock.Lock()
	defer lock.Unlock()
	if sent != 1 {
		t.Fatalf("%d requests were sent, want 1", sent)
	}
}
