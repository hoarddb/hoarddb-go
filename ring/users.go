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
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"time"

	ringwire "github.com/hoarddb/hoarddb-wire"

	"github.com/hoarddb/hoarddb-go/internal/auth"
)

// UserGrant is one role on one database; DB "*" is every database.
type UserGrant struct {
	Role, DB string
}

// UserChange is what AlterUser changes: any of a new password, the enabled flag and the whole
// role list (an empty, non-nil list removes every grant). ExpectSeq, when set, is the revision the
// caller last read; the server refuses the change CONFLICT when the account has changed since.
type UserChange struct {
	Password  *string
	Enabled   *bool
	Roles     *[]UserGrant
	ExpectSeq *int64
}

// UserResult is the answer to a user change: the account's revision after it and the server's line.
type UserResult struct {
	Revision int64
	Result   string
}

// UserInfo is an account as the server reports it, never with credential material.
type UserInfo struct {
	Name    string
	Roles   []UserGrant
	Enabled bool
	// LoginGeneration moves when the password changes or the account is disabled, which ends the
	// account's sessions.
	LoginGeneration int64
	Created         time.Time
	PasswordChanged time.Time
	// Revision is what a later change of this account passes as ExpectSeq.
	Revision int64
}

// UserList is every account, the user store's revision and its drop fence.
type UserList struct {
	Users    []UserInfo
	Revision int64
	// DropSeq is what the next CreateUser passes as expectDropSeq.
	DropSeq int64
}

// UserDescription is one account and the store's drop fence.
type UserDescription struct {
	User    UserInfo
	DropSeq int64
}

// deriveCredential derives the credential of password with a fresh random salt: StoredKey and ServerKey of
// scram-argon2id. Only those two leave the process; the Argon2id output and ClientKey, which would log in, are
// wiped where they are made, and the copy of the password made here is zeroed before it returns. The caller's own string cannot be
// zeroed (Go strings are immutable): a caller that holds the password longer than it must should hold it as a
// byte slice and convert it for this call.
func deriveCredential(password string) (*ringwire.RingUserCredential, error) {
	if password == "" {
		return nil, errors.New("ring: the password is empty. Pass the password the account will log in with")
	}
	salt := make([]byte, ringwire.CredentialSaltLen)
	if _, err := rand.Read(salt); err != nil {
		return nil, fmt.Errorf("ring: drawing a salt for the new credential: %w", err)
	}
	secret := []byte(password)
	defer clear(secret)
	storedKey, serverKey := auth.CredentialKeys(secret, salt, auth.Params{Iterations: ringwire.CredentialIterations,
		MemoryKiB: ringwire.CredentialMemoryKiB, Parallelism: ringwire.CredentialParallelism})
	return &ringwire.RingUserCredential{Algo: ringwire.CredentialAlgo, Salt: salt, StoredKey: storedKey[:], ServerKey: serverKey[:],
		Memory: ringwire.CredentialMemoryKiB, Iterations: ringwire.CredentialIterations, Parallelism: ringwire.CredentialParallelism}, nil
}

// wipeCredential zeroes the derived keys and the salt of the credential struct once the call that carried them has
// returned. The encoded request is zeroed there too (adminWithID); copies the connection layer and Argon2 make
// internally are left to the garbage collector.
func wipeCredential(credential *ringwire.RingUserCredential) {
	if credential != nil {
		clear(credential.StoredKey)
		clear(credential.ServerKey)
		clear(credential.Salt)
	}
}

func wireGrants(grants []UserGrant) []ringwire.RingUserGrant {
	out := make([]ringwire.RingUserGrant, len(grants))
	for i, grant := range grants {
		out[i] = ringwire.RingUserGrant(grant)
	}
	return out
}

func userInfoOf(row ringwire.RingUserRow) UserInfo {
	roles := make([]UserGrant, len(row.Roles))
	for i, grant := range row.Roles {
		roles[i] = UserGrant(grant)
	}
	return UserInfo{Name: row.Name, Roles: roles, Enabled: row.Enabled, LoginGeneration: row.LoginGeneration, Created: time.UnixMilli(row.CreatedMs).UTC(),
		PasswordChanged: time.UnixMilli(row.PasswordChangedMs).UTC(), Revision: row.Revision}
}

// userAdmin sends one user command under the caller's request id, or a fresh one.
func (c *Client) userAdmin(ctx context.Context, request ringwire.RingAdminRequest, options []CallOption) (ringwire.RingAdminUsers, error) {
	config := newCallConfig(options)
	id := config.requestID
	if !config.hasRequestID {
		id = c.NextRequestID()
	}
	reply, err := c.adminWithID(ctx, request, id)
	if err != nil {
		return ringwire.RingAdminUsers{}, err
	}
	if reply.Users == nil {
		return ringwire.RingAdminUsers{}, fmt.Errorf("ring: the server answered %s without its user members. Check that the server is a hoarddb server of this version", request.Cmd)
	}
	return *reply.Users, nil
}

func (c *Client) userChange(ctx context.Context, request ringwire.RingAdminRequest, options []CallOption) (UserResult, error) {
	users, err := c.userAdmin(ctx, request, options)
	if err != nil {
		return UserResult{}, err
	}
	return UserResult{Revision: users.Revision, Result: users.Result}, nil
}

// CreateUser creates account name with password and roles. The password is derived into an Argon2id credential
// here and never sent. expectDropSeq is the DropSeq of the last ShowUsers or DescribeUser: the server refuses the
// create CONFLICT when a user was dropped since, so a retry (pass the same WithRequestID and the same
// expectDropSeq) never brings back a dropped account. A retry derives the credential again with a fresh salt;
// the server answers it from its memory of the request id, refuses it by the drop fence, or, once the id has left
// the server's list of its last 256 request ids and nothing was dropped since, refuses it USER_EXISTS (the account
// the first attempt created is there).
func (c *Client) CreateUser(ctx context.Context, name, password string, roles []UserGrant, expectDropSeq int64, options ...CallOption) (UserResult, error) {
	credential, err := deriveCredential(password)
	if err != nil {
		return UserResult{}, err
	}
	defer wipeCredential(credential)
	grants := wireGrants(roles)
	return c.userChange(ctx, ringwire.RingAdminRequest{Cmd: ringwire.AdminCreateUser,
		User: &ringwire.RingUserRequest{Name: name, ExpectDropSeq: expectDropSeq, Roles: &grants, Credential: credential}}, options)
}

// AlterUser changes account name as change says; a new password is derived here and never sent.
func (c *Client) AlterUser(ctx context.Context, name string, change UserChange, options ...CallOption) (UserResult, error) {
	user := &ringwire.RingUserRequest{Name: name, ExpectSeq: change.ExpectSeq, Enabled: change.Enabled}
	if change.Password != nil {
		credential, err := deriveCredential(*change.Password)
		if err != nil {
			return UserResult{}, err
		}
		defer wipeCredential(credential)
		user.Credential = credential
	}
	if change.Roles != nil {
		grants := wireGrants(*change.Roles)
		user.Roles = &grants
	}
	return c.userChange(ctx, ringwire.RingAdminRequest{Cmd: ringwire.AdminAlterUser, User: user}, options)
}

// DropUser removes account name. expectSeq, when not nil, is the revision the caller last read.
// An absent name is a NOT_FOUND *Error.
func (c *Client) DropUser(ctx context.Context, name string, expectSeq *int64, options ...CallOption) (UserResult, error) {
	return c.userChange(ctx, ringwire.RingAdminRequest{Cmd: ringwire.AdminDropUser, User: &ringwire.RingUserRequest{Name: name, ExpectSeq: expectSeq}}, options)
}

// GrantRole adds grant to account name; a grant already held succeeds and changes nothing.
func (c *Client) GrantRole(ctx context.Context, name string, grant UserGrant, expectSeq *int64, options ...CallOption) (UserResult, error) {
	return c.userChange(ctx, ringwire.RingAdminRequest{Cmd: ringwire.AdminGrantRole,
		User: &ringwire.RingUserRequest{Name: name, ExpectSeq: expectSeq, Grant: ringwire.RingUserGrant(grant)}}, options)
}

// RevokeRole removes grant from account name; a grant not held succeeds and changes nothing.
func (c *Client) RevokeRole(ctx context.Context, name string, grant UserGrant, expectSeq *int64, options ...CallOption) (UserResult, error) {
	return c.userChange(ctx, ringwire.RingAdminRequest{Cmd: ringwire.AdminRevokeRole,
		User: &ringwire.RingUserRequest{Name: name, ExpectSeq: expectSeq, Grant: ringwire.RingUserGrant(grant)}}, options)
}

// ShowUsers lists every account with the store's revision and drop fence.
func (c *Client) ShowUsers(ctx context.Context) (UserList, error) {
	users, err := c.userAdmin(ctx, ringwire.RingAdminRequest{Cmd: ringwire.AdminShowUsers}, nil)
	if err != nil {
		return UserList{}, err
	}
	list := UserList{Users: make([]UserInfo, len(users.Users)), Revision: users.Revision, DropSeq: users.DropSeq}
	for i, row := range users.Users {
		list.Users[i] = userInfoOf(row)
	}
	return list, nil
}

// DescribeUser returns account name and the store's drop fence; an absent name is a NOT_FOUND *Error.
func (c *Client) DescribeUser(ctx context.Context, name string) (UserDescription, error) {
	users, err := c.userAdmin(ctx, ringwire.RingAdminRequest{Cmd: ringwire.AdminDescribeUser, User: &ringwire.RingUserRequest{Name: name}}, nil)
	if err != nil {
		return UserDescription{}, err
	}
	if users.User == nil {
		return UserDescription{}, errors.New("ring: the server answered describe_user without the user. Check that the server is a hoarddb server of this version")
	}
	return UserDescription{User: userInfoOf(*users.User), DropSeq: users.DropSeq}, nil
}

// PasswordMinLength is the shortest new password, in characters, the server accepts (its
// HOARDDB_PASSWORD_MIN_LENGTH), as it reported at login; 0 when it reported none. The server never receives a
// password, only the credential derived from it, so it cannot measure one: a caller that takes a new password
// for [Client.CreateUser] or [Client.AlterUser] checks it here.
func (c *Client) PasswordMinLength() int { return int(c.passwordMinLength.Load()) }
