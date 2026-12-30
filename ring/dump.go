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
	"time"

	"github.com/hoarddb/hoarddb-bson/bson"
	ringwire "github.com/hoarddb/hoarddb-wire"
)

// DumpSnapshot is an open dump session: one snapshot on every data member that is not down, each of its
// own moment, so entities on different nodes may come from different moments.
type DumpSnapshot struct {
	// ID names the session to [Bucket.Through], KeepDumpSnapshot and CloseDumpSnapshot.
	ID [16]byte
	// Epoch is the cluster epoch the snapshot was taken at; a later one ends it.
	Epoch int64
	// Nodes is how many members hold the snapshot.
	Nodes int
	// Expires is the time left until the snapshot's maximum age, which no call extends.
	Expires time.Duration
	// Idle is how long the snapshot lives without a call. Call KeepDumpSnapshot every Idle / 3.
	Idle time.Duration
}

// OpenDumpSnapshot opens a dump session over databases, or over every database the user can read when
// it is nil. Read through it with [Bucket.Through], keep it alive with [Client.KeepDumpSnapshot] and end
// it with [Client.CloseDumpSnapshot], also when the dump fails. It is sent once, because a second send
// would open a second session; one whose reply was lost ends by itself after its idle time. It needs
// cluster version 8.
func (c *Client) OpenDumpSnapshot(ctx context.Context, databases []string) (DumpSnapshot, error) {
	reply, err := c.admin(ctx, ringwire.RingAdminRequest{Cmd: ringwire.AdminDumpOpen, Databases: databases})
	if err != nil {
		return DumpSnapshot{}, err
	}
	dump := reply.Dump
	return DumpSnapshot{ID: dump.Snapshot, Epoch: dump.SnapshotEpoch, Nodes: int(dump.Nodes),
		Expires: time.Duration(dump.ExpiresMs) * time.Millisecond, Idle: time.Duration(dump.IdleMs) * time.Millisecond}, nil
}

// KeepDumpSnapshot resets the idle time of the session and returns how long is left until its maximum
// age. A refusal with code SNAPSHOT_ENDED means one member no longer holds the snapshot: stop, and open
// a new session to start again.
func (c *Client) KeepDumpSnapshot(ctx context.Context, snapshot [16]byte) (expires time.Duration, err error) {
	reply, err := c.admin(ctx, ringwire.RingAdminRequest{Cmd: ringwire.AdminDumpKeepalive, Snapshot: snapshot[:]})
	if err != nil {
		return 0, err
	}
	return time.Duration(reply.Dump.ExpiresMs) * time.Millisecond, nil
}

// CloseDumpSnapshot ends the session and returns how many members still held it. Closing a session that
// already ended is no error.
func (c *Client) CloseDumpSnapshot(ctx context.Context, snapshot [16]byte) (nodes int, err error) {
	reply, err := c.admin(ctx, ringwire.RingAdminRequest{Cmd: ringwire.AdminDumpClose, Snapshot: snapshot[:]})
	if err != nil {
		return 0, err
	}
	return int(reply.Dump.Nodes), nil
}

// SnapshotBucket reads one bucket through a dump session. It has the five reads a snapshot serves and
// nothing else; each works as the [Bucket] method of its name, on the data as it was when the snapshot
// was taken. A read whose snapshot ended is refused with code SNAPSHOT_ENDED and is never answered from
// the current data. The fields and types are the bucket's current declaration.
type SnapshotBucket struct{ bucket Bucket }

// Through returns the bucket as the dump session named by snapshot sees it. See
// [Client.OpenDumpSnapshot].
func (b *Bucket) Through(snapshot [16]byte) *SnapshotBucket {
	return &SnapshotBucket{bucket: Bucket{client: b.client, database: b.database, bucket: b.bucket, snapshot: snapshot}}
}

// check refuses the all-zero id: the wire reads it as no snapshot, so the read would answer from the
// current data.
func (s *SnapshotBucket) check() error {
	if s.bucket.snapshot == ([16]byte{}) {
		return refuse(ringwire.CodeInvalidArgument, "this read names an all-zero dump snapshot, which is none. Pass Through the ID that OpenDumpSnapshot returned")
	}
	return nil
}

// List is [Bucket.List] through the snapshot. page.Expand and page.Local are refused. A bucket created,
// or dropped and created again, after the snapshot was taken is NOT_FOUND.
func (s *SnapshotBucket) List(ctx context.Context, filter any, page PageRequest) (EntryPage, error) {
	if err := s.check(); err != nil {
		return EntryPage{}, err
	}
	return s.bucket.List(ctx, filter, page)
}

// Get is [Bucket.Get] through the snapshot.
func (s *SnapshotBucket) Get(ctx context.Context, id string) (bson.Raw, error) {
	if err := s.check(); err != nil {
		return nil, err
	}
	return s.bucket.Get(ctx, id)
}

// GetFields is [Bucket.GetFields] through the snapshot.
func (s *SnapshotBucket) GetFields(ctx context.Context, id string, fields []string) (bson.Raw, error) {
	if err := s.check(); err != nil {
		return nil, err
	}
	return s.bucket.GetFields(ctx, id, fields)
}

// StoreList is [Bucket.StoreList] through the snapshot.
func (s *SnapshotBucket) StoreList(ctx context.Context, id, field string, limit int, after []byte) (ElementPage, error) {
	if err := s.check(); err != nil {
		return ElementPage{}, err
	}
	return s.bucket.StoreList(ctx, id, field, limit, after)
}

// StoreCount is [Bucket.StoreCount] through the snapshot.
func (s *SnapshotBucket) StoreCount(ctx context.Context, id, field string) (int64, error) {
	if err := s.check(); err != nil {
		return 0, err
	}
	return s.bucket.StoreCount(ctx, id, field)
}
