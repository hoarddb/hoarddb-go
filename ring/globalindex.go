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

	ringwire "github.com/hoarddb/hoarddb-wire"
)

// GlobalIndexKind is one bucket a global index spans and the 1 to 4 fields of it that make the index.
// The first field is the value the index is read by and takes no direction; the others order the
// entries. Every kind of an index has the same number of fields, of the same types and directions.
type GlobalIndexKind struct {
	Bucket     string
	Components []IndexComponent
}

// GlobalIndexInfo is a global index as the server answers it.
type GlobalIndexInfo struct {
	Database, Name string
	// State is "ready" once reads may use the index, "building" before that, and "dropping" when a drop
	// of it has started.
	State string
	// Kinds are the buckets the index spans, in the order they were declared.
	Kinds []GlobalIndexKind
}

// CreateGlobalIndex declares the global index name in database over 1 to 8 buckets, indexes the
// documents they already hold, and returns the index. One index then finds the documents of all its
// buckets that share a value. It needs the db-manager role on the database.
//
// The server builds for up to 20 seconds in one call. An index that is not finished by then is an
// UNAVAILABLE [*Error] that says how many slots are done: call CreateGlobalIndex again with the same
// arguments, and it goes on from there. The progress is kept on the node that answered, so call it on a client
// dialed to the same address: another node starts the build over. The same call for an index that is ready changes nothing, so it is
// also what to do when [IsUnknownOutcome] is true. The driver never repeats it by itself. The same name
// with other kinds is refused, and so is a buffered or a memory database.
//
// A context with no deadline gets the server's build time on top of Options.RequestTimeout.
func (c *Client) CreateGlobalIndex(ctx context.Context, database, name string, kinds []GlobalIndexKind) (GlobalIndexInfo, error) {
	declared := make([]ringwire.RingAdminIndexKind, len(kinds))
	for i, kind := range kinds {
		declared[i] = ringwire.RingAdminIndexKind{Bucket: kind.Bucket, Components: make([]ringwire.RingAdminIndexComponent, len(kind.Components))}
		for at, component := range kind.Components {
			declared[i].Components[at] = ringwire.RingAdminIndexComponent(component)
		}
	}
	reply, err := c.admin(ctx, ringwire.RingAdminRequest{Cmd: ringwire.AdminCreateGlobalIndex, Database: database, Name: name, Kinds: declared})
	if err != nil {
		return GlobalIndexInfo{}, err
	}
	created := GlobalIndexInfo{Database: database, Name: reply.GlobalIndex.Name, State: reply.GlobalIndex.State, Kinds: make([]GlobalIndexKind, len(reply.GlobalIndex.Kinds))}
	for i, kind := range reply.GlobalIndex.Kinds {
		created.Kinds[i] = GlobalIndexKind{Bucket: kind.Bucket, Components: make([]IndexComponent, len(kind.Components))}
		for at, component := range kind.Components {
			created.Kinds[i].Components[at] = IndexComponent(component)
		}
	}
	return created, nil
}
