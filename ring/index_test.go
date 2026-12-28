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
	"reflect"
	"testing"
)

// memberFields is the field table of the vectors' indexed bucket when every index is ready.
var memberFields = []FieldInfo{{ID: 1, Name: "_id_", Type: "any"}, {ID: 2, Name: "Email", Type: "string", Index: "unique"},
	{ID: 3, Name: "Age", Type: "int", Index: "indexed"}, {ID: 4, Name: "City", Type: "string"}, {ID: 5, Name: "Team", Type: "string", Index: "indexed", Of: "Team"}}

var memberByCity = []IndexDecl{{Name: "ByCity", Components: []IndexComponent{{Field: "City"}, {Field: "Age", Desc: true}}}}

// TestCreateBucketDeclaredSendsItsIndexes: a field's index word and an ordered index go out as the vector
// row writes them, and the declaration that comes back carries both.
func TestCreateBucketDeclaredSendsItsIndexes(t *testing.T) {
	var got BucketInfo
	checkAdminExchange(t, "ring admin: create a bucket with indexes", func(ctx context.Context, client *Client) error {
		var err error
		got, err = client.CreateBucketDeclared(ctx, "app", "Member", BucketDeclaration{Indexes: memberByCity, Fields: []FieldDecl{
			{Name: "Email", Type: "string", Index: "unique"}, {Name: "Age", Type: "int", Index: "indexed"}, {Name: "City", Type: "string"},
			{Name: "Team", Type: "string", Index: "indexed", Of: "Team"}}})
		return err
	})
	if !reflect.DeepEqual(got.Fields, memberFields) {
		t.Errorf("the created bucket's fields are %+v, want %+v", got.Fields, memberFields)
	}
	if want := []IndexInfo{{ID: 1, Name: "ByCity", State: "ready", Components: memberByCity[0].Components}}; !reflect.DeepEqual(got.Indexes, want) {
		t.Errorf("the created bucket's indexes are %+v, want %+v", got.Indexes, want)
	}
}

// TestDescribeBucketReadsItsIndexes: a described bucket names its indexes and the global indexes it is in,
// and a unique index that failed says which documents ended it.
func TestDescribeBucketReadsItsIndexes(t *testing.T) {
	describe := func(vector string) BucketInfo {
		var got BucketInfo
		checkAdminExchange(t, vector, func(ctx context.Context, client *Client) error {
			var err error
			got, err = client.DescribeBucket(ctx, "app", "Member")
			return err
		})
		return got
	}
	ready := describe("ring admin: describe a bucket with indexes")
	if !reflect.DeepEqual(ready.Fields, memberFields) || len(ready.Indexes) != 1 || !reflect.DeepEqual(ready.GlobalIndexes, []string{"MembersByCity"}) {
		t.Errorf("the described bucket is %+v", ready)
	}
	failed := describe("ring admin: describe a bucket whose unique index failed").Fields[1]
	if failed.IndexState != "conflicted" || failed.IndexFailure != `documents "ada" and "bob" both hold Email "a@example.com"` {
		t.Errorf("the failed index reads %+v", failed)
	}
}

// TestAlterBucketChangesIndexes: add_index and drop_indexes go out as the vector row writes them, and the
// answer says how far the build is.
func TestAlterBucketChangesIndexes(t *testing.T) {
	var got BucketInfo
	checkAdminExchange(t, "ring admin: alter the indexes of a bucket", func(ctx context.Context, client *Client) error {
		var err error
		got, err = client.AlterBucket(ctx, "app", "Member", AlterChange{AddIndex: []IndexAdd{{Field: "Age"}}, DropIndexes: []string{"ByCity"}})
		return err
	})
	if age := got.Fields[2]; age.IndexState != "building" || age.IndexBuilt != 4096 || got.Indexes != nil {
		t.Errorf("the altered bucket reads Age %+v and indexes %+v, want 4096 slots built and no ordered index", age, got.Indexes)
	}
}
