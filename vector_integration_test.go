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

package hoarddb_test

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-bson/bson"
	"github.com/hoarddb/hoarddb-bson/bson/primitive"
	ringwire "github.com/hoarddb/hoarddb-wire"

	"github.com/hoarddb/hoarddb-go/internal/servertest"
	"github.com/hoarddb/hoarddb-go/ring"
)

// vectorTypePath is the shared rows of the vector field type, beside the driver vectors.
const vectorTypePath = "testdata/driver-vectors/vector-type.json"

// vectorTypeRows is the part of vector-type.json this test reads.
type vectorTypeRows struct {
	Format string `json:"format"`
	Words  []struct {
		Word     string `json:"word"`
		Accepted bool   `json:"accepted"`
		Message  string `json:"message"`
	} `json:"words"`
	Values []struct {
		Name     string `json:"name"`
		Declared string `json:"declared"`
		Subtype  byte   `json:"subtype"`
		ValueHex string `json:"value_hex"`
		Accepted bool   `json:"accepted"`
	} `json:"values"`
}

func readVectorTypeRows(t *testing.T) vectorTypeRows {
	t.Helper()
	raw, err := os.ReadFile(vectorTypePath)
	if err != nil {
		t.Fatalf("reading the vector type rows: %v", err)
	}
	var rows vectorTypeRows
	if err := json.Unmarshal(raw, &rows); err != nil {
		t.Fatalf("decoding %s: %v", vectorTypePath, err)
	}
	if rows.Format != "hoarddb-vector-type/1" || len(rows.Words) == 0 || len(rows.Values) == 0 {
		t.Fatalf("%s has format %q, %d words and %d values; this test reads hoarddb-vector-type/1", vectorTypePath, rows.Format, len(rows.Words), len(rows.Values))
	}
	return rows
}

// TestVectorFieldAgainstAServer declares vector fields through the driver, writes and reads a
// vector, and holds the server's verdict on every value row of vector-type.json to the row. It
// needs HOARDDB_SERVER_BIN built from a server with the vector type (cluster version 9).
func TestVectorFieldAgainstAServer(t *testing.T) {
	if beforeLevel9() {
		vectorRefusedBeforeLevel9(t)
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	scene := &ringScene{ctx: ctx, server: servertest.Start(t, servertest.Options{Env: map[string]string{
		"HOARDDB_NODE_ID": "vector-one",
	}})}
	client, err := ringDial(t, scene, scene.server.Password)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = client.Close() }()
	if _, err := client.CreateDatabase(ctx, "app", 0); err != nil {
		t.Fatal(err)
	}

	// Declaring: both forms, and the catalog answers the word as it was sent.
	created, err := client.CreateBucket(ctx, "app", "Article", []ring.FieldDecl{
		{Name: "Title", Type: "string"}, {Name: "Embedding", Type: "vector(4)"}, {Name: "Loose", Type: "vector"},
		{Name: "Memories", Type: "hashStore"},
	})
	if err != nil {
		t.Fatalf("CreateBucket with vector fields: %v", err)
	}
	wordOf := func(info ring.BucketInfo, name string) string {
		for _, field := range info.Fields {
			if field.Name == name {
				return field.Type
			}
		}
		return "(not declared)"
	}
	if wordOf(created, "Embedding") != "vector(4)" || wordOf(created, "Loose") != "vector" {
		t.Fatalf("the created bucket declares Embedding %s and Loose %s; want vector(4) and vector", wordOf(created, "Embedding"), wordOf(created, "Loose"))
	}
	altered, err := client.AlterBucket(ctx, "app", "Article", ring.AlterChange{Add: []ring.FieldDecl{{Name: "Summary", Type: "vector(2)"}}})
	if err != nil {
		t.Fatalf("AlterBucket adding a vector field: %v", err)
	}
	if wordOf(altered, "Summary") != "vector(2)" {
		t.Fatalf("the altered bucket declares Summary %s; want vector(2)", wordOf(altered, "Summary"))
	}
	described, err := client.DescribeBucket(ctx, "app", "Article")
	if err != nil || wordOf(described, "Embedding") != "vector(4)" || wordOf(described, "Summary") != "vector(2)" {
		t.Fatalf("DescribeBucket answers Embedding %s, Summary %s, %v; want the words as declared", wordOf(described, "Embedding"), wordOf(described, "Summary"), err)
	}

	// Writing and reading: the bytes come back as written, in a binary of subtype 0x00.
	article := client.Bucket("app", "Article")
	embedding := []float32{0.25, -0.5, 0.75, 1}
	if _, err := article.Insert(ctx, "a1", ring.Doc{"Title": "Units", "Embedding": ring.Vector(embedding), "Loose": ring.Vector([]float32{1, 0}), "Summary": nil}); err != nil {
		t.Fatalf("Insert with a vector: %v", err)
	}
	stored, err := article.Get(ctx, "a1")
	if err != nil {
		t.Fatal(err)
	}
	subtype, raw, ok := stored.Lookup("Embedding").BinaryOK()
	if !ok || subtype != 0 || !bytes.Equal(raw, ring.Vector(embedding)) {
		t.Fatalf("Get answered Embedding as subtype %#02x, % x (binary: %v); want the bytes written", subtype, raw, ok)
	}
	values, err := ring.VectorValues(raw)
	if err != nil || !slices.Equal(values, embedding) {
		t.Fatalf("VectorValues read %v, %v; want %v", values, err, embedding)
	}
	if _, err := article.Update(ctx, "a1", ring.Update{Set: bson.D{{Key: "Embedding", Value: ring.Vector([]float32{1, 2, 3, 4})}}}); err != nil {
		t.Fatalf("Update setting a vector: %v", err)
	}

	// A computing operator cannot write a vector: the server refuses it and changes nothing.
	_, err = article.Update(ctx, "a1", ring.Update{Inc: bson.D{{Key: "Embedding", Value: int64(1)}}})
	if refusal := ringRefusal(t, "an inc on a vector field", err); refusal.Code != ringwire.CodeFieldType {
		t.Fatalf("inc on a vector field was refused %s %q; want FIELD_TYPE", refusal.Code, refusal.Message)
	}

	// The wrong dimension is the server's FIELD_TYPE, and its text names the fix.
	_, err = article.Insert(ctx, "a2", ring.Doc{"Embedding": ring.Vector([]float32{1, 0})})
	refusal := ringRefusal(t, "an insert of two values into a vector(4) field", err)
	if refusal.Code != ringwire.CodeFieldType || !strings.Contains(refusal.Message, "vector(4)") || !strings.Contains(refusal.Message, "16 bytes") {
		t.Fatalf("the wrong dimension was refused %s %q; want FIELD_TYPE naming vector(4) and the 16 bytes to send", refusal.Code, refusal.Message)
	}

	// Every value row: the server's write door and the shared rows give the same verdict.
	rows := readVectorTypeRows(t)
	fieldOf := map[string]string{}
	var fields []ring.FieldDecl
	for _, row := range rows.Values {
		if _, known := fieldOf[row.Declared]; !known {
			fieldOf[row.Declared] = fmt.Sprintf("V%d", len(fields))
			fields = append(fields, ring.FieldDecl{Name: fieldOf[row.Declared], Type: row.Declared})
		}
	}
	if _, err := client.CreateBucket(ctx, "app", "Rows", fields); err != nil {
		t.Fatalf("CreateBucket for the value rows: %v", err)
	}
	bucket := client.Bucket("app", "Rows")
	for index, row := range rows.Values {
		value, err := hex.DecodeString(row.ValueHex)
		if err != nil {
			t.Fatalf("value row %q: %v", row.Name, err)
		}
		_, err = bucket.Insert(ctx, fmt.Sprintf("row-%d", index), ring.Doc{fieldOf[row.Declared]: primitive.Binary{Subtype: row.Subtype, Data: value}})
		var refused *ring.Error
		switch {
		case row.Accepted && err != nil:
			t.Errorf("value row %q (%s): the server refused it: %v; the row says accepted", row.Name, row.Declared, err)
		case !row.Accepted && err == nil:
			t.Errorf("value row %q (%s): the server wrote it; the row says refused", row.Name, row.Declared)
		case !row.Accepted && (!errors.As(err, &refused) || refused.Code != ringwire.CodeFieldType):
			t.Errorf("value row %q (%s): refused with %v; want FIELD_TYPE", row.Name, row.Declared, err)
		}
	}

	// Every word row: an accepted spelling is declared and answered back, a refused one is
	// INVALID_ARGUMENT with the row's sentence (the codec's, which is also the server's).
	var accepted []ring.FieldDecl
	for index, row := range rows.Words {
		if row.Accepted {
			accepted = append(accepted, ring.FieldDecl{Name: fmt.Sprintf("W%d", index), Type: row.Word})
			continue
		}
		_, err := client.CreateBucket(ctx, "app", "Refused", []ring.FieldDecl{{Name: "Embedding", Type: row.Word}})
		if err == nil || !strings.Contains(err.Error(), row.Message) {
			t.Errorf("CreateBucket with a field of type %q: %v; want the refusal %q", row.Word, err, row.Message)
		}
	}
	words, err := client.CreateBucket(ctx, "app", "Words", accepted)
	if err != nil {
		t.Fatalf("CreateBucket with every accepted word: %v", err)
	}
	for _, field := range accepted {
		if wordOf(words, field.Name) != field.Type {
			t.Errorf("field %s was declared %s and the catalog answers %s", field.Name, field.Type, wordOf(words, field.Name))
		}
	}

	// The same helper writes a store element's vector and a nearest query.
	for key, vector := range map[string][]float32{"north": {0, 1}, "east": {1, 0}, "south": {0, -1}} {
		if _, err := article.Put(ctx, "a1", "Memories", key, ring.Doc{"Vector": ring.Vector(vector)}); err != nil {
			t.Fatalf("Put of a memory: %v", err)
		}
	}
	nearest, err := article.Nearest(ctx, "a1", "Memories", ring.NearestQuery{Vector: ring.Vector([]float32{0.9, 0.1}), K: 2})
	if err != nil || len(nearest.Keys) != 2 || nearest.Keys[0] != "east" {
		t.Fatalf("Nearest answered keys %v, %v; want east first of two", nearest.Keys, err)
	}
}

// vectorRefusedBeforeLevel9 holds a server without the vector type to its refusal of the word.
func vectorRefusedBeforeLevel9(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	scene := &ringScene{ctx: ctx, server: servertest.Start(t, servertest.Options{})}
	client, err := ringDial(t, scene, scene.server.Password)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = client.Close() }()
	if _, err := client.CreateDatabase(ctx, "app", 0); err != nil {
		t.Fatal(err)
	}
	for _, word := range []string{"vector", "vector(4)"} {
		_, err := client.CreateBucket(ctx, "app", "Article", []ring.FieldDecl{{Name: "Embedding", Type: word}})
		if refusal := ringRefusal(t, "CreateBucket with "+word, err); refusal.Code != ringwire.CodeInvalidArgument || !strings.Contains(refusal.Message, "not a type word") {
			t.Fatalf("CreateBucket with %s on a server before cluster version 9: %v; want INVALID_ARGUMENT saying it is not a type word", word, refusal)
		}
	}
}

// TestNearestAllAgainstAServer searches a vector field across the documents of a bucket on a
// one-node cluster. It needs HOARDDB_SERVER_BIN built from a server with the bucket-wide nearest
// (cluster version 9).
func TestNearestAllAgainstAServer(t *testing.T) {
	if beforeLevel9() {
		t.Skip("a server before cluster version 9 declares no vector field: TestVectorFieldAgainstAServer holds it to the refusal")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	scene := &ringScene{ctx: ctx, server: servertest.Start(t, servertest.Options{Env: map[string]string{
		"HOARDDB_NODE_ID": "nearest-one",
	}})}
	client, err := ringDial(t, scene, scene.server.Password)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = client.Close() }()
	if _, err := client.CreateDatabase(ctx, "library", 0); err != nil {
		t.Fatal(err)
	}
	nearestAllScenario(ctx, t, client, "library")
}

// nearestAllScenario declares Article in database, writes six documents and holds NearestAll to
// what a search by hand gives: the order, the scores, both counts, the filter and the refusals.
func nearestAllScenario(ctx context.Context, t *testing.T, client *ring.Client, database string) {
	t.Helper()
	if _, err := client.CreateBucket(ctx, database, "Article", []ring.FieldDecl{
		{Name: "Title", Type: "string"}, {Name: "Lang", Type: "string"}, {Name: "Embedding", Type: "vector(3)"},
		{Name: "Loose", Type: "vector"}, {Name: "Notes", Type: "hashStore"},
	}); err != nil {
		t.Fatalf("CreateBucket Article: %v", err)
	}
	articles := client.Bucket(database, "Article")
	documents := []struct {
		id, lang  string
		embedding []float32
		loose     []float32
	}{
		{"a1", "en", []float32{1, 0, 0}, []float32{1, 0}},
		{"a2", "en", []float32{0, 1, 0}, []float32{0, 1}},
		{"a3", "de", []float32{0.6, 0.8, 0}, []float32{1, 0, 0}},
		{"a4", "en", nil, nil},
		{"a5", "de", []float32{0, 0, 1}, []float32{0.6, 0.8}},
		{"a6", "en", []float32{2, 0, 0}, nil},
	}
	for _, document := range documents {
		body := ring.Doc{"Title": "Article " + document.id, "Lang": document.lang}
		if document.embedding != nil {
			body["Embedding"] = ring.Vector(document.embedding)
		}
		if document.loose != nil {
			body["Loose"] = ring.Vector(document.loose)
		}
		if _, err := articles.Insert(ctx, document.id, body); err != nil {
			t.Fatalf("Insert %s: %v", document.id, err)
		}
	}
	idsOf := func(result ring.NearestResult) string {
		var ids []string
		for _, document := range result.Elements {
			ids = append(ids, document.Lookup("_id_").StringValue())
		}
		return strings.Join(ids, " ")
	}
	near := func(a, b float64) bool { return a-b < 1e-6 && b-a < 1e-6 }
	unitX := ring.Vector([]float32{1, 0, 0})

	// Cosine, the default: a1 and a6 point the same way and tie at 1, a3 is next at 0.6. a4 holds
	// no Embedding and is counted as skipped.
	cosine, err := articles.NearestAll(ctx, "Embedding", ring.NearestQuery{Vector: unitX, K: 3})
	if err != nil {
		t.Fatalf("NearestAll: %v", err)
	}
	if ids := idsOf(cosine); (ids != "a1 a6 a3" && ids != "a6 a1 a3") || len(cosine.Scores) != 3 || !near(cosine.Scores[0], 1) || !near(cosine.Scores[1], 1) || !near(cosine.Scores[2], 0.6) {
		t.Fatalf("NearestAll cosine k 3 answered %s with scores %v; want a1 and a6 at 1, then a3 at 0.6", idsOf(cosine), cosine.Scores)
	}
	if cosine.Scanned != 5 || cosine.Skipped != 1 || len(cosine.Keys) != 0 {
		t.Fatalf("scanned %d, skipped %d, keys %v; want 5 scored, 1 without the field and no keys", cosine.Scanned, cosine.Skipped, cosine.Keys)
	}
	if title, ok := cosine.Elements[2].Lookup("Title").StringValueOK(); !ok || title != "Article a3" {
		t.Fatalf("the third document is %v; want the whole document, Title included", cosine.Elements[2])
	}
	again, err := articles.NearestAll(ctx, "Embedding", ring.NearestQuery{Vector: unitX, K: 3})
	if err != nil || idsOf(again) != idsOf(cosine) {
		t.Fatalf("the same search answered %s then %s, %v; equal scores keep one order", idsOf(cosine), idsOf(again), err)
	}

	// The default k is 10: every scored document comes back.
	all, err := articles.NearestAll(ctx, "Embedding", ring.NearestQuery{Vector: unitX})
	if err != nil || len(all.Elements) != 5 {
		t.Fatalf("NearestAll with the default k answered %d documents, %v; want the 5 that hold a vector", len(all.Elements), err)
	}

	// Dot product ranks by length too, and l2 answers the negated distance.
	dot, err := articles.NearestAll(ctx, "Embedding", ring.NearestQuery{Vector: unitX, K: 2, Metric: "dot"})
	if err != nil || idsOf(dot) != "a6 a1" || !near(dot.Scores[0], 2) || !near(dot.Scores[1], 1) {
		t.Fatalf("NearestAll dot answered %s %v, %v; want a6 at 2 then a1 at 1", idsOf(dot), dot.Scores, err)
	}
	l2, err := articles.NearestAll(ctx, "Embedding", ring.NearestQuery{Vector: unitX, K: 1, Metric: "l2"})
	if err != nil || idsOf(l2) != "a1" || len(l2.Scores) != 1 {
		t.Fatalf("NearestAll l2 answered %s %v, %v; want a1, the exact match", idsOf(l2), l2.Scores, err)
	}

	// A filter: only the English documents are scored, and the others are in neither count.
	english, err := articles.NearestAll(ctx, "Embedding", ring.NearestQuery{Vector: ring.Vector([]float32{0, 1, 0}), K: 1, Filter: bson.D{{Key: "Lang", Value: "en"}}})
	if err != nil || idsOf(english) != "a2" || english.Scanned != 3 || english.Skipped != 1 {
		t.Fatalf("NearestAll where Lang is en answered %s, scanned %d, skipped %d, %v; want a2 of 3 scored and 1 skipped", idsOf(english), english.Scanned, english.Skipped, err)
	}
	nobody, err := articles.NearestAll(ctx, "Embedding", ring.NearestQuery{Vector: unitX, Filter: bson.D{{Key: "Lang", Value: "fr"}}})
	if err != nil || len(nobody.Elements) != 0 || nobody.Scanned != 0 || nobody.Skipped != 0 {
		t.Fatalf("NearestAll where Lang is fr answered %+v, %v; want no documents and no error", nobody, err)
	}

	// A bare vector field takes a query of any length; a vector of another length is skipped.
	loose, err := articles.NearestAll(ctx, "Loose", ring.NearestQuery{Vector: ring.Vector([]float32{1, 0}), K: 2})
	if err != nil || idsOf(loose) != "a1 a5" || loose.Scanned != 3 || loose.Skipped != 3 {
		t.Fatalf("NearestAll on Loose answered %s, scanned %d, skipped %d, %v; want a1 then a5, 3 scored, 3 skipped (two absent, one of 3 values)", idsOf(loose), loose.Scanned, loose.Skipped, err)
	}

	// The server's refusals name the fix.
	_, err = articles.NearestAll(ctx, "Embedding", ring.NearestQuery{Vector: ring.Vector([]float32{1, 0})})
	refusal := ringRefusal(t, "a query of 2 values on a vector(3) field", err)
	if refusal.Code != ringwire.CodeInvalidArgument || !strings.Contains(refusal.Message, "vector(3)") || !strings.Contains(refusal.Message, "12 bytes") {
		t.Fatalf("the wrong dimension was refused %s %q; want INVALID_ARGUMENT naming vector(3) and the 12 bytes to send", refusal.Code, refusal.Message)
	}
	_, err = articles.NearestAll(ctx, "Embedding", ring.NearestQuery{Vector: unitX, Filter: bson.D{{Key: "Language", Value: "en"}}})
	if refusal := ringRefusal(t, "a filter on a field the bucket does not declare", err); !strings.Contains(refusal.Message, "Language") {
		t.Fatalf("a filter on an undeclared field was refused %q; want it to name the field", refusal.Message)
	}

	// What the driver refuses itself: a store field and a scalar that is no vector.
	if _, err := articles.NearestAll(ctx, "Notes", ring.NearestQuery{Vector: unitX}); err == nil || !strings.Contains(err.Error(), "Bucket.Nearest") {
		t.Fatalf("NearestAll on a store field: %v; want it refused naming Bucket.Nearest", err)
	}
	if _, err := articles.NearestAll(ctx, "Title", ring.NearestQuery{Vector: unitX}); err == nil || !strings.Contains(err.Error(), "alter bucket Article") {
		t.Fatalf("NearestAll on a string field: %v; want it refused naming the alter command", err)
	}
}
