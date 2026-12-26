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

package ring_test

import (
	"context"
	"fmt"
	"log"

	"github.com/hoarddb/hoarddb-bson/bson"

	"github.com/hoarddb/hoarddb-go/ring"
)

// ExampleBucket_NearestAll finds the three articles closest to a query embedding, then the
// closest among the English ones. The search is exact: the server scores every document the
// filter keeps on each call and says how many. It needs a server at cluster version 9 with
//
//	create bucket Article in app { Title string, Lang string, Embedding vector(3) }
//
// so it is compiled by go test and not run.
func ExampleBucket_NearestAll() {
	ctx := context.Background()
	client, err := ring.Dial(ctx, ring.Options{
		Addr: "localhost:7433", User: "admin", Password: "the admin password", Insecure: true, // local development only
	})
	if err != nil {
		log.Fatal(err)
	}
	defer func() {
		if err := client.Close(); err != nil {
			log.Printf("closing the client: %v", err)
		}
	}()
	articles := client.Bucket("app", "Article")

	// One embedding per document, from the same model as the query.
	if _, err := articles.Insert(ctx, "a1", ring.Doc{"Title": "Tea at home", "Lang": "en", "Embedding": ring.Vector([]float32{1, 0, 0})}); err != nil {
		log.Fatal(err)
	}

	query := ring.Vector([]float32{0.9, 0.1, 0})
	hits, err := articles.NearestAll(ctx, "Embedding", ring.NearestQuery{Vector: query, K: 3})
	if err != nil {
		log.Fatal(err)
	}
	for i, article := range hits.Elements { // whole documents, best first
		fmt.Println(article.Lookup("_id_").StringValue(), article.Lookup("Title").StringValue(), hits.Scores[i])
	}
	fmt.Println(hits.Scanned, "articles scored,", hits.Skipped, "without an embedding")

	english := bson.D{{Key: "Lang", Value: "en"}}
	hits, err = articles.NearestAll(ctx, "Embedding", ring.NearestQuery{Vector: query, K: 1, Filter: english})
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println(len(hits.Elements), "of", hits.Scanned, "English articles")
}
