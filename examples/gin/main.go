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

// Command gin is a users API on the Gin web framework, backed by hoardDB. Each
// user carries a Purchases queue of its own.
//
//	export HOARDDB_ADDR=localhost:7433 HOARDDB_ROOT_PASSWORD=PASSWORD HOARDDB_FINGERPRINT=SHA256:...
//	go run .
//	curl -d '{"name":"Ada","email":"ada@example.com","age":36}' -H 'Content-Type: application/json' localhost:8080/users
package main

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"log"
	"net/http"
	"os"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/hoarddb/hoarddb-bson/bson"
	ringwire "github.com/hoarddb/hoarddb-wire"

	"github.com/hoarddb/hoarddb-go/ring"
)

// User is the request, the response and the stored document: json tags face
// the web, binding tags validate, bson tags face the store.
type User struct {
	Name  string `json:"name" binding:"required" bson:"Name"`
	Email string `json:"email" binding:"required,email" bson:"Email"`
	Age   int    `json:"age" binding:"gte=0,lte=150" bson:"Age"`
}

// Purchase is one entry of a user's own Purchases queue.
type Purchase struct {
	Item string `json:"item" binding:"required" bson:"Item"`
}

func setUp(ctx context.Context, client *ring.Client) (*ring.Bucket, error) {
	// A second run finds the database there, which the server answers CONFLICT.
	if _, err := client.CreateDatabase(ctx, "app", 0); err != nil {
		var refusal *ring.Error
		if !errors.As(err, &refusal) || refusal.Code != ringwire.CodeConflict {
			return nil, err
		}
	}
	_, err := client.CreateBucket(ctx, "app", "User", []ring.FieldDecl{
		{Name: "Name", Type: "string"}, {Name: "Email", Type: "string"}, {Name: "Age", Type: "int"},
		{Name: "Purchases", Type: "fifoStore"}})
	if err != nil {
		return nil, err
	}
	return client.Bucket("app", "User"), nil
}

func newRouter(users *ring.Bucket) *gin.Engine {
	router := gin.Default() // logs each request and recovers from a panic
	router.POST("/users", func(c *gin.Context) {
		var user User
		if err := c.ShouldBindJSON(&user); err != nil {
			c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
			return
		}
		// The ring does not assign the id: the id is the entity's key, and the
		// caller writes it down. Here it is 8 random bytes, in hex.
		raw := make([]byte, 8)
		if _, err := rand.Read(raw); err != nil {
			c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
			return
		}
		id := hex.EncodeToString(raw)
		if _, err := users.Insert(c.Request.Context(), id, ring.Doc{"Name": user.Name, "Email": user.Email, "Age": user.Age}); err != nil {
			refuse(c, err)
			return
		}
		c.JSON(http.StatusCreated, gin.H{"id": id})
	})
	router.GET("/users/:id", func(c *gin.Context) {
		stored, err := users.Get(c.Request.Context(), c.Param("id"))
		if err != nil {
			refuse(c, err)
			return
		}
		var user User
		if err := bson.Unmarshal(stored, &user); err != nil {
			c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
			return
		}
		c.JSON(http.StatusOK, user)
	})
	router.POST("/users/:id/purchases", func(c *gin.Context) {
		var purchase Purchase
		if err := c.ShouldBindJSON(&purchase); err != nil {
			c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
			return
		}
		// A store belongs to a document, so the user has to exist first.
		if _, err := users.Get(c.Request.Context(), c.Param("id")); err != nil {
			refuse(c, err)
			return
		}
		// Field is no I/O: it names this user's own queue, found by the user's key.
		if _, err := users.Field(c.Param("id"), "Purchases").Push(c.Request.Context(), purchase); err != nil {
			refuse(c, err)
			return
		}
		c.Status(http.StatusCreated)
	})
	return router
}

// refuse answers 404 for what is not there and 500 for the rest, with the driver's message.
func refuse(c *gin.Context, err error) {
	if errors.Is(err, ring.ErrNotFound) {
		c.JSON(http.StatusNotFound, gin.H{"error": err.Error()})
		return
	}
	c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
}

func main() {
	gin.SetMode(gin.ReleaseMode)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second) // bounds the setup, not the server
	defer cancel()
	client, err := ring.Dial(ctx, ring.Options{ // the four variables every example reads
		Addr:        os.Getenv("HOARDDB_ADDR"),
		User:        os.Getenv("HOARDDB_ROOT_USER"),
		Password:    os.Getenv("HOARDDB_ROOT_PASSWORD"),
		Fingerprint: os.Getenv("HOARDDB_FINGERPRINT"),
	})
	if err != nil {
		log.Fatalf("connecting: %v", err)
	}
	defer func() { _ = client.Close() }()
	users, err := setUp(ctx, client)
	if err != nil {
		log.Fatalf("creating the User bucket: %v", err)
	}
	server := &http.Server{Addr: ":8080", Handler: newRouter(users), ReadHeaderTimeout: 5 * time.Second}
	log.Fatal(server.ListenAndServe())
}
