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

// Command trust connects to a hoardDB node the way a program should: it says
// which server it means, by fingerprint, before it sends a password.
//
//	export HOARDDB_ADDR=localhost:7433 HOARDDB_ROOT_PASSWORD=PASSWORD HOARDDB_FINGERPRINT=SHA256:...
//	go run ./examples/trust
//
// With no fingerprint the program uses ~/.hoarddb/known_servers, the file the
// hoardDB command line tool writes. For a throwaway node on this machine there
// is one more way, spelled out so it cannot be done by accident:
//
//	go run ./examples/trust -first-sight
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"time"

	ringwire "github.com/hoarddb/hoarddb-wire"

	"github.com/hoarddb/hoarddb-go/hoarddbwire/trust"
	"github.com/hoarddb/hoarddb-go/ring"
)

func main() {
	ctx, stop := context.WithTimeout(context.Background(), 30*time.Second)
	defer stop()
	if err := run(ctx, os.Args[1:], os.Getenv, os.Stdout, os.Stderr); err != nil {
		fmt.Fprintln(os.Stderr, err)
		stop()
		os.Exit(1)
	}
}

func run(ctx context.Context, args []string, getenv func(string) string, stdout, stderr io.Writer) error {
	flags := flag.NewFlagSet("trust", flag.ContinueOnError)
	flags.SetOutput(stderr)
	addr := flags.String("addr", orDefault(getenv("HOARDDB_ADDR"), "localhost:7433"),
		"host:port of the node's driver listener")
	firstSight := flags.Bool("first-sight", false,
		"accept the key the node presents, without a pin (local development only)")
	if err := flags.Parse(args); err != nil {
		return err
	}

	options := ring.Options{Addr: *addr, User: orDefault(getenv("HOARDDB_ROOT_USER"), "admin"),
		Password: getenv("HOARDDB_ROOT_PASSWORD")}
	switch {
	case getenv("HOARDDB_FINGERPRINT") != "":
		// The production path: pinned, compared before any credential is sent.
		options.Fingerprint = getenv("HOARDDB_FINGERPRINT")
	case *firstSight:
		// The ring package has no trust prompt, because a library has no terminal
		// to ask on: accepting a key it cannot check is the caller's decision.
		options.Insecure = true
	default:
		home, err := os.UserHomeDir()
		if err != nil {
			return fmt.Errorf("finding ~/.hoarddb/known_servers (set HOARDDB_FINGERPRINT to pin the server instead): %w", err)
		}
		options.KnownServers = filepath.Join(home, ".hoarddb", "known_servers")
	}

	client, err := ring.Dial(ctx, options)
	if err != nil {
		return explain(err)
	}
	defer func() { _ = client.Close() }()
	node, err := client.DescribeNode(ctx) // one round trip, and the session is proven to work
	if err != nil {
		return explain(err)
	}
	_, err = fmt.Fprintf(stdout, "connected: hoardDB %s on %s, %d member(s), serving %s\n",
		node.Version, *addr, node.Members, node.Serving)
	return err
}

// explain adds nothing to an error the driver already wrote with its fix; it
// only shows how a program branches on the class.
func explain(err error) error {
	var unknown *trust.UnknownServerError
	var changed *trust.KeyChangedError
	var mismatch *trust.MismatchError
	var refusal *ring.Error
	switch {
	case errors.As(err, &unknown), errors.As(err, &changed), errors.As(err, &mismatch):
		return fmt.Errorf("not connecting, the server could not be verified: %w", err)
	case errors.As(err, &refusal) && refusal.Code == ringwire.CodePermissionDenied:
		return fmt.Errorf("the server was verified but refused the login: %w", err)
	default:
		return err
	}
}

func orDefault(value, fallback string) string {
	if value == "" {
		return fallback
	}
	return value
}
