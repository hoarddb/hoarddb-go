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

package conformance

import (
	"slices"
	"strings"
)

// A vector in the snapshot can name a behaviour a later build step has not
// built yet. Deferred says which, so leg 1 stays green while it holds those
// rows back: a held vector that still fails is logged, and one that passes
// fails the leg, so a step deletes its names from this file when it lands.

// prefixRules tag a vector by the start of its name, first match wins.
var prefixRules = []struct{ prefix, tag string }{
	// The one ring refusal the driver does not share: its topology decoder reads
	// a widened integer in a reply, which the server's decoder refuses.
	{"ring topology reply refused: a widened integer", "server-canonical"},
	// CLUSTER_PROBE is a node-to-node opcode; no driver sends or reads it.
	{"cluster probe", "cluster-probe"},
}

// StrictDecodersOnlyTag opens the notes of a corpus row that a lenient decoder does not share (handbook
// testing.md). The Go driver skips a top-level reply member it does not know (a deliberate
// choice of this driver), so it reads the tag and does not run the row; the server's own decoder refuses it, and Node.js and Python have no ring decoder yet.
const StrictDecodersOnlyTag = "Applies to strict decoders only (the server's decoder; Go is lenient since A10; Node and Python have no ring decoder yet)."

// StrictDecodersOnly reports whether the vector is tagged as a rule only strict decoders hold. Such a row is
// not deferred, which would fail the leg once it passed: it does not apply to this driver and is skipped.
func StrictDecodersOnly(vector Vector) bool {
	return strings.HasPrefix(vector.Notes, StrictDecodersOnlyTag)
}

// Deferred says why a vector is held back: a later phase owns it (a1Owned or
// a2Owned), or it is in drift. Rules apply in the order of this function, first
// match wins.
func Deferred(vector Vector) (tag string, held bool) {
	for _, rule := range prefixRules {
		if strings.HasPrefix(vector.Name, rule.prefix) {
			return rule.tag, true
		}
	}
	if vector.Request != nil {
		switch vector.Request.OpcodeName {
		case "BATCH":
			return "batch-verb", true
		}
	}
	if tag, owned := a1Owned[vector.Name]; owned {
		return tag, true
	}
	if tag, owned := a2Owned[vector.Name]; owned {
		return tag, true
	}
	if tag, owned := ringOwned[vector.Name]; owned {
		return tag, true
	}
	if drift[vector.Name] {
		return "drift", true
	}
	return "", false
}

// DeferredNames is every name in a1Owned, a2Owned, ringOwned and drift, sorted.
func DeferredNames() []string {
	names := make([]string, 0, len(a1Owned)+len(a2Owned)+len(ringOwned)+len(drift))
	for name := range ringOwned {
		names = append(names, name)
	}
	for name := range a1Owned {
		names = append(names, name)
	}
	for name := range a2Owned {
		names = append(names, name)
	}
	for name := range drift {
		names = append(names, name)
	}
	slices.Sort(names)
	return names
}

// a1Owned maps the rows phase A1 turns green to the step that does it.
var a1Owned = map[string]string{}

// a2Owned maps the rows phase A2 turns green to the step that does it. Each
// step deletes its own names as its rows pass, so a row that passes is never
// held back by a stale name.
var a2Owned = map[string]string{}

// ringOwned maps the ring rows for a command this driver does not encode yet to the gap that adds it.
// Global indexes are one such feature: the read by an index, the index word of a write reply and
// the four admin commands. The join-token statements are another. The row of describe_node with
// at_rest is held because the driver skips that member, so the reply does not encode back to its
// own bytes (TestTheDriverReadsANodeThatSaysItsFilesAreEncrypted holds that it is read). Each gap deletes its
// own names as its rows pass, so a row that passes is never held back by a stale name.
// clients/wire/cmd/ringconst holds the same rows out of ring-inputs.json (ringRowsAwaitingCodec) until the same gaps land.
var ringOwned = map[string]string{
	"ring list: by a global index":                                "global-index",
	"ring list: by a global index, a range, in reverse, one page": "global-index",
	"ring list: every bucket of a global index":                   "global-index",
	"ring count: by a global index":                               "global-index",
	"ring admin: create a global index":                           "global-index",
	"ring admin: describe a global index":                         "global-index",
	"ring admin: show the global indexes of a database":           "global-index",
	"ring admin: drop a global index":                             "global-index",
	"ring keyed: insert into an indexed bucket, index applied":    "global-index",
	"ring keyed: insert into an indexed bucket, index pending":    "global-index",
	"ring admin: join_token":                                      "join-token",
	"ring admin: join_token for a witness":                        "join-token",
	"ring admin: list the join tokens":                            "join-token",
	"ring admin: revoke a join token":                             "join-token",
	"ring admin: replace_node for a join token":                   "join-token",
	"ring admin: describe a member that encrypts its files":       "at-rest",
}

// drift holds the legacy rows whose request or answer changed in the snapshot
// and that no A1 step owns, measured by running leg 1 with the rules above.
var drift = map[string]bool{}
