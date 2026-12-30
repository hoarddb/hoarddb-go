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
	"encoding/json"
	"regexp"
	"slices"
	"strings"
	"testing"

	ringwire "github.com/hoarddb/hoarddb-wire"
)

const skillPath = "skills/hoarddb-go/SKILL.md"

// skillLineLimit keeps the skill small enough to be read whole at the start of a task.
const skillLineLimit = 200

func skillText(t *testing.T) string {
	t.Helper()
	text := readFile(skillPath)
	if text == "" {
		t.Fatalf("%s is missing or empty", skillPath)
	}
	return text
}

func TestSkillSnippetsCompile(t *testing.T) {
	if testing.Short() {
		t.Skip("shells out to go vet")
	}
	for _, failure := range compileReadmeBlocks(t, skillPath) {
		t.Error(failure)
	}
}

// TestSkillOpensWithTheStartExample ties the skill's program to examples/start, which the
// examples test runs twice against a server.
func TestSkillOpensWithTheStartExample(t *testing.T) {
	blocks, _ := goBlocks(skillText(t))
	if len(blocks) == 0 {
		t.Fatal("the skill has no Go block")
	}
	source := readFile("examples/start/main.go")
	at := strings.Index(source, "\npackage main\n")
	if at < 0 {
		t.Fatal("examples/start/main.go is missing")
	}
	if want := strings.TrimSpace(source[at:]); strings.TrimSpace(blocks[0]) != want {
		t.Error("the skill's first program is not examples/start/main.go: copy the example into the skill")
	}
}

// TestSkillNamesEveryErrorCode fails when the driver learns a code the skill does not explain, or
// the skill explains one that is gone.
func TestSkillNamesEveryErrorCode(t *testing.T) {
	_, section, found := strings.Cut(skillText(t), "\n## Error codes\n")
	if !found {
		t.Fatal("the skill has no section 'Error codes'")
	}
	section, _, _ = strings.Cut(section, "\n## ")
	var named []string
	for _, match := range regexp.MustCompile("`([A-Z]+(?:_[A-Z]+)*)`").FindAllStringSubmatch(section, -1) {
		named = append(named, match[1])
	}
	for _, code := range ringwire.Codes() {
		if code.Exit() != 0 && !slices.Contains(named, code.String()) { // exit 0 is node to node only
			t.Errorf("the skill does not name %s", code)
		}
		named = slices.DeleteFunc(named, func(name string) bool { return name == code.String() })
	}
	for _, name := range named {
		t.Errorf("the skill names %s, which this driver does not have", name)
	}
}

// TestSkillNamesTheVersionItIsFor compares the skill's version line with the newest release in
// CHANGELOG.md, so a release cannot ship last release's skill.
func TestSkillNamesTheVersionItIsFor(t *testing.T) {
	release := regexp.MustCompile(`(?m)^## (v\d+\.\d+\.\d+)`).FindStringSubmatch(readFile("CHANGELOG.md"))
	if release == nil {
		t.Fatal("CHANGELOG.md names no release")
	}
	if want := "Written for hoarddb-go " + release[1]; !strings.Contains(skillText(t), want) {
		t.Errorf("the skill should say %q: read it again against the changelog, then change the line", want)
	}
}

func TestSkillIsShortAndHasItsHeader(t *testing.T) {
	text := skillText(t)
	if lines := strings.Count(text, "\n"); lines > skillLineLimit {
		t.Errorf("the skill has %d lines, more than %d", lines, skillLineLimit)
	}
	header := regexp.MustCompile(`^---\nname: hoarddb-go\ndescription: (.+)\n---\n`).FindStringSubmatch(text)
	if header == nil {
		t.Fatal("the skill must open with a header that holds its name and description, or no agent loads it")
	}
	// The header is YAML, where an unquoted value that holds ": " is an error. A JSON string is
	// always a valid YAML string, so asking for one checks the value without a YAML parser.
	var description string
	if err := json.Unmarshal([]byte(header[1]), &description); err != nil || description == "" {
		t.Errorf("the description must be one double-quoted string (%v): %s", err, header[1])
	}
}
