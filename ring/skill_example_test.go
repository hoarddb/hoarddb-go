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
	"errors"
	"fmt"
	"os"
	"strings"
	"testing"

	ringwire "github.com/hoarddb/hoarddb-wire"

	"github.com/hoarddb/hoarddb-go/ring"
)

// lines collects what the skill's example prints. Its method has the name of fmt.Println, so the
// example's own text runs here unchanged.
type lines struct{ strings.Builder }

func (l *lines) Println(words ...any) { fmt.Fprintln(&l.Builder, words...) }

// reportWrite holds the error handling of skills/hoarddb-go/SKILL.md, word for word.
func reportWrite(fmt *lines, err error) {
	// skill example: begin
	var refusal *ring.Error
	switch {
	case ring.IsUnknownOutcome(err): // ask this first: it can wrap a refusal
		fmt.Println("maybe stored; send it again under the same request id")
	case errors.As(err, &refusal):
		fmt.Println("refused:", refusal.Code, refusal.Message)
	}
	// skill example: end
}

// TestSkillErrorExampleTellsAnUnknownOutcomeFromARefusal: an unknown outcome wraps the refusal that
// caused it, so an example that asks for a refusal first calls a write refused that may be stored.
func TestSkillErrorExampleTellsAnUnknownOutcomeFromARefusal(t *testing.T) {
	for name, scenario := range map[string]struct {
		err  error
		want string
	}{
		"refused": {
			&ring.Error{Code: ringwire.CodeDocumentExists, Message: "ada is taken"},
			"refused: DOCUMENT_EXISTS ada is taken\n",
		},
		"unknown": {
			ring.UnknownOutcome(&ring.Error{Code: ringwire.CodeUnavailable, Message: "no owner"}),
			"maybe stored; send it again under the same request id\n",
		},
		"stored": {nil, ""},
	} {
		t.Run(name, func(t *testing.T) {
			var printed lines
			reportWrite(&printed, scenario.err)
			if printed.String() != scenario.want {
				t.Errorf("the example prints %q, want %q", printed.String(), scenario.want)
			}
		})
	}
}

// TestSkillErrorExampleIsTheOneTested keeps the skill's text and reportWrite the same.
func TestSkillErrorExampleIsTheOneTested(t *testing.T) {
	source, err := os.ReadFile("skill_example_test.go")
	if err != nil {
		t.Fatal(err)
	}
	_, rest, _ := strings.Cut(string(source), "\t// skill example: begin\n")
	tested, _, found := strings.Cut(rest, "\t// skill example: end\n")
	if !found {
		t.Fatal("reportWrite has lost its begin and end marks")
	}
	tested = strings.TrimPrefix(strings.ReplaceAll(tested, "\n\t", "\n"), "\t")
	skill, err := os.ReadFile("../skills/hoarddb-go/SKILL.md")
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(skill), tested+"```\n") {
		t.Errorf("the skill's error example is not the one tested here:\n%s", tested)
	}
}
