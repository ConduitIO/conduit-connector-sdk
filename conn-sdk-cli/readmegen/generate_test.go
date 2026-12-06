// Copyright © 2024 Meroxa, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package readmegen

import (
	"bytes"
	"os"
	"strings"
	"testing"

	"github.com/conduitio/yaml/v3"
	"github.com/google/go-cmp/cmp"
	"github.com/matryer/is"
)

func TestGenerate(t *testing.T) {
	is := is.New(t)

	specsRaw, err := os.ReadFile("./testdata/connector.yaml")
	is.NoErr(err)

	var data map[string]any
	err = yaml.Unmarshal(specsRaw, &data)
	is.NoErr(err)

	var buf bytes.Buffer
	opts := GenerateOptions{
		Data:       data,
		ReadmePath: "./testdata/test1.md",
		Out:        &buf,
	}

	err = Generate(opts)
	is.NoErr(err)

	wantBytes, err := os.ReadFile("./testdata/test1want.md")
	is.NoErr(err)
	want := string(wantBytes)
	is.Equal("", cmp.Diff(want, buf.String()))
}

// TestGenerate_QuotedDefaultIsValidYAML checks that a default containing double
// quotes and backslashes (the Go template used for topic and table names) still
// produces a pipeline example that parses, and that the parsed value is the
// default itself.
func TestGenerate_QuotedDefaultIsValidYAML(t *testing.T) {
	is := is.New(t)

	const def = `{{ index .Metadata "opencdc.collection" }} \d`
	data := map[string]any{
		"specification": map[string]any{
			"name": "test-connector",
			"destination": map[string]any{
				"parameters": []any{
					map[string]any{
						"name":        "table",
						"type":        "string",
						"description": "table name",
						"default":     def,
					},
				},
			},
		},
	}

	var buf bytes.Buffer
	err := Generate(GenerateOptions{
		Data:       data,
		ReadmePath: "./testdata/quoted_default.md",
		Out:        &buf,
	})
	is.NoErr(err)

	out := buf.String()
	start := strings.Index(out, "```yaml\n")
	end := strings.LastIndex(out, "```")
	is.True(start >= 0 && end > start)

	var doc struct {
		Pipelines []struct {
			Connectors []struct {
				Settings map[string]string `yaml:"settings"`
			} `yaml:"connectors"`
		} `yaml:"pipelines"`
	}
	is.NoErr(yaml.Unmarshal([]byte(out[start+len("```yaml\n"):end]), &doc))
	is.Equal(doc.Pipelines[0].Connectors[0].Settings["table"], def)
}
