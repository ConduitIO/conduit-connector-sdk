// Copyright © 2026 Meroxa, Inc.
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

package sdk

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/conduitio/conduit-commons/lang"
	"github.com/conduitio/conduit-commons/opencdc"
	"github.com/conduitio/conduit-connector-sdk/schema"
)

// readThroughSchemaChain reads rec through schema extraction and encoding, as
// the default source middleware chain does, and returns the record the engine
// would receive and the payload schema attached to it.
func readThroughSchemaChain(t *testing.T, rec opencdc.Record) (opencdc.Record, schema.Schema, error) {
	t.Helper()
	ctx := context.Background()
	extraction := (&SourceWithSchemaExtraction{
		SchemaTypeStr:  schema.TypeAvro.String(),
		PayloadEnabled: lang.Ptr(true),
		PayloadSubject: lang.Ptr("payload"),
		KeyEnabled:     lang.Ptr(false),
		KeySubject:     lang.Ptr("key"),
	}).Wrap(&auditOneRecordSource{rec: rec})
	src := (&SourceWithEncoding{}).Wrap(extraction)

	got, err := src.Read(ctx)
	if err != nil {
		return opencdc.Record{}, schema.Schema{}, err
	}
	subject, err := got.Metadata.GetPayloadSchemaSubject()
	if err != nil {
		t.Fatalf("payload schema subject not attached: %v", err)
	}
	version, err := got.Metadata.GetPayloadSchemaVersion()
	if err != nil {
		t.Fatalf("payload schema version not attached: %v", err)
	}
	sch, err := schema.Get(ctx, subject, version)
	if err != nil {
		t.Fatalf("payload schema not found: %v", err)
	}
	return got, sch, nil
}

func decodePayload(t *testing.T, sch schema.Schema, d opencdc.Data) opencdc.StructuredData {
	t.Helper()
	var out opencdc.StructuredData
	if err := sch.Unmarshal(d.Bytes(), &out); err != nil {
		t.Fatalf("decode: %v", err)
	}
	return out
}

// Invariant 6: schema handling never silently mangles data. Before this fix
// the payload schema was inferred from the after image only and the before
// image was encoded with it, so a field present only in before was dropped
// without an error.
//
// guard: payload-schema-covers-before tests=TestSourceSchemaChain_BeforeOnlyFieldIsKept
func TestSourceSchemaChain_BeforeOnlyFieldIsKept(t *testing.T) {
	rec := opencdc.Record{
		Metadata: opencdc.Metadata{opencdc.MetadataCollection: "before_only"},
		Payload: opencdc.Change{
			Before: opencdc.StructuredData{"id": int64(1), "legacy": "old value"},
			After:  opencdc.StructuredData{"id": int64(1)},
		},
	}
	got, sch, err := readThroughSchemaChain(t, rec)
	if err != nil {
		t.Fatalf("before-only field: want delivery, got %v", err)
	}
	before := decodePayload(t, sch, got.Payload.Before)
	if want := (opencdc.StructuredData{"id": int64(1), "legacy": "old value"}); !reflect.DeepEqual(before, want) {
		t.Fatalf("before image changed: got %#v, want %#v", before, want)
	}
	if after := decodePayload(t, sch, got.Payload.After); after["id"] != int64(1) {
		t.Fatalf("after image changed: %#v", after)
	}
}

// A field only in after, or a field whose type changed, makes Marshal of the
// before image fail ("missing required field"). Before the fix the record
// returned an error on every read, so the pipeline stopped on every restart.
func TestSourceSchemaChain_Mismatch(t *testing.T) {
	for name, change := range map[string]opencdc.Change{
		"after-only field": {
			Before: opencdc.StructuredData{"id": int64(1)},
			After:  opencdc.StructuredData{"id": int64(1), "added": "x"},
		},
		"type change": {
			Before: opencdc.StructuredData{"id": int64(1), "v": "text"},
			After:  opencdc.StructuredData{"id": int64(1), "v": int64(7)},
		},
	} {
		t.Run(name, func(t *testing.T) {
			rec := opencdc.Record{Metadata: opencdc.Metadata{opencdc.MetadataCollection: "mismatch"}, Payload: change}
			got, sch, err := readThroughSchemaChain(t, rec)
			if err != nil {
				t.Fatalf("read failed: %v", err)
			}
			before := decodePayload(t, sch, got.Payload.Before)
			after := decodePayload(t, sch, got.Payload.After)
			for k, v := range change.Before.(opencdc.StructuredData) {
				if !reflect.DeepEqual(normalize(before[k]), normalize(v)) {
					t.Errorf("before lost %q (want %#v), got %#v", k, v, before)
				}
			}
			for k := range change.After.(opencdc.StructuredData) {
				if !reflect.DeepEqual(normalize(after[k]), normalize(change.After.(opencdc.StructuredData)[k])) {
					t.Errorf("after lost %q, got %#v", k, after)
				}
			}
		})
	}
}

func TestSourceSchemaChain_MoreShapes(t *testing.T) {
	now := time.Now().UTC().Truncate(time.Microsecond)
	for name, change := range map[string]opencdc.Change{
		"nil in after, value in before": {
			Before: opencdc.StructuredData{"id": int64(1), "n": int64(5)},
			After:  opencdc.StructuredData{"id": int64(1), "n": nil},
		},
		"nested record differs": {
			Before: opencdc.StructuredData{"id": int64(1), "o": map[string]any{"a": "x", "gone": int64(1)}},
			After:  opencdc.StructuredData{"id": int64(1), "o": map[string]any{"a": "x", "new": true}},
		},
		"array of different item types": {
			Before: opencdc.StructuredData{"id": int64(1), "l": []any{"a", "b"}},
			After:  opencdc.StructuredData{"id": int64(1), "l": []any{int64(1)}},
		},
		"time and string": {
			Before: opencdc.StructuredData{"id": int64(1), "t": now},
			After:  opencdc.StructuredData{"id": int64(1), "t": "yesterday"},
		},
	} {
		t.Run(name, func(t *testing.T) {
			rec := opencdc.Record{Metadata: opencdc.Metadata{opencdc.MetadataCollection: "more"}, Payload: change}
			got, sch, err := readThroughSchemaChain(t, rec)
			if err != nil {
				t.Fatalf("read failed: %v", err)
			}
			for label, want := range map[string]opencdc.Data{"before": change.Before, "after": change.After} {
				var d opencdc.Data = got.Payload.Before
				if label == "after" {
					d = got.Payload.After
				}
				back := decodePayload(t, sch, d)
				for k, v := range want.(opencdc.StructuredData) {
					if v == nil {
						continue
					}
					if !reflect.DeepEqual(normalize(back[k]), normalize(v)) {
						t.Errorf("%s.%s: want %#v, got %#v", label, k, v, back[k])
					}
				}
			}
		})
	}
}

// normalize maps the decoded form of nested values onto the input's, where a
// nested record decodes as a map and an empty/absent field as nil.
func normalize(v any) any {
	if m, ok := v.(map[string]any); ok {
		out := map[string]any{}
		for k, x := range m {
			if x != nil {
				out[k] = normalize(x)
			}
		}
		return out
	}
	if m, ok := v.(opencdc.StructuredData); ok {
		return normalize(map[string]any(m))
	}
	return v
}

// Images of the same shape keep the schema they always had: no field becomes
// optional, so existing registered schemas and consumers are unchanged.
func TestSourceSchemaChain_SameShapeSchemaUnchanged(t *testing.T) {
	rec := opencdc.Record{
		Metadata: opencdc.Metadata{opencdc.MetadataCollection: "same_shape"},
		Payload: opencdc.Change{
			Before: opencdc.StructuredData{"id": int64(1), "v": "a"},
			After:  opencdc.StructuredData{"id": int64(1), "v": "b"},
		},
	}
	_, sch, err := readThroughSchemaChain(t, rec)
	if err != nil {
		t.Fatal(err)
	}
	want := `{"name":"record","type":"record","fields":[{"name":"id","type":"long"},{"name":"v","type":"string"}]}`
	if string(sch.Bytes) != want {
		t.Fatalf("schema changed for same-shape images:\n got %s\nwant %s", sch.Bytes, want)
	}
}

// The shape cache must tell apart records with the same After and different
// Before.
func TestSourceSchemaChain_ShapeCacheKeysBefore(t *testing.T) {
	ctx := context.Background()
	extraction := (&SourceWithSchemaExtraction{
		SchemaTypeStr:  schema.TypeAvro.String(),
		PayloadEnabled: lang.Ptr(true),
		PayloadSubject: lang.Ptr("payload"),
		KeyEnabled:     lang.Ptr(false),
		KeySubject:     lang.Ptr("key"),
	})
	src := &auditSeqSource{recs: []opencdc.Record{
		{Metadata: opencdc.Metadata{opencdc.MetadataCollection: "cachenil"}, Payload: opencdc.Change{Before: opencdc.StructuredData{"id": int64(1), "v": nil}, After: opencdc.StructuredData{"id": int64(1), "v": nil}}},
		{Metadata: opencdc.Metadata{opencdc.MetadataCollection: "cachenil"}, Payload: opencdc.Change{Before: opencdc.StructuredData{"id": int64(1), "v": int64(5)}, After: opencdc.StructuredData{"id": int64(1), "v": nil}}},
		{Metadata: opencdc.Metadata{opencdc.MetadataCollection: "cache"}, Payload: opencdc.Change{Before: opencdc.StructuredData{"id": int64(1)}, After: opencdc.StructuredData{"id": int64(1)}}},
		{Metadata: opencdc.Metadata{opencdc.MetadataCollection: "cache"}, Payload: opencdc.Change{Before: opencdc.StructuredData{"id": int64(1), "old": "x"}, After: opencdc.StructuredData{"id": int64(1)}}},
	}}
	wrapped := (&SourceWithEncoding{}).Wrap(extraction.Wrap(src))
	for i := 0; i < 4; i++ {
		got, err := wrapped.Read(ctx)
		if err != nil {
			t.Fatal(err)
		}
		subject, _ := got.Metadata.GetPayloadSchemaSubject()
		version, _ := got.Metadata.GetPayloadSchemaVersion()
		sch, err := schema.Get(ctx, subject, version)
		if err != nil {
			t.Fatal(err)
		}
		before := decodePayload(t, sch, got.Payload.Before)
		if i == 1 && before["v"] != int64(5) {
			t.Fatalf("nil/nil and 5/nil shared a schema: before.v = %#v, want 5", before["v"])
		}
		if i == 3 && before["old"] != "x" {
			t.Fatal("second record reused the first record's schema: field old lost")
		}
	}
}

type auditSeqSource struct {
	UnimplementedSource
	recs []opencdc.Record
}

func (s *auditSeqSource) Read(context.Context) (opencdc.Record, error) {
	r := s.recs[0]
	s.recs = s.recs[1:]
	r.Metadata = maps.Clone(r.Metadata)
	return r, nil
}

// Images that cannot share one schema stop the source with a coded error.
func TestSourceSchemaChain_UnmergeableIsCoded(t *testing.T) {
	now := time.Now().UTC().Truncate(time.Microsecond)
	rec := opencdc.Record{
		Metadata: opencdc.Metadata{opencdc.MetadataCollection: "unmergeable"},
		Payload: opencdc.Change{
			Before: opencdc.StructuredData{"id": int64(1), "t": int64(5)},
			After:  opencdc.StructuredData{"id": int64(1), "t": now},
		},
	}
	_, _, err := readThroughSchemaChain(t, rec)
	if err == nil {
		t.Fatal("want an error")
	}
	if code, ok := CodeFromError(err); !ok || code != CodeSchemaBeforeAfterUnmergeable {
		t.Fatalf("want code %s from the error chain of %q", CodeSchemaBeforeAfterUnmergeable, err)
	}
}

// Field names come from the record and end up in error messages. A field
// named like an SDK code must not supply a code, whichever way the error is
// read.
func TestSourceSchemaChain_FieldNameCannotSpoofCode(t *testing.T) {
	now := time.Now().UTC().Truncate(time.Microsecond)
	for _, name := range []string{
		CodeSchemaBeforeAfterUnmergeable,
		CodeBatchUnboundedWait,
		"x " + CodeBatchSizeDefaulted + " y",
	} {
		t.Run(name, func(t *testing.T) {
			for label, change := range map[string]opencdc.Change{
				"names the field in the inference error": {
					After: opencdc.StructuredData{name: int64(5)},
				},
				"names the field in the merge error": {
					Before: opencdc.StructuredData{name: int64(5)},
					After:  opencdc.StructuredData{name: now},
				},
			} {
				rec := opencdc.Record{Metadata: opencdc.Metadata{opencdc.MetadataCollection: "spoof"}, Payload: change}
				_, _, err := readThroughSchemaChain(t, rec)
				if err == nil {
					t.Fatalf("%s: want an error", label)
				}
				if code, ok := CodeFromMessage(err.Error()); ok && code != CodeSchemaBeforeAfterUnmergeable {
					t.Fatalf("%s: a field name supplied code %q: %v", label, code, err)
				}
				if code, ok := CodeFromError(err); ok && code != CodeSchemaBeforeAfterUnmergeable {
					t.Fatalf("%s: chain gave code %q: %v", label, code, err)
				}
				if got := strings.Count(err.Error(), "sdk."); got > 1 {
					t.Fatalf("%s: message has %d code-like tokens: %v", label, got, err)
				}
				if strings.Contains(err.Error(), name) {
					t.Fatalf("%s: the field name reaches the message as a code token: %v", label, err)
				}
			}
		})
	}
}

func TestCodeFromError_IgnoresMessage(t *testing.T) {
	if _, ok := CodeFromError(errors.New(CodeBatchUnboundedWait + ": a message that only says so")); ok {
		t.Fatal("a plain error must carry no code")
	}
	wrapped := fmt.Errorf("outer: %w", &schemaMergeError{detail: "x"})
	if code, ok := CodeFromError(wrapped); !ok || code != CodeSchemaBeforeAfterUnmergeable {
		t.Fatalf("got %q %v", code, ok)
	}
}

// Pairs that involve a list, a map or a nested record. The encoder resolves
// those only inside ["null", X], so a nil next to one merges to that and is
// delivered, and every other pair is refused with the code. None may fail
// without it.
func TestSourceSchemaChain_CompositePairs(t *testing.T) {
	list := []any{"a", "b"}
	mp := map[string]any{"k": "v"}
	nested := opencdc.StructuredData{"x": int64(1)}
	listOfMaps := []any{map[string]any{"k": "v"}}
	for _, tc := range []struct {
		name          string
		before, after any
		refused       bool
	}{
		{"nil to list", nil, list, false},
		{"list to nil", list, nil, false},
		{"nil to map", nil, mp, false},
		{"map to nil", mp, nil, false},
		{"nil to nested list of maps", nil, listOfMaps, false},
		{"nil to nested record", nil, nested, false},
		{"empty list to list of maps", []any{}, listOfMaps, false},
		{"list of maps to empty list", listOfMaps, []any{}, false},
		{"list of nil to list of maps", []any{nil}, listOfMaps, false},
		{"list of maps to list of nil", listOfMaps, []any{nil}, false},
		{"empty map to map of maps", map[string]any{}, map[string]any{"k": map[string]any{"a": "b"}}, false},
		{"map of maps to empty map", map[string]any{"k": map[string]any{"a": "b"}}, map[string]any{}, false},
		{"list of strings to list of maps", list, listOfMaps, true},
		{"list of maps to list of strings", listOfMaps, list, true},
		{"int64 to list", int64(1), list, true},
		{"list to int64", list, int64(1), true},
		{"list to map", list, mp, true},
		{"map to list", mp, list, true},
		{"map to int64", mp, int64(1), true},
		{"string to map", "s", mp, true},
		{"string to list", "s", list, true},
		{"nested record to map", nested, mp, true},
		{"nested record to int64", nested, int64(1), true},
		{"bytes to list", []byte{1}, list, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rec := opencdc.Record{
				Metadata: opencdc.Metadata{opencdc.MetadataCollection: "composite"},
				Payload: opencdc.Change{
					Before: opencdc.StructuredData{"id": int64(1), "f": tc.before},
					After:  opencdc.StructuredData{"id": int64(1), "f": tc.after},
				},
			}
			got, sch, err := readThroughSchemaChain(t, rec)
			if tc.refused {
				if err == nil {
					t.Fatal("want a refusal")
				}
				if code, ok := CodeFromError(err); !ok || code != CodeSchemaBeforeAfterUnmergeable {
					t.Fatalf("uncoded failure: %v", err)
				}
				return
			}
			if err != nil {
				t.Fatalf("want delivery, got %v", err)
			}
			for label, want := range map[string]any{"before": tc.before, "after": tc.after} {
				d := got.Payload.Before
				if label == "after" {
					d = got.Payload.After
				}
				if v := decodePayload(t, sch, d)["f"]; !reflect.DeepEqual(normalize(v), normalize(want)) {
					t.Errorf("%s.f: want %#v, got %#v", label, want, v)
				}
			}
		})
	}
}
