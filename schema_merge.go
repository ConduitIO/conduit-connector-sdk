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
	"encoding/json"
	"fmt"
	"sort"

	"github.com/iskorotkov/avro/v2"
)

// schemaMergeError is the error of every merge failure. Its code is read from
// the error chain with [CodeFromError]; the message starts with the code for
// people, and everything after it (field paths, schema text) comes from the
// record and is stripped of anything that could read as an SDK code.
type schemaMergeError struct {
	detail string
}

// Code returns [CodeSchemaBeforeAfterUnmergeable].
func (e *schemaMergeError) Code() string { return CodeSchemaBeforeAfterUnmergeable }

func (e *schemaMergeError) Error() string {
	return CodeSchemaBeforeAfterUnmergeable + ": payload schemas of before and after cannot be merged: " + neutralizeCodes(e.detail) +
		"; attach a payload schema or set sdk.schema.extract.payload.enabled: false"
}

func newMergeError(path string, cause any) error {
	return &schemaMergeError{detail: fmt.Sprintf("%s: %v", path, cause)}
}

// mergeAvroSchemas returns one schema that both a and b are valid instances of
// (the schemas of a record's Before and After). It never narrows: a field
// present in one image only becomes optional (a union with null, default
// null), a field whose type differs becomes a union of both types, and nested
// records, arrays and maps are merged the same way. When the schemas agree it
// returns a unchanged, so records whose images have the same shape keep the
// schema they always had.
//
// Invariant 6: the merge exists so that encoding Before with the payload
// schema can never drop a field or fail; when no merge is possible it returns
// an error carrying [CodeSchemaBeforeAfterUnmergeable] instead of choosing one
// image's schema.
func mergeAvroSchemas(path string, a, b avro.Schema) (avro.Schema, error) {
	if a.Fingerprint() == b.Fingerprint() {
		return a, nil
	}
	ma, mb := unionMembers(a), unionMembers(b)
	out := make([]avro.Schema, 0, len(ma)+len(mb))
	out = append(out, ma...)
	for _, t := range mb {
		merged := false
		for i, o := range out {
			if o.Fingerprint() == t.Fingerprint() {
				merged = true
				break
			}
			if o.Type() != t.Type() {
				continue
			}
			m, err := mergeSameKind(path, o, t)
			if err != nil {
				return nil, err
			}
			out[i], merged = m, true
			break
		}
		if !merged {
			out = append(out, t)
		}
	}
	if len(out) == 1 {
		return out[0], nil
	}
	return newMergedUnion(path, out)
}

// mergeSameKind merges two non-union schemas of the same avro type that are not
// identical.
func mergeSameKind(path string, a, b avro.Schema) (avro.Schema, error) {
	switch x := a.(type) {
	case *avro.RecordSchema:
		y, ok := b.(*avro.RecordSchema)
		if !ok || x.FullName() != y.FullName() {
			return nil, unmergeable(path, a, b)
		}
		return mergeRecords(path, x, y)
	case *avro.ArraySchema:
		y, ok := b.(*avro.ArraySchema)
		if !ok {
			return nil, unmergeable(path, a, b)
		}
		items, err := mergeAvroSchemas(path+".item", dropNilPlaceholder(x.Items(), y.Items()), dropNilPlaceholder(y.Items(), x.Items()))
		if err != nil {
			return nil, err
		}
		return avro.NewArraySchema(items), nil
	case *avro.MapSchema:
		y, ok := b.(*avro.MapSchema)
		if !ok {
			return nil, unmergeable(path, a, b)
		}
		vals, err := mergeAvroSchemas(path+".value", dropNilPlaceholder(x.Values(), y.Values()), dropNilPlaceholder(y.Values(), x.Values()))
		if err != nil {
			return nil, err
		}
		return avro.NewMapSchema(vals), nil
	default:
		// Same primitive type with a different logical type, or fixed types
		// that differ: an avro union cannot hold both, and neither is wider.
		return nil, unmergeable(path, a, b)
	}
}

func mergeRecords(path string, x, y *avro.RecordSchema) (avro.Schema, error) {
	fx, fy := fieldsByName(x), fieldsByName(y)
	names := make([]string, 0, len(fx)+len(fy))
	for n := range fx {
		names = append(names, n)
	}
	for n := range fy {
		if _, ok := fx[n]; !ok {
			names = append(names, n)
		}
	}
	sort.Strings(names)

	fields := make([]*avro.Field, 0, len(names))
	for _, n := range names {
		fa, inA := fx[n]
		fb, inB := fy[n]
		var (
			typ avro.Schema
			opt []avro.SchemaOption
			err error
		)
		switch {
		case inA && inB:
			ta, tb := dropNilPlaceholder(fa.Type(), fb.Type()), dropNilPlaceholder(fb.Type(), fa.Type())
			typ, err = mergeAvroSchemas(path+"."+n, ta, tb)
			if err != nil {
				return nil, err
			}
			if fa.HasDefault() {
				opt = append(opt, avro.WithDefault(fa.Default()))
			} else if fb.HasDefault() {
				opt = append(opt, avro.WithDefault(fb.Default()))
			}
		default:
			// Only in one image: optional, so the other image can leave it out.
			one := fa
			if !inA {
				one = fb
			}
			typ, err = newMergedUnion(path+"."+n, append(unionMembers(one.Type()), &avro.NullSchema{}))
			if err != nil {
				return nil, err
			}
			opt = append(opt, avro.WithDefault(nil))
		}
		f, err := avro.NewField(n, typ, opt...)
		if err != nil {
			return nil, newMergeError(path+"."+n, err)
		}
		fields = append(fields, f)
	}
	rs, err := avro.NewRecordSchema(x.Name(), x.Namespace(), fields)
	if err != nil {
		return nil, newMergeError(path, err)
	}
	return rs, nil
}

// newMergedUnion builds a union of members with null first (a field default of
// null must match the first branch) and the others in a fixed order, so the
// same two inputs always give the same schema bytes.
func newMergedUnion(path string, members []avro.Schema) (avro.Schema, error) {
	seen := make(map[[32]byte]bool, len(members))
	flat := make([]avro.Schema, 0, len(members))
	for _, m := range members {
		for _, t := range unionMembers(m) {
			if fp := t.Fingerprint(); !seen[fp] {
				seen[fp] = true
				flat = append(flat, t)
			}
		}
	}
	if len(flat) == 1 {
		return flat[0], nil
	}
	// The encoder resolves a list, map or record only inside ["null", X]. A
	// union of one of them with another non-null type fails at encode time on
	// every record, uncoded, so it is refused here with the code.
	nonNull, complexMember := 0, false
	for _, t := range flat {
		switch t.Type() { //nolint:exhaustive // only these matter
		case avro.Null:
		case avro.Array, avro.Map, avro.Record:
			nonNull++
			complexMember = true
		default:
			nonNull++
		}
	}
	if complexMember && nonNull > 1 {
		return nil, newMergeError(path, "a union of an array, map or record with another non-null type cannot be encoded")
	}
	sort.SliceStable(flat, func(i, j int) bool {
		ni, nj := flat[i].Type() == avro.Null, flat[j].Type() == avro.Null
		if ni != nj {
			return ni
		}
		return flat[i].String() < flat[j].String()
	})
	u, err := avro.NewUnionSchema(flat)
	if err != nil {
		return nil, newMergeError(path, err)
	}
	return u, nil
}

func unionMembers(s avro.Schema) []avro.Schema {
	if u, ok := s.(*avro.UnionSchema); ok {
		return append([]avro.Schema(nil), u.Types()...)
	}
	return []avro.Schema{s}
}

func fieldsByName(r *avro.RecordSchema) map[string]*avro.Field {
	m := make(map[string]*avro.Field, len(r.Fields()))
	for _, f := range r.Fields() {
		m[f.Name()] = f
	}
	return m
}

func unmergeable(path string, a, b avro.Schema) error {
	return newMergeError(path, a.String()+" and "+b.String()+" have no common schema")
}

// mergeSchemaTexts merges the Avro schemas in a and b (JSON text) and returns
// the text of the merged schema. Equal texts are returned as they are.
func mergeSchemaTexts(a, b string) (string, error) {
	if a == b {
		return a, nil
	}
	// Each schema gets its own cache: the package-level Parse registers named
	// types process-wide, and two pipelines with the same record name would see
	// each other's definitions (conduit-commons#308).
	sa, err := avro.ParseWithCache(a, "", &avro.SchemaCache{}) //nolint:forbidigo // a fresh cache owned by this one schema, so no named type is shared (conduit-commons#308)
	if err != nil {
		return "", newMergeError("payload", "parse the after schema: "+err.Error())
	}
	sb, err := avro.ParseWithCache(b, "", &avro.SchemaCache{}) //nolint:forbidigo // a fresh cache owned by this one schema, so no named type is shared (conduit-commons#308)
	if err != nil {
		return "", newMergeError("payload", "parse the before schema: "+err.Error())
	}
	m, err := mergeAvroSchemas("payload", sa, sb)
	if err != nil {
		return "", err
	}
	// String() is the canonical form and leaves out field defaults, which the
	// optional fields need; MarshalJSON keeps them.
	text, err := json.Marshal(m)
	if err != nil {
		return "", newMergeError("payload", err)
	}
	return string(text), nil
}

// dropNilPlaceholder returns t, except that when t is the schema a nil value
// gets (a nil carries no type, so inference calls it ["null","string"]; the
// same is the item type of an empty list or the value type of an empty map)
// and other holds an array, map or record, it returns plain null: the nil says the
// field is optional, the other image says what it holds. Without this a nil
// next to a list would merge to ["null","string",array], which cannot be
// encoded.
func dropNilPlaceholder(t, other avro.Schema) avro.Schema {
	u, ok := t.(*avro.UnionSchema)
	if !ok || len(u.Types()) != 2 || !u.Nullable() {
		return t
	}
	isString := false
	for _, m := range u.Types() {
		if m.Type() == avro.String {
			isString = true
		}
	}
	if !isString {
		return t
	}
	for _, m := range unionMembers(other) {
		switch m.Type() { //nolint:exhaustive // only these matter
		case avro.Array, avro.Map, avro.Record:
			return &avro.NullSchema{}
		}
	}
	return t
}
