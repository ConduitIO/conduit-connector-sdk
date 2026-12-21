// Copyright © 2022 Meroxa, Inc.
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
	"bytes"
	"context"
	"errors"
	"fmt"
	"reflect"
	"sync"
	"time"

	"github.com/conduitio/conduit-commons/config"
	"github.com/conduitio/conduit-commons/lang"
	"github.com/conduitio/conduit-commons/opencdc"
	cschema "github.com/conduitio/conduit-commons/schema"
	"github.com/conduitio/conduit-connector-sdk/internal"
	"github.com/conduitio/conduit-connector-sdk/schema"
)

// SourceMiddleware wraps a Source and adds functionality to it.
type SourceMiddleware interface {
	Wrap(Source) Source
}

var (
	_ SourceMiddleware = (*SourceWithBatch)(nil)
	_ SourceMiddleware = (*SourceWithEncoding)(nil)
	_ SourceMiddleware = (*SourceWithSchemaContext)(nil)
	_ SourceMiddleware = (*SourceWithSchemaExtraction)(nil)
)

// DefaultSourceMiddleware should be embedded in the SourceConfig struct to
// provide the SDK's default source middleware as configuration fields. Its
// fields are picked up by [SourceWithMiddleware], which wraps the source in the
// corresponding middleware. Note that if the embedding struct overwrites
// Validate manually, it should call Validate on this struct as well.
type DefaultSourceMiddleware struct {
	UnimplementedSourceConfig

	SourceWithBatch
	SourceWithEncoding
	SourceWithSchemaContext
	SourceWithSchemaExtraction
}

// Validate validates all the [Validatable] structs in the middleware.
func (c *DefaultSourceMiddleware) Validate(ctx context.Context) error {
	// c is a pointer, we need the value to which the pointer points to
	// (so we can enumerate the fields below)
	val := reflect.ValueOf(c).Elem()
	valType := val.Type()
	validatableInterface := reflect.TypeOf((*Validatable)(nil)).Elem()

	var errs []error
	for i := range valType.NumField() {
		f := valType.Field(i)
		if f.Type.Implements(validatableInterface) {
			// This is a DestinationConfig struct, validate it.
			//nolint:forcetypeassert // type checked above with f.Type.Implements()
			errs = append(errs, val.Field(i).Interface().(Validatable).Validate(ctx))
		}
	}

	return errors.Join(errs...)
}

// SourceWithMiddleware wraps the source into the middleware defined in the
// config.
func SourceWithMiddleware(s Source) Source {
	cfg := s.Config()

	cfgVal := reflect.ValueOf(cfg)
	if cfgVal.Kind() != reflect.Pointer {
		panic("The struct returned in Config() must be a pointer")
	}

	// Collect all middlewares from the config and wrap the source with them
	mw := sourceMiddlewareFromConfigRecursive(cfgVal.Elem())

	// Wrap the middleware in reverse order to preserve the order as specified.
	for i := len(mw) - 1; i >= 0; i-- {
		s = mw[i].Wrap(s)
	}

	return s
}

func sourceMiddlewareFromConfigRecursive(cfgVal reflect.Value) []SourceMiddleware {
	sourceMiddlewareType := reflect.TypeFor[SourceMiddleware]()
	cfgType := cfgVal.Type()

	// Collect all middlewares from the config and wrap the source with them
	var mw []SourceMiddleware
	for i := range cfgVal.NumField() {
		field := cfgVal.Field(i)

		// If the field is not a pointer, we need to get the address of it so
		// that the values parsed in Configure are reflected in the config.
		if field.Kind() != reflect.Pointer {
			field = field.Addr()
		}

		switch {
		case field.Type().Implements(sourceMiddlewareType):
			// This is a middleware config, store it.
			//nolint:forcetypeassert // type checked above with field.Type().Implements()
			mw = append(mw, field.Interface().(SourceMiddleware))

		case cfgType.Field(i).Anonymous &&
			cfgType.Field(i).Type.Kind() == reflect.Struct:
			// This is an embedded struct, dive deeper.
			mw = append(mw, sourceMiddlewareFromConfigRecursive(field.Elem())...)
		}
	}

	return mw
}

// -- SourceWithSchemaExtraction -----------------------------------------------

// SourceWithSchemaExtraction is a middleware that extracts a record's
// payload and key schemas. The schema is extracted from the record data
// for each record produced by the source. The schema is registered with the
// schema service and the schema subject is attached to the record metadata.
//
// Records with the same shape (same field names and value types) are given the
// schema registered for the first of them, the schema is not inferred and
// registered again for every record. The remembered registrations expire after
// 15 minutes, on top of the schema service client's own cache of the same age.
type SourceWithSchemaExtraction struct {
	// The type of the payload schema.
	SchemaTypeStr string `json:"sdk.schema.extract.type" validate:"inclusion=avro" default:"avro"`
	// Whether to extract and encode the record payload with a schema.
	PayloadEnabled *bool `json:"sdk.schema.extract.payload.enabled" default:"true"`
	// The subject of the payload schema. If the record metadata contains the
	// field "opencdc.collection" it is prepended to the subject name and
	// separated with a dot.
	PayloadSubject *string `json:"sdk.schema.extract.payload.subject" default:"payload"`
	// Whether to extract and encode the record key with a schema.
	KeyEnabled *bool `json:"sdk.schema.extract.key.enabled" default:"true"`
	// The subject of the key schema. If the record metadata contains the field
	// "opencdc.collection" it is prepended to the subject name and separated
	// with a dot.
	KeySubject *string `json:"sdk.schema.extract.key.subject" default:"key"`
}

// SchemaType returns the typed schema type (and not the string value as it's
// in the configuration itself).
// todo: use https://github.com/ConduitIO/conduit-commons/issues/142 to parse
// the string value into schema.Type directly.
func (c *SourceWithSchemaExtraction) SchemaType() schema.Type {
	if c.SchemaTypeStr == "" {
		return schema.TypeAvro
	}

	t := lang.Ptr(schema.Type(0))
	err := t.UnmarshalText([]byte(c.SchemaTypeStr))
	if err != nil {
		// shouldn't happen, because we have validations on SchemaTypeStr
		panic(err)
	}
	return *t
}

// Wrap a Source into the middleware.
func (c *SourceWithSchemaExtraction) Wrap(impl Source) Source {
	return &sourceWithSchemaExtraction{
		Source: impl,
		config: c,
	}
}

// sourceWithSchemaExtraction is the actual middleware implementation.
type sourceWithSchemaExtraction struct {
	Source
	config *SourceWithSchemaExtraction

	payloadWarnOnce sync.Once
	keyWarnOnce     sync.Once

	// shapes caches the schema registered for a given record shape, so that the
	// schema is not inferred and registered again for every record. See
	// schema_shape_cache.go for the correctness argument.
	shapes schemaShapeCache
}

func (s *sourceWithSchemaExtraction) Read(ctx context.Context) (opencdc.Record, error) {
	rec, err := s.Source.Read(ctx)
	if err != nil || (!*s.config.KeyEnabled && !*s.config.PayloadEnabled) {
		return rec, err
	}

	if err := s.extractAttachKeySchema(ctx, &rec); err != nil {
		return rec, err
	}
	if err := s.extractAttachPayloadSchema(ctx, &rec); err != nil {
		return rec, err
	}

	return rec, nil
}

func (s *sourceWithSchemaExtraction) ReadN(ctx context.Context, n int) ([]opencdc.Record, error) {
	recs, err := s.Source.ReadN(ctx, n)
	if err != nil || (!*s.config.KeyEnabled && !*s.config.PayloadEnabled) {
		return recs, err
	}

	for i, rec := range recs {
		if err := s.extractAttachKeySchema(ctx, &rec); err != nil {
			return nil, err
		}
		if err := s.extractAttachPayloadSchema(ctx, &rec); err != nil {
			return nil, err
		}
		recs[i] = rec
	}

	return recs, nil
}

func (s *sourceWithSchemaExtraction) extractAttachKeySchema(ctx context.Context, rec *opencdc.Record) error {
	if !*s.config.KeyEnabled {
		return nil // key schema encoding is disabled
	}
	if rec.Key == nil {
		return nil
	}

	if _, ok := rec.Key.(opencdc.StructuredData); !ok {
		// log warning once, to avoid spamming the logs
		s.keyWarnOnce.Do(func() {
			Logger(ctx).Warn().Msgf(`record key is not structured, consider disabling the source schema key encoding using "%s: false"`, "schema.extraction.key.enabled")
		})
		return nil
	}

	if rec.Metadata == nil {
		// ensure we have a metadata value, to make it safe for retrieving and setting values
		rec.Metadata = opencdc.Metadata{}
	}
	sch, err := s.extractKeySchema(ctx, *rec)
	if err != nil {
		return err // already wrapped
	}

	schema.AttachKeySchemaToRecord(*rec, sch)
	return nil
}

func (s *sourceWithSchemaExtraction) extractKeySchema(ctx context.Context, rec opencdc.Record) (schema.Schema, error) {
	// If the record has a key schema already,
	// then we return it (no need to extract a schema).
	subject, err := rec.Metadata.GetKeySchemaSubject()
	if err != nil && !errors.Is(err, opencdc.ErrMetadataFieldNotFound) {
		return schema.Schema{}, fmt.Errorf("failed to get key schema subject: %w", err)
	}

	version, err := rec.Metadata.GetKeySchemaVersion()
	if err != nil && !errors.Is(err, opencdc.ErrMetadataFieldNotFound) {
		return schema.Schema{}, fmt.Errorf("failed to get key schema version: %w", err)
	}

	switch {
	case subject != "" && version > 0:
		// The connector has attached the schema subject and version, we can use
		// it to retrieve the schema from the schema service.
		return schema.Get(ctx, subject, version)
	case subject != "" || version > 0:
		// The connector has attached either the schema subject or version, but
		// not both, this isn't valid.
		return schema.Schema{}, fmt.Errorf("found metadata fields %v=%v and %v=%v, expected key schema subject and version to be both set to valid values, this is a bug in the connector", opencdc.MetadataKeySchemaSubject, subject, opencdc.MetadataKeySchemaVersion, version)
	}

	// No schema subject or version is attached, we need to extract the schema.
	sch, err := s.extractSchema(ctx, schemaKindKey, rec.Key, nil, *s.config.KeySubject, rec.Metadata)
	if err != nil {
		return schema.Schema{}, fmt.Errorf("failed to extract schema for key: %w", err)
	}

	return sch, nil
}

func (s *sourceWithSchemaExtraction) extractAttachPayloadSchema(ctx context.Context, rec *opencdc.Record) error {
	if !*s.config.PayloadEnabled {
		return nil // payload schema encoding is disabled
	}
	if (rec.Payload == opencdc.Change{}) {
		return nil
	}
	_, beforeIsStructured := rec.Payload.Before.(opencdc.StructuredData)
	_, afterIsStructured := rec.Payload.After.(opencdc.StructuredData)
	if !beforeIsStructured && !afterIsStructured {
		// log warning once, to avoid spamming the logs
		s.payloadWarnOnce.Do(func() {
			Logger(ctx).Warn().Msgf(`record payload is not structured, consider disabling the source schema payload encoding using "%s: false"`, "schema.extraction.payload.enabled")
		})
		return nil
	}

	if rec.Metadata == nil {
		// ensure we have a metadata value, to make it safe for retrieving and setting values
		rec.Metadata = opencdc.Metadata{}
	}
	sch, err := s.extractPayloadSchema(ctx, *rec)
	if err != nil {
		return fmt.Errorf("failed to extract schema for payload: %w", err)
	}

	schema.AttachPayloadSchemaToRecord(*rec, sch)
	return nil
}

func (s *sourceWithSchemaExtraction) extractPayloadSchema(ctx context.Context, rec opencdc.Record) (schema.Schema, error) {
	// If the record has a payload schema already,
	// then we return it (no need to extract a schema).
	subject, err := rec.Metadata.GetPayloadSchemaSubject()
	if err != nil && !errors.Is(err, opencdc.ErrMetadataFieldNotFound) {
		return schema.Schema{}, fmt.Errorf("failed to get payload schema subject: %w", err)
	}

	version, err := rec.Metadata.GetPayloadSchemaVersion()
	if err != nil && !errors.Is(err, opencdc.ErrMetadataFieldNotFound) {
		return schema.Schema{}, fmt.Errorf("failed to get payload schema version: %w", err)
	}

	switch {
	case subject != "" && version > 0:
		// The connector has attached the schema subject and version, we can use
		// it to retrieve the schema from the schema service.
		return schema.Get(ctx, subject, version)
	case subject != "" || version > 0:
		// The connector has attached either the schema subject or version, but
		// not both, this isn't valid.
		return schema.Schema{}, fmt.Errorf("found metadata fields %v=%v and %v=%v, expected payload schema subject and version to be both set to valid values, this is a bug in the connector", opencdc.MetadataPayloadSchemaSubject, subject, opencdc.MetadataPayloadSchemaVersion, version)
	}

	// No schema subject or version is attached, we need to extract the schema.
	val := rec.Payload.After
	var other any
	if _, ok := val.(opencdc.StructuredData); !ok {
		// use before as a fallback
		val = rec.Payload.Before
	} else if _, ok := rec.Payload.Before.(opencdc.StructuredData); ok { // guard: payload-schema-covers-before tests=TestSourceSchemaChain_BeforeOnlyFieldIsKept
		// Invariant 6: Before is encoded with this schema too (see
		// sourceWithEncoding.encodePayload), so the schema must describe both
		// images. Inferring it from After alone dropped fields that only
		// Before has, and failed every record whose images differ in shape.
		other = rec.Payload.Before
	}

	sch, err := s.extractSchema(ctx, schemaKindPayload, val, other, *s.config.PayloadSubject, rec.Metadata)
	if err != nil {
		return schema.Schema{}, err // the caller adds the context
	}

	return sch, nil
}

// Kinds of data a schema is extracted for. They are part of the shape cache key
// (the key and the payload of a record are registered under different subjects).
const (
	schemaKindKey     byte = 'k'
	schemaKindPayload byte = 'p'
)

// extractSchema returns the schema for data, registered under the subject
// derived from baseSubject and the record's collection. Records with the same
// shape (same field names and value types, see shapeKeyBuilder) go to the same
// subject with the same schema bytes, so after the first one the result is
// served from the shape cache without inferring or registering anything.
func (s *sourceWithSchemaExtraction) extractSchema(ctx context.Context, kind byte, data, other any, baseSubject string, md opencdc.Metadata) (schema.Schema, error) {
	// Same as md.GetCollection() == nil, an empty collection counts as none,
	// without building an error for every record that has no collection.
	collection := md[opencdc.MetadataCollection]
	hasCollection := collection != ""

	subjectOf := func() string {
		if hasCollection {
			return collection + "." + baseSubject
		}
		return baseSubject
	}

	now := time.Now()
	if s.shapes.skip(now) {
		return s.schemaForType(ctx, data, other, subjectOf()) // shapes aren't repeating
	}

	// Everything that influences what ends up registered must be in the key:
	// the schema type, the schema context (qualifies the subject), the subject
	// parts, and the shape of the data itself.
	kb := getShapeKeyBuilder()
	defer putShapeKeyBuilder(kb)
	kb.buf = append(kb.buf, kind)
	ok := kb.appendString(s.config.SchemaType().String()) &&
		kb.appendString(schema.GetSchemaContextName(ctx))
	if hasCollection {
		kb.buf = append(kb.buf, 1)
		ok = ok && kb.appendString(collection)
	} else {
		kb.buf = append(kb.buf, 0)
	}
	ok = ok && kb.appendString(baseSubject)
	afterStart := len(kb.buf)
	ok = ok && kb.appendShape(data, 0)
	if ok {
		// The second image is an input of inference too: without it two
		// updates with the same After and different Before would share a
		// schema. When both images have the same shape, which is the common
		// case, the key says so with one byte instead of repeating the shape,
		// so a wide table's key stays under the key length limit.
		// guard: payload-shape-key-covers-before tests=TestSourceSchemaChain_ShapeCacheKeysBefore
		if !appendOtherImageShape(kb, data, other, afterStart) {
			ok = false
		}
	}
	if !ok {
		// Not a shape we can key exactly (or one too big to keep), take the
		// slow path.
		return s.schemaForType(ctx, data, other, subjectOf())
	}

	if sch, ok := s.shapes.get(kb.buf, now); ok {
		// Invariant 6: the key is an exact encoding of the inputs of schema
		// inference, so this is the schema inference would produce for data.
		return sch, nil
	}
	if s.shapes.consumeTrip() {
		Logger(ctx).Warn().Msgf("record shapes are not repeating (under 1%% of the last %d lookups hit the schema shape cache), "+
			"skipping it for %s; schema extraction is expensive for records whose field names or value types vary from record to record", schemaShapeChurnWindow, schemaShapeChurnCooldown)
	}

	sch, err := s.schemaForType(ctx, data, other, subjectOf())
	if err != nil {
		return schema.Schema{}, err // errors are not cached
	}
	s.shapes.put(kb.buf, sch, now)
	return sch, nil
}

// schemaForType registers the schema of data under subject. When other is not
// nil it is the record's other image, and the schema is the merge of both
// images' schemas (see mergeAvroSchemas).
func (s *sourceWithSchemaExtraction) schemaForType(ctx context.Context, data, other any, subject string) (schema.Schema, error) {
	srd, err := schema.KnownSerdeFactories[s.config.SchemaType()].SerdeForType(data)
	if err != nil {
		return schema.Schema{}, fmt.Errorf("failed to create schema for value: %w", neutralized(err))
	}
	schemaText := srd.String()

	if other != nil {
		osrd, err := schema.KnownSerdeFactories[s.config.SchemaType()].SerdeForType(other)
		if err != nil {
			return schema.Schema{}, fmt.Errorf("failed to create schema for value: %w", neutralized(err))
		}
		if schemaText, err = mergeSchemaTexts(schemaText, osrd.String()); err != nil {
			return schema.Schema{}, err
		}
		// Invariant 6: a merged schema that cannot encode one of the images
		// (a list of strings next to a list of maps, say) would fail every
		// record at encode time without a code. Encode both once, here, on
		// the cache miss, and refuse with the code instead.
		// guard: merged-schema-encodes-both tests=TestSourceSchemaChain_CompositePairs
		if err := s.trialEncode(ctx, schemaText, data, other); err != nil {
			return schema.Schema{}, err
		}
	}

	sch, err := schema.Create(ctx, s.config.SchemaType(), subject, []byte(schemaText))
	if err != nil {
		return schema.Schema{}, fmt.Errorf("failed to create schema: %w", err)
	}

	return sch, nil
}

// -- SourceWithSchemaContext --------------------------------------------------

// SourceWithSchemaContext is a middleware that makes it possible to configure
// the schema context for records read by a source.
type SourceWithSchemaContext struct {
	// Specifies whether to use a schema context name. If set to false, no schema context name will
	// be used, and schemas will be saved with the subject name specified in the connector
	// (not safe because of name conflicts).
	Enabled *bool `json:"sdk.schema.context.enabled" default:"true"`
	// Schema context name to be used. Used as a prefix for all schema subject names.
	// If empty, defaults to the connector ID.
	Name *string `json:"sdk.schema.context.name" default:""`
}

// Wrap a Source into the middleware.
func (c *SourceWithSchemaContext) Wrap(s Source) Source {
	return &sourceWithSchemaContext{
		Source: s,
		config: c,
	}
}

type sourceWithSchemaContext struct {
	Source
	config *SourceWithSchemaContext

	contextName string
}

func (s *sourceWithSchemaContext) Open(ctx context.Context, pos opencdc.Position) error {
	if *s.config.Enabled {
		// The connector ID will serve as the schema context
		// if no schema context was provided in the configuration.
		s.contextName = internal.ConnectorIDFromContext(ctx)
		if s.config.Name != nil {
			s.contextName = *s.config.Name
		}
	}
	return s.Source.Open(schema.WithSchemaContextName(ctx, s.contextName), pos)
}

func (s *sourceWithSchemaContext) Read(ctx context.Context) (opencdc.Record, error) {
	return s.Source.Read(schema.WithSchemaContextName(ctx, s.contextName))
}

func (s *sourceWithSchemaContext) ReadN(ctx context.Context, n int) ([]opencdc.Record, error) {
	return s.Source.ReadN(schema.WithSchemaContextName(ctx, s.contextName), n)
}

func (s *sourceWithSchemaContext) Teardown(ctx context.Context) error {
	return s.Source.Teardown(schema.WithSchemaContextName(ctx, s.contextName))
}

func (s *sourceWithSchemaContext) LifecycleOnCreated(ctx context.Context, config config.Config) error {
	return s.Source.LifecycleOnCreated(schema.WithSchemaContextName(ctx, s.contextName), config)
}

func (s *sourceWithSchemaContext) LifecycleOnUpdated(ctx context.Context, configBefore, configAfter config.Config) error {
	return s.Source.LifecycleOnUpdated(schema.WithSchemaContextName(ctx, s.contextName), configBefore, configAfter)
}

func (s *sourceWithSchemaContext) LifecycleOnDeleted(ctx context.Context, config config.Config) error {
	return s.Source.LifecycleOnDeleted(schema.WithSchemaContextName(ctx, s.contextName), config)
}

// -- SourceWithEncoding ------------------------------------------------------

// SourceWithEncoding is a middleware that encodes the record payload and key
// with the provided schema. The schema is registered with the schema service
// and the schema subject is attached to the record metadata.
type SourceWithEncoding struct{}

func (s SourceWithEncoding) Wrap(impl Source) Source {
	return &sourceWithEncoding{Source: impl}
}

// sourceWithEncoding is the actual middleware implementation.
type sourceWithEncoding struct {
	Source

	keyWarnOnce     sync.Once
	payloadWarnOnce sync.Once

	serdes schemaSerdeMemo
}

func (s *sourceWithEncoding) Read(ctx context.Context) (opencdc.Record, error) {
	rec, err := s.Source.Read(ctx)
	if err != nil {
		return rec, err
	}

	if err := s.encode(ctx, &rec); err != nil {
		return rec, err
	}

	return rec, nil
}

func (s *sourceWithEncoding) ReadN(ctx context.Context, n int) ([]opencdc.Record, error) {
	recs, err := s.Source.ReadN(ctx, n)
	if err != nil {
		return recs, err
	}

	for i := range recs {
		if err := s.encode(ctx, &recs[i]); err != nil {
			return recs, fmt.Errorf("unable to encode record %d: %w", i, err)
		}
	}

	return recs, nil
}

func (s *sourceWithEncoding) encode(ctx context.Context, rec *opencdc.Record) error {
	if err := s.encodeKey(ctx, rec); err != nil {
		return err
	}
	if err := s.encodePayload(ctx, rec); err != nil {
		return err
	}

	return nil
}

func (s *sourceWithEncoding) encodeKey(ctx context.Context, rec *opencdc.Record) error {
	if _, ok := rec.Key.(opencdc.StructuredData); !ok {
		// log warning once, to avoid spamming the logs
		s.keyWarnOnce.Do(func() {
			Logger(ctx).Warn().Msg(`record keys produced by this connector are not structured and won't be encoded"`)
		})
		return nil
	}

	if rec.Metadata == nil {
		// ensure we have a metadata value, to make it safe for retrieving and setting values
		rec.Metadata = opencdc.Metadata{}
	}

	sch, err := s.schemaForKey(ctx, *rec)
	if err != nil {
		return err // already wrapped
	}
	// if there's no schema, there's no encoding
	if sch == nil {
		return nil
	}

	encoded, err := s.encodeWithSchema(*sch, rec.Key)
	if err != nil {
		return fmt.Errorf("failed to encode key: %w", err)
	}

	rec.Key = opencdc.RawData(encoded)
	schema.AttachKeySchemaToRecord(*rec, *sch)
	return nil
}

func (s *sourceWithEncoding) schemaForKey(ctx context.Context, rec opencdc.Record) (*schema.Schema, error) {
	subject, err := rec.Metadata.GetKeySchemaSubject()
	if err != nil && !errors.Is(err, opencdc.ErrMetadataFieldNotFound) {
		return nil, fmt.Errorf("failed to get key schema subject: %w", err)
	}

	version, err := rec.Metadata.GetKeySchemaVersion()
	if err != nil && !errors.Is(err, opencdc.ErrMetadataFieldNotFound) {
		return nil, fmt.Errorf("failed to get key schema version: %w", err)
	}

	switch {
	case subject != "" && version > 0:
		// The connector has attached the schema subject and version, we can use
		// it to retrieve the schema from the schema service.
		sch, err := schema.Get(ctx, subject, version)
		return &sch, err
	case subject != "" || version > 0:
		// The connector has attached either the schema subject or version, but
		// not both, this isn't valid.
		return nil, fmt.Errorf("found metadata fields %v=%v and %v=%v, expected key schema subject and version to be both set to valid values, this is a bug in the connector", opencdc.MetadataKeySchemaSubject, subject, opencdc.MetadataKeySchemaVersion, version)
	default:
		//nolint:nilnil // we return nil to indicate that no schema is attached
		return nil, nil
	}
}

func (s *sourceWithEncoding) encodePayload(ctx context.Context, rec *opencdc.Record) error {
	_, beforeIsStructured := rec.Payload.Before.(opencdc.StructuredData)
	_, afterIsStructured := rec.Payload.After.(opencdc.StructuredData)
	if !beforeIsStructured && !afterIsStructured {
		// log warning once, to avoid spamming the logs
		s.payloadWarnOnce.Do(func() {
			Logger(ctx).Warn().Msg(`record payloads produced by this connector are not structured and won't be encoded"`)
		})
		return nil
	}

	if rec.Metadata == nil {
		// ensure we have a metadata value, to make it safe for retrieving and setting values
		rec.Metadata = opencdc.Metadata{}
	}

	sch, err := s.schemaForPayload(ctx, *rec)
	if err != nil {
		return fmt.Errorf("failed to extract schema for payload: %w", err)
	}
	// if there's no schema, there's no encoding
	if sch == nil {
		return nil
	}

	// encode both before and after with the extracted schema
	if beforeIsStructured {
		encoded, err := s.encodeWithSchema(*sch, rec.Payload.Before)
		if err != nil {
			return fmt.Errorf("failed to encode before payload: %w", err)
		}
		rec.Payload.Before = opencdc.RawData(encoded)
	}
	if afterIsStructured {
		encoded, err := s.encodeWithSchema(*sch, rec.Payload.After)
		if err != nil {
			return fmt.Errorf("failed to encode after payload: %w", err)
		}
		rec.Payload.After = opencdc.RawData(encoded)
	}
	schema.AttachPayloadSchemaToRecord(*rec, *sch)
	return nil
}

func (s *sourceWithEncoding) schemaForPayload(ctx context.Context, rec opencdc.Record) (*schema.Schema, error) {
	subject, err := rec.Metadata.GetPayloadSchemaSubject()
	if err != nil && !errors.Is(err, opencdc.ErrMetadataFieldNotFound) {
		return nil, fmt.Errorf("failed to get payload schema subject: %w", err)
	}

	version, err := rec.Metadata.GetPayloadSchemaVersion()
	if err != nil && !errors.Is(err, opencdc.ErrMetadataFieldNotFound) {
		return nil, fmt.Errorf("failed to get payload schema version: %w", err)
	}

	switch {
	case subject != "" && version > 0:
		// The connector has attached the schema subject and version, we can use
		// it to retrieve the schema from the schema service.
		sch, err := schema.Get(ctx, subject, version)
		return &sch, err
	case subject != "" || version > 0:
		// The connector has attached either the schema subject or version, but
		// not both, this isn't valid.
		return nil, fmt.Errorf("found metadata fields %v=%v and %v=%v, expected payload schema subject and version to be both set to valid values, this is a bug in the connector", opencdc.MetadataPayloadSchemaSubject, subject, opencdc.MetadataPayloadSchemaVersion, version)
	default:
		//nolint:nilnil // we return nil to indicate that no schema is attached
		return nil, nil
	}
}

func (s *sourceWithEncoding) encodeWithSchema(sch schema.Schema, data any) ([]byte, error) {
	srd, err := s.serdes.serde(sch)
	if err != nil {
		return nil, fmt.Errorf("failed to get serde for schema: %w", err)
	}

	encoded, err := srd.Marshal(data)
	if err != nil {
		return nil, fmt.Errorf("failed to marshal data with schema: %w", neutralized(err))
	}

	return encoded, nil
}

// appendOtherImageShape appends to kb the shape of a record's other image (see
// extractSchema). It writes 0 when there is none, 2 when the image has the
// same shape as the first one, and otherwise 1 followed by its shape. It
// returns false when the key would not fit, and the caller then takes the
// uncached path.
func appendOtherImageShape(kb *shapeKeyBuilder, data, other any, afterStart int) bool {
	switch {
	case other == nil:
		kb.buf = append(kb.buf, 0)
		return true
	case sameScalarShape(data, other):
		kb.buf = append(kb.buf, 2)
		return true
	}
	ob := getShapeKeyBuilder()
	defer putShapeKeyBuilder(ob)
	if !ob.appendShape(other, 0) {
		return false
	}
	switch {
	case bytes.Equal(ob.buf, kb.buf[afterStart:]):
		kb.buf = append(kb.buf, 2)
	case len(ob.buf) < kb.remaining():
		kb.buf = append(kb.buf, 1)
		kb.buf = append(kb.buf, ob.buf...)
	default:
		return false
	}
	return true
}

// trialEncode encodes both images with the schema in text. A failure is
// returned as the merge error, which carries the code.
func (s *sourceWithSchemaExtraction) trialEncode(ctx context.Context, text string, images ...any) error {
	srd, err := schema.KnownSerdeFactories[s.config.SchemaType()].Parse(ctx, cschema.ParseInput{Bytes: []byte(text)}, nil)
	if err != nil {
		return newMergeError("payload", "parse the merged schema: "+err.Error())
	}
	for _, img := range images {
		if _, err := srd.Marshal(img); err != nil {
			return newMergeError("payload", "the merged schema cannot encode an image: "+err.Error())
		}
	}
	return nil
}
