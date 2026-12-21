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
	"errors"
	"regexp"
	"strings"
)

// Stable codes for conditions the SDK reports about a connector's
// configuration. They are part of the SDK's public contract: a code is never
// renamed or reused, and a retired code stays documented.
//
// The SDK has no error-code mechanism of its own, and a Configure error
// reaches Conduit as a plain string that other layers have wrapped. The codes
// therefore travel in two forms:
//
//   - warnings are logged with the code in a structured "code" field, next to
//     "config_path" and "fix";
//   - when a rule becomes a rejection, the code appears in the error message as
//     a delimited token. Consumers must find it with [CodeFromMessage] (or
//     equivalent token matching), not by checking the message prefix.
const (
	// CodeBatchUnboundedWait reports a source batching configuration that
	// waits for a full batch with no deadline, so a sparse source can hold
	// records unsent indefinitely. Fix: set sdk.batch.delay above 0, or set
	// sdk.batch.size to 0 to turn batching off.
	CodeBatchUnboundedWait = "sdk.batch.unbounded_wait"

	// CodeBatchSizeDefaulted reports that sdk.batch.delay was set while
	// sdk.batch.size is 0, and the SDK substituted a bounded batch size.
	// Fix: set sdk.batch.size explicitly.
	CodeBatchSizeDefaulted = "sdk.batch.size_defaulted"

	// CodeBatchDrainSemanticsPending reports an explicit sdk.batch.size above
	// 0 with sdk.batch.delay 0, which today waits until the batch is full and
	// will mean "return what is already queued" in a later SDK release. Fix:
	// set sdk.batch.delay above 0 to keep full batches.
	CodeBatchDrainSemanticsPending = "sdk.batch.drain_semantics_pending"

	// CodeSourceReaderNotStopped reports that Teardown could not stop the
	// source's in-flight Open or read-ahead goroutine: the connector's Open, Read or ReadN did not
	// return after its context was cancelled, within the bounded wait. The SDK
	// then does not call the connector's Teardown, which would run beside the
	// live Read. Fix: make Open, Read and ReadN return when their context is done.
	CodeSourceReaderNotStopped = "sdk.source.reader_not_stopped"

	// CodeSchemaBeforeAfterUnmergeable reports a record whose Before and After
	// payloads have shapes the SDK cannot describe with one payload schema (for
	// example a field that is a fixed of one size in Before and another in
	// After). The SDK stops the source instead of writing one image with the
	// other's schema and losing fields. Fix: make both images use the same
	// type for the field, or set sdk.schema.extract.payload.enabled to false.
	CodeSchemaBeforeAfterUnmergeable = "sdk.schema.before_after_unmergeable"
)

var sdkCodes = []string{
	CodeSourceReaderNotStopped,
	CodeSchemaBeforeAfterUnmergeable,
	CodeBatchUnboundedWait,
	CodeBatchSizeDefaulted,
	CodeBatchDrainSemanticsPending,
}

// codeRegexps matches each known code as a delimited token: not preceded by an
// identifier character and not followed by one, so "x"+code and code+".y" do
// not match, while "...: code: message" and "code." at the end of a sentence do.
var codeRegexps = func() map[string]*regexp.Regexp {
	m := make(map[string]*regexp.Regexp, len(sdkCodes))
	for _, c := range sdkCodes {
		m[c] = regexp.MustCompile(`(?:^|[^A-Za-z0-9_.-])` + regexp.QuoteMeta(c) + `(?:$|[^A-Za-z0-9_.-]|\.(?:$|[^A-Za-z0-9_]))`)
	}
	return m
}()

// CodeFromMessage returns the first known SDK code that appears in msg as a
// delimited token, wherever it sits in the message. Errors returned from
// Configure are wrapped by several layers, so the code is not at the start.
func CodeFromMessage(msg string) (string, bool) {
	if !strings.Contains(msg, "sdk.") {
		return "", false
	}
	best, bestIdx := "", -1
	for _, c := range sdkCodes {
		loc := codeRegexps[c].FindStringIndex(msg)
		if loc != nil && (bestIdx < 0 || loc[0] < bestIdx) {
			best, bestIdx = c, loc[0]
		}
	}
	return best, bestIdx >= 0
}

// codeNeutralizer breaks the "sdk." prefix every SDK code starts with, so text
// that came from a record or a schema (a collection name, a field named like a
// code) can never form a code token in an error message.
var codeNeutralizer = strings.NewReplacer("sdk.", "sdk_", "SDK.", "SDK_", "Sdk.", "Sdk_")

// neutralizeCodes returns s with anything that could read as an SDK code
// defused. Use it on every value from outside the SDK that goes into an error
// message next to a code.
func neutralizeCodes(s string) string { return codeNeutralizer.Replace(s) }

// CodeFromError returns the SDK code carried by err, looking through the error
// chain with [errors.As]. Unlike [CodeFromMessage] it does not read the message
// text, so a value that is part of the message (a field name, a collection)
// cannot supply, hide or replace a code. Prefer it wherever the error value is
// still available.
func CodeFromError(err error) (string, bool) {
	var coded interface{ Code() string }
	if !errors.As(err, &coded) {
		return "", false
	}
	code := coded.Code()
	for _, c := range sdkCodes {
		if c == code {
			return code, true
		}
	}
	return "", false
}

// neutralizedError is err with its message passed through [neutralizeCodes].
// The chain is kept, so errors.Is and errors.As still see err.
type neutralizedError struct{ err error }

func (e neutralizedError) Error() string { return neutralizeCodes(e.err.Error()) }
func (e neutralizedError) Unwrap() error { return e.err }

// neutralized wraps err so its message cannot carry a code token. Use it on an
// error from code that quotes the record (an encoder naming a field, a schema
// library naming an invalid name) before it goes into an SDK error.
func neutralized(err error) error {
	if err == nil {
		return nil
	}
	return neutralizedError{err}
}
