// SPDX-License-Identifier: MIT
// SPDX-FileCopyrightText: © 2015 LabStack LLC and Echo contributors

package echo

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
)

// Binding source names reported by BindFieldError.Source. Each matches the struct
// tag passed to bindData for the corresponding request source.
const (
	// BindSourceParam is the source tag for route/path parameters (the `param` tag).
	BindSourceParam = "param"
	// BindSourceQuery is the source tag for URL query parameters (the `query` tag).
	BindSourceQuery = "query"
	// BindSourceForm is the source tag for urlencoded and multipart form bodies (the `form` tag).
	BindSourceForm = "form"
	// BindSourceHeader is the source tag for HTTP headers (the `header` tag).
	BindSourceHeader = "header"
	// BindSourceJSON marks a JSON request-body decoder failure.
	BindSourceJSON = "json"
	// BindSourceXML marks an XML request-body decoder failure.
	BindSourceXML = "xml"
)

// BindFieldError describes a single field (or request stage) that failed while
// an atomic DefaultBinder.Bind was collecting binding errors.
//
// Field is the dotted field path as matched against the destination struct:
// the tag name for top-level fields and a "Parent.field" path for fields reached
// through untagged nested structs. Source is one of the BindSource* constants
// (or "json"/"xml" for body decoder failures). For stage-level failures such as
// an interrupted multipart read, Field is empty and Err carries the parser error.
type BindFieldError struct {
	// Source identifies the request source the value came from:
	// "param" (path), "query", "form", "header", "json" or "xml".
	Source string `json:"source"`
	// Field is the bound field path (tag name, or dotted nested path).
	Field string `json:"field"`
	// Values are the raw parameter values that failed to bind, when available.
	Values []string `json:"values,omitempty"`
	// Err is the underlying conversion, decoding or read error.
	Err error `json:"-"`
}

// Error renders the failure as "field: underlying error" (or just the underlying
// error for stage-level failures without a field path).
func (e *BindFieldError) Error() string {
	if e.Field == "" {
		return e.Err.Error()
	}
	return fmt.Sprintf("%s: %v", e.Field, e.Err)
}

// Unwrap returns the underlying error so errors.Is/errors.As keep working
// through a BindFieldError.
func (e *BindFieldError) Unwrap() error {
	return e.Err
}

// BindErrors aggregates every field and stage failure collected during one
// atomic DefaultBinder.Bind call. The failures are ordered by binding stage
// (path, query, body) and, within a stage, by struct field declaration order.
//
// A Bind that fails with exactly one failure returns the historical *HTTPError
// wrapping instead (so existing error strings and chains are unchanged); the
// structured BindErrors value is returned when two or more failures were
// collected. BindErrors implements HTTPStatusCoder (400 Bad Request) and
// json.Marshaler so the default HTTP error handler renders the full field
// list as structured JSON.
type BindErrors struct {
	// Fields is the ordered list of collected binding failures.
	Fields []*BindFieldError `json:"fields"`
}

// Error joins all field failures with "; ", prefixing each with its source when
// the source is known.
func (e *BindErrors) Error() string {
	parts := make([]string, 0, len(e.Fields))
	for _, f := range e.Fields {
		if f.Source != "" {
			parts = append(parts, fmt.Sprintf("[%s] %s", f.Source, f.Error()))
		} else {
			parts = append(parts, f.Error())
		}
	}
	return strings.Join(parts, "; ")
}

// Unwrap returns the individual field errors, enabling errors.Is and
// errors.As to traverse the whole aggregate (including finding a
// *BindFieldError inside it).
func (e *BindErrors) Unwrap() []error {
	errs := make([]error, len(e.Fields))
	for i, f := range e.Fields {
		errs[i] = f
	}
	return errs
}

// StatusCode always reports http.StatusBadRequest for aggregated binding errors.
func (e *BindErrors) StatusCode() int {
	return http.StatusBadRequest
}

// MarshalJSON emits a structured problem body:
//
//	{"code":400,"message":"Bad Request","fields":[{"source":"query","field":"age","message":"..."}]}
func (e *BindErrors) MarshalJSON() ([]byte, error) {
	type fieldJSON struct {
		Source  string   `json:"source,omitempty"`
		Field   string   `json:"field,omitempty"`
		Message string   `json:"message"`
		Values  []string `json:"values,omitempty"`
	}
	fields := make([]fieldJSON, 0, len(e.Fields))
	for _, f := range e.Fields {
		message := ""
		if f.Err != nil {
			message = f.Err.Error()
		}
		fields = append(fields, fieldJSON{
			Source:  f.Source,
			Field:   f.Field,
			Message: message,
			Values:  f.Values,
		})
	}
	return json.Marshal(struct {
		Code    int         `json:"code"`
		Message string      `json:"message"`
		Fields  []fieldJSON `json:"fields"`
	}{
		Code:    http.StatusBadRequest,
		Message: http.StatusText(http.StatusBadRequest),
		Fields:  fields,
	})
}

// BindingErrors is an alias for BindErrors, provided for callers that prefer
// the plural form matching the existing BindingError type.
type BindingErrors = BindErrors

// bindFailure is the internal collector entry. entry is the public structured
// failure; bindErr is the exact error the legacy stop-at-first bindData path
// would have returned at the same site (used to preserve the historical error
// string and chain when a Bind collects only one failure); topErr, when set,
// is the exact top-level error the legacy DefaultBinder.Bind returned for a
// stage-level failure (for example a status-coded body-limit or 415 error);
// fieldEntry marks per-field conversion failures whose structured entry has
// the same Error() text as the legacy field-prefixed error.
type bindFailure struct {
	entry      *BindFieldError
	bindErr    error
	topErr     error
	fieldEntry bool
}

// bindCollector accumulates failures across the stages of one atomic Bind.
// A nil collector means "legacy mode": bindData stops at the first error and
// returns it unchanged.
type bindCollector struct {
	failures []*bindFailure
}

func (c *bindCollector) add(entry *BindFieldError, bindErr, topErr error) {
	c.failures = append(c.failures, &bindFailure{entry: entry, bindErr: bindErr, topErr: topErr})
}

// addField records a per-struct-field conversion/unmarshalling failure.
// path is the dotted field path for the structured entry; cause is the root
// error; legacy is the exact field-prefixed error bindData would return in
// stop-at-first mode (its Error() text equals the structured entry's text for
// top-level fields).
func (c *bindCollector) addField(source, path string, values []string, cause, legacy error) {
	c.add(&BindFieldError{
		Source: source,
		Field:  path,
		Values: values,
		Err:    cause,
	}, legacy, nil)
	c.failures[len(c.failures)-1].fieldEntry = true
}

// addStage records a source/stage-level failure (decoder or form read error)
// that is not tied to a single struct field.
func (c *bindCollector) addStage(source, field string, values []string, bindErr, topErr error) {
	c.add(&BindFieldError{
		Source: source,
		Field:  field,
		Values: values,
		Err:    bindErr,
	}, bindErr, topErr)
}

func (c *bindCollector) reset() {
	c.failures = nil
}

func (c *bindCollector) hasFailures() bool {
	return len(c.failures) > 0
}

// isUnsupportedMap reports whether any collected failure is the
// errUnsupportedBindMapValue sentinel, which drives the legacy map-destination
// control flow in DefaultBinder.Bind.
func (c *bindCollector) isUnsupportedMap() bool {
	for _, f := range c.failures {
		if errors.Is(f.bindErr, errUnsupportedBindMapValue) {
			return true
		}
	}
	return false
}

// finish turns the collected failures into the error returned by Bind:
//   - no failures: nil;
//   - one failure: the exact legacy error (topErr override, or the standard
//     ErrBadRequest wrap around the bindData-level error). For a per-field
//     conversion failure the structured *BindFieldError itself is wrapped, so
//     errors.As can recover Source/Field while the Error() text and status
//     chain stay identical to the historical error;
//   - multiple failures: a *BindErrors aggregate.
func (c *bindCollector) finish() error {
	if len(c.failures) == 0 {
		return nil
	}
	if len(c.failures) == 1 {
		f := c.failures[0]
		if f.topErr != nil {
			return f.topErr
		}
		inner := f.bindErr
		if f.fieldEntry && f.entry != nil {
			// For top-level fields f.entry.Error() equals the legacy
			// "field: cause" text; it additionally carries Source/Field.
			inner = f.entry
		}
		return ErrBadRequest.Wrap(inner)
	}
	entries := make([]*BindFieldError, len(c.failures))
	for i, f := range c.failures {
		entries[i] = f.entry
	}
	return &BindErrors{Fields: entries}
}

// joinBindPath joins a parent field path and a child field name with a dot,
// returning the child name when the parent path is empty.
func joinBindPath(parent, name string) string {
	if parent == "" {
		return name
	}
	return parent + "." + name
}
