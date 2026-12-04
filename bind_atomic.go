// SPDX-License-Identifier: MIT
// SPDX-FileCopyrightText: © 2015 LabStack LLC and Echo contributors

package echo

import (
	"context"
	"encoding/json"
	"encoding/xml"
	"errors"
	"fmt"
	"mime/multipart"
	"net/http"
	"net/url"
	"reflect"
)

// Binding sources reported by BindErrorDetail.Source. They describe where in the
// request a failing value came from, in the order DefaultBinder applies them.
const (
	// BindSourcePath are route path parameters (the `param` struct tag).
	BindSourcePath = "path"
	// BindSourceQuery are URL query parameters (the `query` struct tag).
	BindSourceQuery = "query"
	// BindSourceForm are form fields and multipart values (the `form` struct tag).
	BindSourceForm = "form"
	// BindSourceHeader are request headers (the `header` struct tag).
	BindSourceHeader = "header"
	// BindSourceJSON is the JSON request body.
	BindSourceJSON = "json"
	// BindSourceXML is the XML request body.
	BindSourceXML = "xml"
)

// BindErrorDetail is a single field-level binding failure. It records the binding
// source, the field path within the target and the original cause, so callers can
// render useful messages without re-parsing error strings.
type BindErrorDetail struct {
	// Source is one of the BindSource* constants.
	Source string `json:"source"`
	// Field is the struct field or parameter name that failed. It may be empty
	// when the failure is not attributable to a single field (e.g. malformed JSON).
	Field string `json:"field,omitempty"`
	// Message is a human-readable description of the failure.
	Message string `json:"message"`
	// Cause is the underlying error. It is not serialized but stays available
	// through errors.As/errors.Is.
	Cause error `json:"-"`
}

func (d BindErrorDetail) Error() string {
	if d.Field == "" {
		return fmt.Sprintf("%s: %s", d.Source, d.Message)
	}
	return fmt.Sprintf("%s: %s: %s", d.Source, d.Field, d.Message)
}

func (d BindErrorDetail) Unwrap() error { return d.Cause }

// BindErrors aggregates every field error collected during one atomic bind. The
// target is only swapped in when no details are collected, so the presence of
// BindErrors guarantees the caller-visible target was never partially updated.
//
// BindErrors implements HTTPStatusCoder (400 by default; a single detail that
// carries its own status, such as an unsupported media type, keeps that status)
// and json.Marshaler, so the default HTTP error handler classifies and renders
// it without any special casing.
type BindErrors struct {
	*HTTPError
	Details []BindErrorDetail
}

// StatusCode implements HTTPStatusCoder. When exactly one detail carries an HTTP
// status (for example a 415 from an unsupported content type), that status is
// preserved; otherwise the failure is a 400 Bad Request.
func (e *BindErrors) StatusCode() int {
	if len(e.Details) == 1 {
		if code := StatusCode(e.Details[0].Cause); code != 0 {
			return code
		}
	}
	return http.StatusBadRequest
}

// Error joins every detail into one message.
func (e *BindErrors) Error() string {
	if len(e.Details) == 0 {
		return http.StatusText(http.StatusBadRequest)
	}
	msg := e.Details[0].Error()
	for _, d := range e.Details[1:] {
		msg += "; " + d.Error()
	}
	return msg
}

// Unwrap returns the embedded HTTPError so errors.Is/errors.As keep finding the
// standard 400 classification, and every detail remains reachable through
// errors.As on the returned error.
func (e *BindErrors) Unwrap() []error {
	errs := make([]error, 0, len(e.Details)+1)
	if e.HTTPError != nil {
		errs = append(errs, e.HTTPError)
	}
	for i := range e.Details {
		errs = append(errs, e.Details[i])
	}
	return errs
}

// MarshalJSON renders the aggregate as a JSON array of field details. The
// default HTTP error handler prefers json.Marshaler implementations, so the
// response stays machine-readable and existing handlers that switch on
// BindingError/HTTPError still find those types via errors.As.
func (e *BindErrors) MarshalJSON() ([]byte, error) {
	return json.Marshal(e.Details)
}

// bindFieldError is the structured error produced by the reflection-based
// binder for a single field. Keeping it internal lets bindData preserve its
// historic "<field>: <cause>" Error() string while giving the atomic binder a
// reliable, non-string-parsing way to recover the field name.
type bindFieldError struct {
	field string
	cause error
}

func (e *bindFieldError) Error() string { return fmt.Sprintf("%s: %v", e.field, e.cause) }
func (e *bindFieldError) Unwrap() error { return e.cause }

// bindDetailFromError turns an error returned by one of the source-level bind
// steps into a structured detail. Field names are recovered from typed errors
// rather than parsed out of strings; unknown errors simply carry no field.
func bindDetailFromError(source string, err error) BindErrorDetail {
	detail := BindErrorDetail{Source: source, Message: err.Error(), Cause: err}

	var fieldErr *bindFieldError
	if errors.As(err, &fieldErr) {
		detail.Field = fieldErr.field
	}

	var typeErr *json.UnmarshalTypeError
	if errors.As(err, &typeErr) {
		detail.Field = typeErr.Field
	}
	return detail
}

// collectBindData runs the reflection binder in collecting mode and wraps every
// gathered error the same way the top-level source helpers do, preserving the
// historic "code=400, ... err=<field>: <cause>" message shape. A structural
// failure (returned rather than collected) is reported as a single error.
func collectBindData(target any, data map[string][]string, tag string, files map[string][]*multipart.FileHeader) []error {
	var collected []error
	if err := bindDataCollecting(target, data, tag, files, &collected); err != nil {
		return []error{ErrBadRequest.Wrap(err)}
	}
	wrapped := make([]error, len(collected))
	for i, err := range collected {
		wrapped[i] = ErrBadRequest.Wrap(err)
	}
	return wrapped
}

// bindPathValuesAtomic is the collecting-mode twin of BindPathValues.
func bindPathValuesAtomic(c *Context, target any) []error {
	params := map[string][]string{}
	for _, param := range c.PathValues() {
		params[param.Name] = []string{param.Value}
	}
	return collectBindData(target, params, "param", nil)
}

// bindQueryParamsAtomic is the collecting-mode twin of BindQueryParams.
func bindQueryParamsAtomic(c *Context, target any) []error {
	return collectBindData(target, url.Values(c.QueryParams()), "query", nil)
}

// ErrBindCancelled wraps context.Canceled / context.DeadlineExceeded failures
// observed while reading or parsing the request. It lets handlers tell an
// abandoned request apart from a malformed one, and remains matched by
// errors.Is(err, context.Canceled) / errors.Is(err, context.DeadlineExceeded).
var ErrBindCancelled = errors.New("binding cancelled before completion")

// cancelledBindError is the concrete type returned when the request context is
// cancelled or times out. A cancelled bind never swaps the target, so already
// confirmed state is untouched.
type cancelledBindError struct {
	cause error
}

func (e *cancelledBindError) Error() string {
	return fmt.Sprintf("%v: %v", ErrBindCancelled, e.cause)
}
func (e *cancelledBindError) Unwrap() error { return e.cause }

// Is matches both the sentinel and the original context error.
func (e *cancelledBindError) Is(target error) bool {
	switch target {
	case ErrBindCancelled, context.Canceled, context.DeadlineExceeded:
		return true
	}
	return false
}

// StatusCode maps an active deadline to 408 Request Timeout and a client
// disconnect to 499 Client Closed Request. Both are non-2xx, so the standard
// error handler keeps treating the failure as an error.
func (e *cancelledBindError) StatusCode() int {
	if errors.Is(e.cause, context.DeadlineExceeded) {
		return http.StatusRequestTimeout
	}
	return 499 // non-standard "Client Closed Request", used by nginx and common gateways
}

// cancelled checks whether the request context has already been cancelled and
// returns the wrapping error if so.
func bindContextErr(c *Context) error {
	if c == nil || c.Request() == nil {
		return nil
	}
	if err := c.Request().Context().Err(); err != nil {
		return &cancelledBindError{cause: err}
	}
	return nil
}

// AtomicBinder binds path parameters, query parameters and the request body as
// a single atomic transaction. Unlike DefaultBinder, which writes each source
// straight into the caller's target, AtomicBinder:
//
//   - deep-copies the target into a shadow value and binds every source there;
//   - collects all field failures (with their source, field path and cause)
//     instead of stopping at or overwriting the first one;
//   - honors request cancellation and deadlines, stopping before the next
//     source is parsed and releasing pooled body buffers;
//   - swaps the completed shadow back into the target only when every source
//     succeeded, so a failed bind leaves the original target exactly as it was
//     before Bind was called.
//
// Binding order, source precedence (path, then query for safe methods, then
// body), empty-value and default-value handling are identical to
// DefaultBinder. The JSON request body is still consumed at most once.
//
// The zero value is ready to use.
type AtomicBinder struct{}

// Bind runs the atomic binding pipeline against target. On success target
// contains the merged values; on failure target is unchanged and the returned
// error is either *BindErrors, *cancelledBindError (see ErrBindCancelled) or an
// *HTTPError such as 415 Unsupported Media Type.
func (b *AtomicBinder) Bind(c *Context, target any) error {
	if err := bindContextErr(c); err != nil {
		return err
	}

	shadow, swap, err := bindShadow(target)
	if err != nil {
		return ErrBadRequest.Wrap(err)
	}

	var details []BindErrorDetail
	addErr := func(source string, err error) bool {
		if err == nil {
			return false
		}
		details = append(details, bindDetailFromError(source, err))
		return true
	}

	// Path and query use the same method gating as DefaultBinder; each source
	// writes only into the shadow and every field failure is accumulated.
	if errs := bindPathValuesAtomic(c, shadow); len(errs) > 0 {
		for _, err := range errs {
			addErr(BindSourcePath, err)
		}
	}
	if err := bindContextErr(c); err != nil {
		return err
	}

	method := c.Request().Method
	if method == http.MethodGet || method == http.MethodDelete || method == http.MethodHead || method == QUERY {
		if errs := bindQueryParamsAtomic(c, shadow); len(errs) > 0 {
			for _, err := range errs {
				addErr(BindSourceQuery, err)
			}
		}
		if err := bindContextErr(c); err != nil {
			return err
		}
	}

	if err := bindBodyAtomic(c, shadow, addErr); err != nil {
		// Cancellation aborts the transaction immediately: later sources are not
		// parsed and the target is never swapped.
		return err
	}

	if len(details) > 0 {
		return &BindErrors{
			HTTPError: &HTTPError{Code: http.StatusBadRequest, Message: http.StatusText(http.StatusBadRequest)},
			Details:   details,
		}
	}

	// All sources succeeded: publish the shadow in one swap.
	swap()
	return nil
}

// bindBodyAtomic mirrors BindBody's media-type dispatch but targets the shadow
// value. It returns a non-nil error only for cancellation (which must abort the
// whole transaction); ordinary bind failures are reported through addErr.
func bindBodyAtomic(c *Context, target any, addErr func(source string, err error) bool) error {
	req := c.Request()
	if req.ContentLength == 0 {
		return nil
	}
	if err := bindContextErr(c); err != nil {
		return err
	}

	switch bindBodyMediaType(req) {
	case MIMEApplicationJSON:
		// The serializer reads the body once into a pooled buffer and releases
		// the buffer on return; cancellation makes the body read fail fast.
		if err := c.Echo().JSONSerializer.Deserialize(c, target); err != nil {
			addErr(BindSourceJSON, wrapBindBodyError(err))
		}
	case MIMEApplicationXML, MIMETextXML:
		if err := xml.NewDecoder(req.Body).Decode(target); err != nil {
			addErr(BindSourceXML, wrapBindBodyError(err))
		}
	case MIMEApplicationForm:
		params, err := c.FormValues()
		if err != nil {
			addErr(BindSourceForm, wrapBindBodyError(err))
			break
		}
		for _, bindErr := range collectBindData(target, params, "form", nil) {
			addErr(BindSourceForm, bindErr)
		}
	case MIMEMultipartForm:
		form, err := c.MultipartForm()
		if err != nil {
			addErr(BindSourceForm, wrapBindBodyError(err))
			break
		}
		for _, bindErr := range collectBindData(target, form.Value, "form", form.File) {
			addErr(BindSourceForm, bindErr)
		}
	default:
		addErr("body", &HTTPError{Code: http.StatusUnsupportedMediaType})
	}
	return bindContextErr(c)
}

// bindShadow deep-copies the value pointed to by target into a new value of the
// same type and returns a pointer to the shadow together with a swap function
// that publishes the shadow back into the original target. The copy is deep so
// reference-typed fields (slices, maps, pointers) the binder mutates cannot
// alias and pollute the caller's value on a failed transaction.
func bindShadow(target any) (shadow any, swap func(), err error) {
	v := reflect.ValueOf(target)
	if v.Kind() != reflect.Ptr || v.IsNil() {
		return nil, nil, errors.New("binding element must be a pointer")
	}
	elem := v.Elem()
	dup := reflect.New(elem.Type())
	dup.Elem().Set(deepCopyValue(elem))

	return dup.Interface(), func() { elem.Set(dup.Elem()) }, nil
}

// deepCopyValue returns a value of the same type as v whose mutable contents
// (maps, slices, pointer chains) do not alias v's. Values that cannot be
// mutated through reflection (numbers, strings, booleans and the content of
// unexported struct fields) are copied by value.
func deepCopyValue(v reflect.Value) reflect.Value {
	if !v.IsValid() {
		return v
	}
	switch v.Kind() {
	case reflect.Ptr:
		if v.IsNil() {
			return reflect.Zero(v.Type())
		}
		dup := reflect.New(v.Type().Elem())
		dup.Elem().Set(deepCopyValue(v.Elem()))
		return dup
	case reflect.Interface:
		if v.IsNil() {
			return reflect.Zero(v.Type())
		}
		dup := reflect.New(v.Type()).Elem()
		dup.Set(deepCopyValue(v.Elem()))
		return dup
	case reflect.Map:
		if v.IsNil() {
			return reflect.Zero(v.Type())
		}
		dup := reflect.MakeMapWithSize(v.Type(), v.Len())
		iter := v.MapRange()
		for iter.Next() {
			dup.SetMapIndex(deepCopyValue(iter.Key()), deepCopyValue(iter.Value()))
		}
		return dup
	case reflect.Slice:
		if v.IsNil() {
			return reflect.Zero(v.Type())
		}
		dup := reflect.MakeSlice(v.Type(), v.Len(), v.Cap())
		for i := 0; i < v.Len(); i++ {
			dup.Index(i).Set(deepCopyValue(v.Index(i)))
		}
		return dup
	case reflect.Array:
		dup := reflect.New(v.Type()).Elem()
		for i := 0; i < v.Len(); i++ {
			dup.Index(i).Set(deepCopyValue(v.Index(i)))
		}
		return dup
	case reflect.Struct:
		dup := reflect.New(v.Type()).Elem()
		// Copy the whole struct once (cheap, including unexported fields), then
		// re-deep-copy the settable, mutable reference fields.
		dup.Set(v)
		typ := v.Type()
		for i := 0; i < typ.NumField(); i++ {
			if !dup.Field(i).CanSet() {
				continue
			}
			switch typ.Field(i).Type.Kind() {
			case reflect.Ptr, reflect.Interface, reflect.Map, reflect.Slice:
				dup.Field(i).Set(deepCopyValue(v.Field(i)))
			}
		}
		return dup
	default:
		// numbers, bool, string, chan, func: immutable or not binder-managed.
		return v
	}
}

// BindAtomic is the generic convenience wrapper around AtomicBinder. On
// success it returns the bound value by value; on failure the returned zero
// value is safe to discard because the destination passed to the binder is a
// freshly allocated shadow and never partially published.
//
// Existing code that calls c.Bind(&dst) keeps working unchanged; this helper is
// the opt-in atomic entry point and can sit next to the old call style during
// upgrades.
func BindAtomic[T any](c *Context) (T, error) {
	var dst T
	if err := (&AtomicBinder{}).Bind(c, &dst); err != nil {
		var zero T
		return zero, err
	}
	return dst, nil
}
