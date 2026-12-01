// SPDX-License-Identifier: MIT
// SPDX-FileCopyrightText: © 2015 LabStack LLC and Echo contributors

package echo

import (
	"encoding"
	"encoding/xml"
	"errors"
	"fmt"
	"mime/multipart"
	"net/http"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"time"
)

// Binder is the interface that wraps the Bind method.
type Binder interface {
	Bind(c *Context, target any) error
}

// DefaultBinder is the default implementation of the Binder interface.
// For path, query, header, and form binding, time.Time and *time.Time fields (not slices)
// may use a format tag: "date-time" uses the standard RFC3339 decoding, "date-time-local"
// accepts "2006-01-02T15:04:05" with optional fractional seconds, "date" accepts
// "2006-01-02", and other values specify Go time layouts. "date", "date-time-local", and
// layouts without a timezone give UTC times. JSON and XML decoding do not use this tag.
// HTML datetime-local inputs omit seconds by default, so bind them with a Go layout
// such as "2006-01-02T15:04" instead of "date-time-local".
type DefaultBinder struct{}

var errUnsupportedBindMapValue = errors.New("binding element must be a map with string, []string or any values")

// BindUnmarshaler is the interface used to wrap the UnmarshalParam method.
// Types that don't implement this, but do implement encoding.TextUnmarshaler
// will use that interface instead.
type BindUnmarshaler interface {
	// UnmarshalParam decodes and assigns a value from an form or query param.
	UnmarshalParam(param string) error
}

// bindMultipleUnmarshaler is used by binder to unmarshal multiple values from request at once to
// type implementing this interface. For example request could have multiple query fields `?a=1&a=2&b=test` in that case
// for `a` following slice `["1", "2"] will be passed to unmarshaller.
type bindMultipleUnmarshaler interface {
	UnmarshalParams(params []string) error
}

// BindPathValues binds path parameter values to bindable object
func BindPathValues(c *Context, target any) error {
	params := map[string][]string{}
	for _, param := range c.PathValues() {
		params[param.Name] = []string{param.Value}
	}
	if err := bindData(target, params, "param", nil); err != nil {
		return ErrBadRequest.Wrap(err)
	}
	return nil
}

// BindQueryParams binds query params to bindable object
func BindQueryParams(c *Context, target any) error {
	if err := bindData(target, c.QueryParams(), "query", nil); err != nil {
		return ErrBadRequest.Wrap(err)
	}
	return nil
}

// BindBody binds request body contents to bindable object
// NB: then binding forms take note that this implementation uses standard library form parsing
// which parses form data from BOTH URL and BODY if content type is not MIMEMultipartForm
// See non-MIMEMultipartForm: https://golang.org/pkg/net/http/#Request.ParseForm
// See MIMEMultipartForm: https://golang.org/pkg/net/http/#Request.ParseMultipartForm
func BindBody(c *Context, target any) (err error) {
	req := c.Request()
	if req.ContentLength == 0 {
		return
	}

	switch bindBodyMediaType(req) {
	case MIMEApplicationJSON:
		if err = c.Echo().JSONSerializer.Deserialize(c, target); err != nil {
			return wrapBindBodyError(err)
		}
	case MIMEApplicationXML, MIMETextXML:
		if err = xml.NewDecoder(req.Body).Decode(target); err != nil {
			return wrapBindBodyError(err)
		}
	case MIMEApplicationForm:
		params, err := c.FormValues()
		if err != nil {
			return wrapBindBodyError(err)
		}
		if err = bindData(target, params, "form", nil); err != nil {
			return ErrBadRequest.Wrap(err)
		}
	case MIMEMultipartForm:
		params, err := c.MultipartForm()
		if err != nil {
			return wrapBindBodyError(err)
		}
		if err = bindData(target, params.Value, "form", params.File); err != nil {
			return ErrBadRequest.Wrap(err)
		}
	default:
		return &HTTPError{Code: http.StatusUnsupportedMediaType}
	}
	return nil
}

func bindBodyMediaType(req *http.Request) string {
	base, _, _ := strings.Cut(req.Header.Get(HeaderContentType), ";")
	return strings.TrimSpace(base)
}

func wrapBindBodyError(err error) error {
	if StatusCode(err) != 0 {
		return err
	}
	return ErrBadRequest.Wrap(err)
}

// BindHeaders binds HTTP headers to a bindable object
func BindHeaders(c *Context, target any) error {
	if err := bindData(target, c.Request().Header, "header", nil); err != nil {
		return ErrBadRequest.Wrap(err)
	}
	return nil
}

// Bind implements the `Binder#Bind` function.
// Binding is done in following order: 1) path params; 2) query params; 3) request body. Each step COULD override previous
// step bound values. For single source binding use their own methods BindBody, BindQueryParams, BindPathValues.
//
// One Bind is an atomic phase: all sources are bound into a private copy of target that starts from
// the caller's current value (so values pre-set as defaults are preserved), and the copy is committed
// back to target only after every stage succeeds. If any stage or field fails, target is left exactly
// as the caller passed it; a zero-value command therefore stays zero. All collected failures carry
// their field path and source: when more than one failure is collected Bind returns a *BindErrors
// aggregate; a single failure keeps the historical *HTTPError wrapping and error text.
func (b *DefaultBinder) Bind(c *Context, target any) error {
	if target == nil {
		return bindLegacyBind(c, target)
	}

	stage, commit := newBindStage(target)
	coll := &bindCollector{}
	req := c.Request()

	// Stage 1: path params.
	pathParams := make(map[string][]string, len(c.PathValues()))
	for _, param := range c.PathValues() {
		pathParams[param.Name] = []string{param.Value}
	}
	bindDataCollect(stage, pathParams, BindSourceParam, nil, coll, "")

	// Stage 2: query params. Only bind query for GET/DELETE/HEAD/QUERY to avoid unexpected behavior
	// with destination struct binding from body (see bindPathAndQuery for the history of this rule).
	// As in bindPathAndQuery, a path failure skips the query stage.
	if !coll.hasFailures() && queryParamsBound(req.Method) {
		// For example a request URL `&id=1&lang=en` with body `{"id":100,"lang":"de"}` would lead to
		// precedence issues. The HTTP method check restores pre-v4.1.11 behavior (see issue #1670).
		bindDataCollect(stage, c.QueryParams(), BindSourceQuery, nil, coll, "")
	}

	// Preserve the historical errUnsupportedBindMapValue control flow from the old Bind:
	// map destinations with an unsupported element type can still be satisfied by a JSON/XML
	// body, whereas empty bodies and form bodies return the map binding error as-is.
	if coll.hasFailures() && coll.isUnsupportedMap() {
		if req.ContentLength == 0 || isFormBindMediaType(bindBodyMediaType(req)) {
			return coll.finish()
		}
		// Falling through to the body discards the path/query map error, exactly as the legacy
		// Bind discarded bindPathAndQuery's error when it called BindBody.
		coll.reset()
	}

	// Stage 3: request body. Stages are all collected into the same report so one Bind aggregates
	// every field path and source; the stage copy is discarded unless the whole Bind succeeds.
	bindBodyCollect(c, stage, coll)
	if coll.hasFailures() {
		return coll.finish()
	}

	commit()
	return nil
}

// newBindStage creates a private, settable copy of the value pointed to by target and a commit
// function that copies the staged value back into target. Binding writes only touch the stage, so a
// failed Bind cannot partially mutate the caller's destination. The copy starts from the current
// target value so caller-provided defaults survive a successful bind.
func newBindStage(target any) (stage any, commit func()) {
	tv := reflect.ValueOf(target)
	typ := tv.Type().Elem()
	shadow := reflect.New(typ)
	shadow.Elem().Set(tv.Elem())
	return shadow.Interface(), func() {
		tv.Elem().Set(shadow.Elem())
	}
}

func queryParamsBound(method string) bool {
	return method == http.MethodGet || method == http.MethodDelete || method == http.MethodHead || method == QUERY
}

func isFormBindMediaType(mediaType string) bool {
	return mediaType == MIMEApplicationForm || mediaType == MIMEMultipartForm
}

// bindBodyCollect mirrors BindBody's content-type dispatch but binds into the atomic stage and
// records failures in coll (aggregate mode) instead of returning the first one.
func bindBodyCollect(c *Context, target any, coll *bindCollector) {
	req := c.Request()
	if req.ContentLength == 0 {
		return
	}

	switch bindBodyMediaType(req) {
	case MIMEApplicationJSON:
		if err := c.Echo().JSONSerializer.Deserialize(c, target); err != nil {
			topErr := wrapBindBodyError(err)
			coll.addStage(BindSourceJSON, "", nil, err, topErr)
		}
	case MIMEApplicationXML, MIMETextXML:
		if err := xml.NewDecoder(req.Body).Decode(target); err != nil {
			topErr := wrapBindBodyError(err)
			coll.addStage(BindSourceXML, "", nil, err, topErr)
		}
	case MIMEApplicationForm:
		params, err := c.FormValues()
		if err != nil {
			topErr := wrapBindBodyError(err)
			coll.addStage(BindSourceForm, "", nil, err, topErr)
			return
		}
		bindDataCollect(target, params, BindSourceForm, nil, coll, "")
	case MIMEMultipartForm:
		params, err := c.MultipartForm()
		if err != nil {
			topErr := wrapBindBodyError(err)
			coll.addStage(BindSourceForm, "", nil, err, topErr)
			return
		}
		bindDataCollect(target, params.Value, BindSourceForm, params.File, coll, "")
	default:
		httpErr := &HTTPError{Code: http.StatusUnsupportedMediaType}
		coll.addStage("", "", nil, httpErr, httpErr)
	}
}

// bindLegacyBind is the pre-atomic DefaultBinder.Bind implementation. It is only used for a nil
// target, where there is no destination value to stage; all normal binding goes through the atomic
// Bind above.
func bindLegacyBind(c *Context, target any) error {
	if err := bindPathAndQuery(c, target); err != nil {
		req := c.Request()
		if !errors.Is(err, errUnsupportedBindMapValue) || req.ContentLength == 0 {
			return err
		}
		// Form bodies use the same map binding rules. Other bodies have their
		// own decoders, and BindBody handles unsupported media types.
		switch bindBodyMediaType(req) {
		case MIMEApplicationForm, MIMEMultipartForm:
			return err
		}
	}
	return BindBody(c, target)
}

func bindPathAndQuery(c *Context, target any) error {
	if err := BindPathValues(c, target); err != nil {
		return err
	}
	// Only bind query parameters for GET/DELETE/HEAD/QUERY to avoid unexpected behavior with destination struct binding from body.
	// For example a request URL `&id=1&lang=en` with body `{"id":100,"lang":"de"}` would lead to precedence issues.
	// The HTTP method check restores pre-v4.1.11 behavior to avoid these problems (see issue #1670)
	if queryParamsBound(c.Request().Method) {
		return BindQueryParams(c, target)
	}
	return nil
}

// bindFieldMeta is the cached, type-level reflection metadata for a single struct field. Reading struct
// tags (reflect.StructTag.Get) parses the tag string on every call, so for binding-heavy endpoints we
// compute it once per struct type and reuse it across requests (see bindStructMeta). Only type-level data
// is cached here; per-request, per-instance reflect.Value operations still happen in bindData.
type bindFieldMeta struct {
	index int // field index within the struct
	name  string
	// fieldKind is the DECLARED field kind (typeField.Type.Kind()), used only for unmarshal dispatch.
	// It is intentionally not the post-anonymous-pointer-deref live kind; bindData computes that
	// separately as structFieldKind where needed.
	fieldKind reflect.Kind
	anonymous bool   // reflect.StructField.Anonymous
	formatTag string // value of the `format` struct tag
	// binding-source tag values. bindData is only ever called with one of these four tags (see the
	// callers BindPathValues/BindQueryParams/BindBody/BindHeaders). Keep these fields, the four
	// f.Tag.Get(...) lines in bindMetaFor, and the tagName switch in sync if a source is ever added.
	param, query, form, header string
}

// tagName returns the field's tag value for the given binding source tag.
// Keep in sync with the tag fields above and the f.Tag.Get calls in bindMetaFor.
func (m *bindFieldMeta) tagName(tag string) string {
	switch tag {
	case "param":
		return m.param
	case "query":
		return m.query
	case "form":
		return m.form
	case "header":
		return m.header
	default:
		return ""
	}
}

// bindStructMeta is the cached field metadata for a whole struct type, in declaration order.
type bindStructMeta struct {
	fields []bindFieldMeta
}

// bindStructCache memoizes bindStructMeta keyed by struct reflect.Type. Concurrent double-computation is
// harmless because the result is deterministic and idempotent.
var bindStructCache sync.Map // map[reflect.Type]*bindStructMeta

func bindMetaFor(typ reflect.Type) *bindStructMeta {
	if cached, ok := bindStructCache.Load(typ); ok {
		return cached.(*bindStructMeta)
	}
	n := typ.NumField()
	meta := &bindStructMeta{fields: make([]bindFieldMeta, n)}
	for i := range n {
		f := typ.Field(i)
		meta.fields[i] = bindFieldMeta{
			index:     i,
			name:      f.Name,
			anonymous: f.Anonymous,
			fieldKind: f.Type.Kind(),
			formatTag: f.Tag.Get("format"),
			param:     f.Tag.Get("param"),
			query:     f.Tag.Get("query"),
			form:      f.Tag.Get("form"),
			header:    f.Tag.Get("header"),
		}
	}
	bindStructCache.Store(typ, meta)
	return meta
}

// bindData will bind data ONLY fields in destination struct that have EXPLICIT tag
func bindData(destination any, data map[string][]string, tag string, dataFiles map[string][]*multipart.FileHeader) error {
	return bindDataCollect(destination, data, tag, dataFiles, nil, "")
}

// reportFieldBindError handles a per-field conversion/unmarshalling error at one
// of the bind loop's error sites. In legacy mode (coll == nil) it returns the
// historical field-prefixed error so the caller aborts exactly as before. In
// collecting mode it records a structured BindFieldError (with the dotted field
// path and source) and returns nil so the loop continues and later field errors
// are aggregated.
func reportFieldBindError(coll *bindCollector, tag, pathPrefix, fieldName string, values []string, cause error) error {
	legacy := fmt.Errorf("%s: %w", fieldName, cause)
	if coll == nil {
		return legacy
	}
	coll.addField(tag, joinBindPath(pathPrefix, fieldName), values, cause, legacy)
	return nil
}

// reportRawBindError handles bindData errors that historically had no field
// prefix (unsupported map element type, non-struct destination, anonymous-tag
// misuse, unsupported multipart.FileHeader field type). In legacy mode the raw
// error is returned to abort; in collecting mode it is recorded and nil is
// returned so the caller can continue.
func reportRawBindError(coll *bindCollector, tag, pathPrefix, fieldName string, cause error) error {
	if coll == nil {
		return cause
	}
	path := fieldName
	if path != "" {
		path = joinBindPath(pathPrefix, path)
	}
	// Raw sites historically returned the error WITHOUT a field prefix, so the
	// single-failure compatibility return wraps bindErr (the raw cause), not the
	// structured entry whose Error() would add the field path.
	coll.add(&BindFieldError{Source: tag, Field: path, Err: cause}, cause, nil)
	return nil
}

// bindDataCollect is the binding loop. When coll is nil it preserves the
// historical stop-at-first-error behavior and error wrapping exactly. When
// coll is non-nil (the atomic DefaultBinder.Bind path), every failure is
// recorded in the collector and the loop continues so one Bind aggregates all
// field paths and sources. pathPrefix is the dotted path of enclosing untagged
// nested struct fields.
func bindDataCollect(destination any, data map[string][]string, tag string, dataFiles map[string][]*multipart.FileHeader, coll *bindCollector, pathPrefix string) error {
	if destination == nil || (len(data) == 0 && len(dataFiles) == 0) {
		return nil
	}
	hasFiles := len(dataFiles) > 0
	typ := reflect.TypeOf(destination).Elem()
	val := reflect.ValueOf(destination).Elem()

	// Support binding to limited Map destinations:
	// - map[string][]string,
	// - map[string]string <-- (binds first value from data slice)
	// - map[string]any
	// You are better off binding to struct but there are user who want this map feature. Source of data for these cases are:
	// params,query,header,form as these sources produce string values, most of the time slice of strings, actually.
	if typ.Kind() == reflect.Map && typ.Key().Kind() == reflect.String {
		keyType, elemType := typ.Key(), typ.Elem()
		stringType := reflect.TypeFor[string]()
		bindsSlice := elemType.Kind() == reflect.Slice && reflect.TypeFor[[]string]().AssignableTo(elemType)
		if !bindsSlice && !stringType.AssignableTo(elemType) {
			if err := reportRawBindError(coll, tag, "", "", errUnsupportedBindMapValue); err != nil {
				return err
			}
			return nil
		}
		if val.IsNil() {
			val.Set(reflect.MakeMap(typ))
		}
		for k, v := range data {
			// A scalar destination needs a value. Slice destinations can retain
			// empty slices, which is their existing binding behavior.
			if len(v) == 0 && !bindsSlice {
				continue
			}
			key := reflect.ValueOf(k)
			if keyType != stringType {
				key = key.Convert(keyType)
			}
			if bindsSlice {
				val.SetMapIndex(key, reflect.ValueOf(v))
			} else {
				// map[string]any also receives only the first value.
				val.SetMapIndex(key, reflect.ValueOf(v[0]))
			}
		}
		return nil
	}

	// !struct
	if typ.Kind() != reflect.Struct {
		if tag == "param" || tag == "query" || tag == "header" {
			// incompatible type, data is probably to be found in the body
			return nil
		}
		rawErr := errors.New("binding element must be a struct")
		if err := reportRawBindError(coll, tag, "", "", rawErr); err != nil {
			return err
		}
		return nil
	}

	meta := bindMetaFor(typ)
	for fi := range meta.fields { // iterate over all destination fields
		fm := &meta.fields[fi]
		structField := val.Field(fm.index)
		if fm.anonymous {
			if structField.Kind() == reflect.Pointer {
				structField = structField.Elem()
			}
		}
		if !structField.CanSet() {
			continue
		}
		structFieldKind := structField.Kind()
		inputFieldName := fm.tagName(tag)
		if fm.anonymous && structFieldKind == reflect.Struct && inputFieldName != "" {
			// if anonymous struct with query/param/form tags, report an error
			rawErr := errors.New("query/param/form tags are not allowed with anonymous struct field")
			if err := reportRawBindError(coll, tag, pathPrefix, fm.name, rawErr); err != nil {
				return err
			}
			continue
		}

		if inputFieldName == "" {
			// If tag is nil, we inspect if the field is a not BindUnmarshaler struct and try to bind data into it (might contain fields with tags).
			// structs that implement BindUnmarshaler are bound only when they have explicit tag
			if _, ok := structField.Addr().Interface().(BindUnmarshaler); !ok && structFieldKind == reflect.Struct {
				if err := bindDataCollect(structField.Addr().Interface(), data, tag, dataFiles, coll, joinBindPath(pathPrefix, fm.name)); err != nil {
					return err
				}
			}
			// does not have explicit tag and is not an ordinary struct - so move to next field
			continue
		}

		if hasFiles {
			if ok, err := isFieldMultipartFile(structField.Type()); err != nil {
				if rerr := reportRawBindError(coll, tag, pathPrefix, inputFieldName, err); rerr != nil {
					return rerr
				}
				continue
			} else if ok {
				if ok := setMultipartFileHeaderTypes(structField, inputFieldName, dataFiles); ok {
					continue
				}
			}
		}

		inputValue, exists := data[inputFieldName]
		if !exists {
			// Go json.Unmarshal supports case-insensitive binding.  However the
			// url params are bound case-sensitive which is inconsistent.  To
			// fix this we must check all of the map values in a
			// case-insensitive search.
			for k, v := range data {
				if strings.EqualFold(k, inputFieldName) {
					inputValue = v
					exists = true
					break
				}
			}
		}

		if !exists {
			continue
		}
		if len(inputValue) == 0 {
			// Preserve custom multi-value unmarshalling, but otherwise treat
			// entries without values as absent (without allocating pointers).
			value := structField
			if structFieldKind != reflect.Pointer {
				value = structField.Addr()
			}
			if _, multiple := value.Interface().(bindMultipleUnmarshaler); !multiple {
				continue
			}
		}

		// NOTE: algorithm here is not particularly sophisticated. It probably does not work with absurd types like `**[]*int`
		// but it is smart enough to handle niche cases like `*int`,`*[]string`,`[]*int` .

		// try unmarshalling first, in case we're dealing with an alias to an array type
		if ok, err := unmarshalInputsToField(fm.fieldKind, inputValue, structField); ok {
			if err != nil {
				if rerr := reportFieldBindError(coll, tag, pathPrefix, inputFieldName, inputValue, err); rerr != nil {
					return rerr
				}
			}
			continue
		}

		if ok, err := unmarshalInputToField(fm.fieldKind, inputValue[0], structField, fm.formatTag); ok {
			if err != nil {
				if rerr := reportFieldBindError(coll, tag, pathPrefix, inputFieldName, inputValue, err); rerr != nil {
					return rerr
				}
			}
			continue
		}

		// we could be dealing with pointer to slice `*[]string` so dereference it. There are weird OpenAPI generators
		// that could create struct fields like that.
		if structFieldKind == reflect.Pointer {
			structFieldKind = structField.Elem().Kind()
			structField = structField.Elem()
		}

		if structFieldKind == reflect.Slice {
			sliceOf := structField.Type().Elem().Kind()
			numElems := len(inputValue)
			slice := reflect.MakeSlice(structField.Type(), numElems, numElems)
			for j := range numElems {
				if err := setWithProperType(sliceOf, inputValue[j], slice.Index(j)); err != nil {
					if rerr := reportFieldBindError(coll, tag, pathPrefix, inputFieldName, inputValue, err); rerr != nil {
						return rerr
					}
					// Collecting mode records the field once; the partial slice is
					// only written to the discarded stage. Legacy mode returned above.
					break
				}
			}
			structField.Set(slice)
			continue
		}

		if err := setWithProperType(structFieldKind, inputValue[0], structField); err != nil {
			if rerr := reportFieldBindError(coll, tag, pathPrefix, inputFieldName, inputValue, err); rerr != nil {
				return rerr
			}
		}
	}
	return nil
}

func setWithProperType(valueKind reflect.Kind, val string, structField reflect.Value) error {
	// But also call it here, in case we're dealing with an array of BindUnmarshalers
	// Note: format tag not available in this context, so empty string is passed
	if ok, err := unmarshalInputToField(valueKind, val, structField, ""); ok {
		return err
	}

	switch valueKind {
	case reflect.Pointer:
		return setWithProperType(structField.Elem().Kind(), val, structField.Elem())
	case reflect.Int:
		return setIntField(val, 0, structField)
	case reflect.Int8:
		return setIntField(val, 8, structField)
	case reflect.Int16:
		return setIntField(val, 16, structField)
	case reflect.Int32:
		return setIntField(val, 32, structField)
	case reflect.Int64:
		return setIntField(val, 64, structField)
	case reflect.Uint:
		return setUintField(val, 0, structField)
	case reflect.Uint8:
		return setUintField(val, 8, structField)
	case reflect.Uint16:
		return setUintField(val, 16, structField)
	case reflect.Uint32:
		return setUintField(val, 32, structField)
	case reflect.Uint64:
		return setUintField(val, 64, structField)
	case reflect.Bool:
		return setBoolField(val, structField)
	case reflect.Float32:
		return setFloatField(val, 32, structField)
	case reflect.Float64:
		return setFloatField(val, 64, structField)
	case reflect.String:
		structField.SetString(val)
	default:
		return errors.New("unknown type")
	}
	return nil
}

func unmarshalInputsToField(valueKind reflect.Kind, values []string, field reflect.Value) (bool, error) {
	if valueKind == reflect.Pointer {
		if field.IsNil() {
			field.Set(reflect.New(field.Type().Elem()))
		}
		field = field.Elem()
	}

	fieldIValue := field.Addr().Interface()
	unmarshaler, ok := fieldIValue.(bindMultipleUnmarshaler)
	if !ok {
		return false, nil
	}
	return true, unmarshaler.UnmarshalParams(values)
}

func unmarshalInputToField(valueKind reflect.Kind, val string, field reflect.Value, formatTag string) (bool, error) {
	if valueKind == reflect.Pointer {
		if field.IsNil() {
			field.Set(reflect.New(field.Type().Elem()))
		}
		field = field.Elem()
	}

	fieldIValue := field.Addr().Interface()
	// date-time uses the same TextUnmarshaler as an untagged time.Time.
	if formatTag != "" && formatTag != "date-time" {
		if _, isTime := fieldIValue.(*time.Time); isTime {
			// OpenAPI dates and local date-times have no timezone. time.Parse assigns UTC,
			// as it does for custom layouts without timezone information.
			layout := formatTag
			switch formatTag {
			case "date":
				layout = "2006-01-02"
			case "date-time-local":
				layout = "2006-01-02T15:04:05"
			}
			t, err := time.Parse(layout, val)
			if err != nil {
				return true, err
			}
			field.Set(reflect.ValueOf(t))
			return true, nil
		}
	}

	switch unmarshaler := fieldIValue.(type) {
	case BindUnmarshaler:
		return true, unmarshaler.UnmarshalParam(val)
	case encoding.TextUnmarshaler:
		return true, unmarshaler.UnmarshalText([]byte(val))
	}

	return false, nil
}

func setIntField(value string, bitSize int, field reflect.Value) error {
	if value == "" {
		value = "0"
	}
	intVal, err := strconv.ParseInt(value, 10, bitSize)
	if err == nil {
		field.SetInt(intVal)
	}
	return err
}

func setUintField(value string, bitSize int, field reflect.Value) error {
	if value == "" {
		value = "0"
	}
	uintVal, err := strconv.ParseUint(value, 10, bitSize)
	if err == nil {
		field.SetUint(uintVal)
	}
	return err
}

func setBoolField(value string, field reflect.Value) error {
	if value == "" {
		value = "false"
	}
	boolVal, err := strconv.ParseBool(value)
	if err == nil {
		field.SetBool(boolVal)
	}
	return err
}

func setFloatField(value string, bitSize int, field reflect.Value) error {
	if value == "" {
		value = "0.0"
	}
	floatVal, err := strconv.ParseFloat(value, bitSize)
	if err == nil {
		field.SetFloat(floatVal)
	}
	return err
}

var (
	// NOT supported by bind as you can NOT check easily empty struct being actual file or not
	multipartFileHeaderType = reflect.TypeFor[multipart.FileHeader]()
	// supported by bind as you can check by nil value if file existed or not
	multipartFileHeaderPointerType      = reflect.TypeFor[*multipart.FileHeader]()
	multipartFileHeaderSliceType        = reflect.TypeFor[[]multipart.FileHeader]()
	multipartFileHeaderPointerSliceType = reflect.TypeFor[[]*multipart.FileHeader]()
)

func isFieldMultipartFile(field reflect.Type) (bool, error) {
	switch field {
	case multipartFileHeaderPointerType,
		multipartFileHeaderSliceType,
		multipartFileHeaderPointerSliceType:
		return true, nil
	case multipartFileHeaderType:
		return true, errors.New("binding to multipart.FileHeader struct is not supported, use pointer to struct")
	default:
		return false, nil
	}
}

func setMultipartFileHeaderTypes(structField reflect.Value, inputFieldName string, files map[string][]*multipart.FileHeader) bool {
	fileHeaders := files[inputFieldName]
	if len(fileHeaders) == 0 {
		return false
	}

	result := true
	switch structField.Type() {
	case multipartFileHeaderPointerSliceType:
		structField.Set(reflect.ValueOf(fileHeaders))
	case multipartFileHeaderSliceType:
		headers := make([]multipart.FileHeader, len(fileHeaders))
		for i, fileHeader := range fileHeaders {
			headers[i] = *fileHeader
		}
		structField.Set(reflect.ValueOf(headers))
	case multipartFileHeaderPointerType:
		structField.Set(reflect.ValueOf(fileHeaders[0]))
	default:
		result = false
	}

	return result
}
