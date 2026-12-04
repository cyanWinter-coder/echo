// SPDX-License-Identifier: MIT
// SPDX-FileCopyrightText: © 2015 LabStack LLC and Echo contributors

package echo

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// multipartRequest builds a multipart request from test form files, reusing the
// shared fixture helper. Entries whose Filename is empty are written as plain
// form fields instead. It returns the request and its boundary.
func multipartRequest(t *testing.T, files ...testFormFile) (*http.Request, string) {
	t.Helper()
	var body bytes.Buffer
	mw := multipart.NewWriter(&body)
	for _, file := range files {
		if file.Filename == "" {
			require.NoError(t, mw.WriteField(file.Fieldname, string(file.Content)))
			continue
		}
		fw, err := mw.CreateFormFile(file.Fieldname, file.Filename)
		require.NoError(t, err)
		_, err = fw.Write(file.Content)
		require.NoError(t, err)
	}
	require.NoError(t, mw.Close())

	req := httptest.NewRequest(http.MethodPost, "/", &body)
	return req, mw.Boundary()
}

func newAtomicContext(t *testing.T, method, target string, body string, contentType string) *Context {
	t.Helper()
	e := New()
	req := httptest.NewRequest(method, target, strings.NewReader(body))
	if contentType != "" {
		req.Header.Set(HeaderContentType, contentType)
	}
	return e.NewContext(req, httptest.NewRecorder())
}

type atomicDTO struct {
	Node   string `json:"node" form:"node" query:"node" param:"node"`
	ID     int    `json:"id" form:"id" query:"id"`
	Labels []string
}

// TestAtomicBinder_SuccessMergesSources mirrors the documented DefaultBinder
// precedence: path first, query (for safe methods) then body, body wins.
func TestAtomicBinder_SuccessMergesSources(t *testing.T) {
	c := newAtomicContext(t, http.MethodPost, "/api/node_from_path/endpoint?node=xxx",
		`{"id": 1, "node": "body_node"}`, MIMEApplicationJSON)
	c.SetPathValues(PathValues{{Name: "node", Value: "node_from_path"}})

	var dto atomicDTO
	require.NoError(t, (&AtomicBinder{}).Bind(c, &dto))
	assert.Equal(t, atomicDTO{Node: "body_node", ID: 1}, dto)
}

// TestAtomicBinder_BodyFailureLeavesTargetUntouched is the core atomicity
// guarantee: a malformed JSON body after path/query binding must not leave the
// caller's target half-updated.
func TestAtomicBinder_BodyFailureLeavesTargetUntouched(t *testing.T) {
	c := newAtomicContext(t, http.MethodPost, "/api/node_from_path/endpoint?node=xxx",
		`{`, MIMEApplicationJSON)
	c.SetPathValues(PathValues{{Name: "node", Value: "node_from_path"}})

	dto := atomicDTO{Node: "original", ID: 42}
	err := (&AtomicBinder{}).Bind(c, &dto)
	require.Error(t, err)

	// The original value is fully preserved — no path value, no zeroing.
	assert.Equal(t, atomicDTO{Node: "original", ID: 42}, dto)

	var bindErrs *BindErrors
	require.True(t, errors.As(err, &bindErrs))
	require.Len(t, bindErrs.Details, 1)
	assert.Equal(t, BindSourceJSON, bindErrs.Details[0].Source)
	assert.Equal(t, http.StatusBadRequest, bindErrs.StatusCode())
}

// TestAtomicBinder_QueryFailureLeavesTargetUntouched covers the path/query
// half of the transaction and verifies field/source/cause are all captured.
func TestAtomicBinder_QueryFailureLeavesTargetUntouched(t *testing.T) {
	c := newAtomicContext(t, http.MethodGet, "/api/node_from_path/endpoint?id=nope",
		`{"id": 1, "node": "zzz"}`, MIMEApplicationJSON)
	c.SetPathValues(PathValues{{Name: "node", Value: "node_from_path"}})

	dto := atomicDTO{Node: "original"}
	err := (&AtomicBinder{}).Bind(c, &dto)
	require.Error(t, err)
	assert.Equal(t, atomicDTO{Node: "original"}, dto)

	var bindErrs *BindErrors
	require.True(t, errors.As(err, &bindErrs))
	require.Len(t, bindErrs.Details, 1)
	detail := bindErrs.Details[0]
	assert.Equal(t, BindSourceQuery, detail.Source)
	assert.Equal(t, "id", detail.Field)
	assert.ErrorContains(t, detail, "ParseInt")
}

// TestAtomicBinder_CollectsMultipleFieldErrors proves field errors no longer
// overwrite each other: every failing field is collected into one BindErrors
// instead of only the first one surviving.
func TestAtomicBinder_CollectsMultipleFieldErrors(t *testing.T) {
	type DTO struct {
		A int `form:"a" query:"a"`
		B int `form:"b" query:"b"`
	}

	t.Run("multiple form fields collected", func(t *testing.T) {
		// POST: the query step is skipped by the method gate, both bad values
		// arrive through the parsed form body.
		c := newAtomicContext(t, http.MethodPost, "/", "a=bad&b=worse", MIMEApplicationForm)

		var dto DTO
		err := (&AtomicBinder{}).Bind(c, &dto)
		require.Error(t, err)

		var bindErrs *BindErrors
		require.True(t, errors.As(err, &bindErrs))
		fields := map[string]string{}
		for _, d := range bindErrs.Details {
			fields[d.Field] = d.Source
		}
		assert.Equal(t, BindSourceForm, fields["a"])
		assert.Equal(t, BindSourceForm, fields["b"])
		assert.Len(t, bindErrs.Details, 2)
	})

	t.Run("query and form sources collected", func(t *testing.T) {
		// GET with a form body: query binding runs first, and ParseForm then
		// merges the URL query into the form map, so the bad field is
		// attributed to both sources.
		c := newAtomicContext(t, http.MethodGet, "/?a=bad", "a=bad", MIMEApplicationForm)

		var dto DTO
		err := (&AtomicBinder{}).Bind(c, &dto)
		require.Error(t, err)

		var bindErrs *BindErrors
		require.True(t, errors.As(err, &bindErrs))
		sources := map[string]bool{}
		for _, d := range bindErrs.Details {
			sources[d.Source] = true
		}
		assert.True(t, sources[BindSourceQuery])
		assert.True(t, sources[BindSourceForm])
	})
}

// TestAtomicBinder_DeepCopyIsolatesReferenceFields ensures slices and maps set
// by an earlier source cannot alias the original target when a later source
// fails.
func TestAtomicBinder_DeepCopyIsolatesReferenceFields(t *testing.T) {
	type DTO struct {
		Tags map[string]string `form:"tags" query:"tags"`
		IDs  []int             `form:"ids" query:"ids"`
		Bad  int               `form:"bad"`
	}
	c := newAtomicContext(t, http.MethodPost, "/?ids=1&ids=2", "bad=nope", MIMEApplicationForm)

	originalMap := map[string]string{"keep": "me"}
	dto := DTO{Tags: originalMap, IDs: []int{99}}
	err := (&AtomicBinder{}).Bind(c, &dto)
	require.Error(t, err)

	// Original references survive untouched and are not mutated through shadow
	// aliases.
	assert.Equal(t, map[string]string{"keep": "me"}, dto.Tags)
	assert.Equal(t, []int{99}, dto.IDs)
}

// TestAtomicBinder_RequiresPointer keeps the historic "pointer target" rule.
func TestAtomicBinder_RequiresPointer(t *testing.T) {
	c := newAtomicContext(t, http.MethodPost, "/", `{}`, MIMEApplicationJSON)
	var dto atomicDTO
	err := (&AtomicBinder{}).Bind(c, dto) //nolint:staticcheck // intentionally passing non-pointer
	require.Error(t, err)
	assert.ErrorContains(t, err, "pointer")
}

// TestAtomicBinder_UnsupportedMediaType stays classifiable as 415 via
// errors.As/StatusCode, matching BindBody's behavior.
func TestAtomicBinder_UnsupportedMediaType(t *testing.T) {
	c := newAtomicContext(t, http.MethodPost, "/", "plain", MIMETextPlain)

	var dto atomicDTO
	err := (&AtomicBinder{}).Bind(c, &dto)
	require.Error(t, err)

	var bindErrs *BindErrors
	require.True(t, errors.As(err, &bindErrs))
	assert.Equal(t, http.StatusUnsupportedMediaType, bindErrs.StatusCode())
}

// TestAtomicBinder_EmptyBodyBindsPathAndQuery documents that an empty body
// leaves defaults intact and still applies earlier sources.
func TestAtomicBinder_EmptyBodyBindsPathAndQuery(t *testing.T) {
	c := newAtomicContext(t, http.MethodGet, "/api/node_from_path/endpoint", "", "")
	c.SetPathValues(PathValues{{Name: "node", Value: "node_from_path"}})

	dto := atomicDTO{ID: 7} // pre-set default
	require.NoError(t, (&AtomicBinder{}).Bind(c, &dto))
	assert.Equal(t, atomicDTO{Node: "node_from_path", ID: 7}, dto)
}

// TestAtomicBinder_CancelledContextStopsBeforeBody verifies that an already
// cancelled request context aborts the transaction, leaves the target alone
// and is distinguishable as ErrBindCancelled / context.Canceled.
func TestAtomicBinder_CancelledContextStopsBeforeBody(t *testing.T) {
	e := New()
	req := httptest.NewRequest(http.MethodPost, "/api/node_from_path/endpoint",
		strings.NewReader(`{"id": 1}`))
	req.Header.Set(HeaderContentType, MIMEApplicationJSON)
	ctx, cancel := context.WithCancel(req.Context())
	cancel()
	req = req.WithContext(ctx)
	c := e.NewContext(req, httptest.NewRecorder())
	c.SetPathValues(PathValues{{Name: "node", Value: "node_from_path"}})

	dto := atomicDTO{Node: "original"}
	err := (&AtomicBinder{}).Bind(c, &dto)
	require.Error(t, err)
	assert.True(t, errors.Is(err, ErrBindCancelled))
	assert.True(t, errors.Is(err, context.Canceled))
	assert.Equal(t, 499, StatusCode(err))
	assert.Equal(t, atomicDTO{Node: "original"}, dto)
}

// TestAtomicBinder_DeadlineExceededMapsTo408 distinguishes timeouts from
// disconnects while remaining matched against context.DeadlineExceeded.
func TestAtomicBinder_DeadlineExceededMapsTo408(t *testing.T) {
	e := New()
	req := httptest.NewRequest(http.MethodPost, "/", strings.NewReader(`{}`))
	req.Header.Set(HeaderContentType, MIMEApplicationJSON)
	ctx, cancel := context.WithDeadline(req.Context(), time.Now())
	defer cancel()
	req = req.WithContext(ctx)
	c := e.NewContext(req, httptest.NewRecorder())

	var dto atomicDTO
	err := (&AtomicBinder{}).Bind(c, &dto)
	require.Error(t, err)
	assert.True(t, errors.Is(err, context.DeadlineExceeded))
	assert.Equal(t, http.StatusRequestTimeout, StatusCode(err))
}

// TestAtomicBinder_JSONConsumedOnce ensures the body is read a single time:
// the pooled serializer drains the request stream, so a second bind cannot
// replay the same JSON payload.
func TestAtomicBinder_JSONConsumedOnce(t *testing.T) {
	c := newAtomicContext(t, http.MethodPost, "/", `{"id": 1}`, MIMEApplicationJSON)

	var first atomicDTO
	require.NoError(t, (&AtomicBinder{}).Bind(c, &first))
	assert.Equal(t, 1, first.ID)

	// The body stream is drained: reading it again yields EOF, which the JSON
	// decoder reports as "unexpected end of JSON input" rather than replaying.
	rest, readErr := io.ReadAll(c.Request().Body)
	require.NoError(t, readErr)
	assert.Empty(t, rest)

	var second atomicDTO
	err := (&AtomicBinder{}).Bind(c, &second)
	require.Error(t, err)
	assert.Equal(t, 0, second.ID)
}

// TestBindErrors_MarshalJSON verifies the aggregate renders as structured
// details that existing error handlers can classify.
func TestBindErrors_MarshalJSON(t *testing.T) {
	err := &BindErrors{
		HTTPError: &HTTPError{Code: http.StatusBadRequest, Message: "Bad Request"},
		Details: []BindErrorDetail{
			{Source: BindSourceQuery, Field: "id", Message: "bad", Cause: errors.New("ParseInt")},
		},
	}
	raw, marshalErr := json.Marshal(err)
	require.NoError(t, marshalErr)
	assert.JSONEq(t, `[{"source":"query","field":"id","message":"bad"}]`, string(raw))

	// The embedded HTTPError stays reachable for classification.
	var httpErr *HTTPError
	require.True(t, errors.As(err, &httpErr))
	assert.Equal(t, http.StatusBadRequest, httpErr.Code)
	assert.Equal(t, http.StatusBadRequest, StatusCode(err))
}

// TestBindAtomic_GenericHelper exercises the generic entry point end to end.
func TestBindAtomic_GenericHelper(t *testing.T) {
	c := newAtomicContext(t, http.MethodPost, "/", `{"id": 5, "node": "n"}`, MIMEApplicationJSON)

	dto, err := BindAtomic[atomicDTO](c)
	require.NoError(t, err)
	assert.Equal(t, atomicDTO{Node: "n", ID: 5}, dto)
}

// TestAtomicBinder_PreservesDefaultValues confirms defaults pre-set on the
// target survive when the request simply omits those fields.
func TestAtomicBinder_PreservesDefaultValues(t *testing.T) {
	type DTO struct {
		Page int `query:"page" form:"page"`
	}
	c := newAtomicContext(t, http.MethodPost, "/", "page=2", MIMEApplicationForm)

	dto := DTO{Page: 25}
	require.NoError(t, (&AtomicBinder{}).Bind(c, &dto))
	assert.Equal(t, 2, dto.Page)

	c2 := newAtomicContext(t, http.MethodPost, "/", "", MIMEApplicationForm)
	dto2 := DTO{Page: 25}
	require.NoError(t, (&AtomicBinder{}).Bind(c2, &dto2))
	assert.Equal(t, 25, dto2.Page)
}

// TestAtomicBinder_MapAndSliceTargets covers non-struct destinations, which
// bindData supports directly: the shadow/swap machinery must work for map and
// slice element types as well.
func TestAtomicBinder_MapAndSliceTargets(t *testing.T) {
	t.Run("form into map target swaps on success", func(t *testing.T) {
		c := newAtomicContext(t, http.MethodPost, "/", "a=1&b=2", MIMEApplicationForm)

		target := map[string]string{}
		require.NoError(t, (&AtomicBinder{}).Bind(c, &target))
		assert.Equal(t, map[string]string{"a": "1", "b": "2"}, target)
	})

	t.Run("JSON slice target swaps on success", func(t *testing.T) {
		c := newAtomicContext(t, http.MethodPost, "/", `[{"id":1},{"id":2}]`, MIMEApplicationJSON)

		var target []atomicDTO
		require.NoError(t, (&AtomicBinder{}).Bind(c, &target))
		require.Len(t, target, 2)
		assert.Equal(t, 1, target[0].ID)
	})

	t.Run("map target failure does not mutate original", func(t *testing.T) {
		// Unsupported map value type is a structural failure: the pre-existing
		// map must stay untouched.
		c := newAtomicContext(t, http.MethodPost, "/", "a=1", MIMEApplicationForm)

		original := map[string]int{"keep": 1}
		err := (&AtomicBinder{}).Bind(c, &original)
		require.Error(t, err)
		assert.Equal(t, map[string]int{"keep": 1}, original)
	})
}

// TestAtomicBinder_MultipartFile verifies file headers survive the shadow copy
// and swap, including when an unrelated scalar field in the same form fails.
func TestAtomicBinder_MultipartFile(t *testing.T) {
	type DTO struct {
		File *multipart.FileHeader `form:"file"`
		Bad  int                   `form:"bad"`
	}

	t.Run("success swaps file header", func(t *testing.T) {
		file := createTestFormFile("file", "atomic.txt")
		req, boundary := multipartRequest(t, file)
		req.Header.Set(HeaderContentType, MIMEMultipartForm+"; boundary="+boundary)
		c := New().NewContext(req, httptest.NewRecorder())

		var dto DTO
		require.NoError(t, (&AtomicBinder{}).Bind(c, &dto))
		require.NotNil(t, dto.File)
		assert.Equal(t, "atomic.txt", dto.File.Filename)
	})

	t.Run("failure leaves nil header untouched", func(t *testing.T) {
		file := createTestFormFile("file", "atomic.txt")
		bad := testFormFile{Fieldname: "bad", Content: []byte("notanint")}
		req, boundary := multipartRequest(t, file, bad)
		req.Header.Set(HeaderContentType, MIMEMultipartForm+"; boundary="+boundary)
		c := New().NewContext(req, httptest.NewRecorder())

		dto := DTO{}
		err := (&AtomicBinder{}).Bind(c, &dto)
		require.Error(t, err)
		assert.Nil(t, dto.File, "failed transaction must not publish the shadow file header")
	})
}

// TestDeepCopyValue_DoesNotAlias covers the copy primitive directly for
// nested pointer, map and slice structures.
func TestDeepCopyValue_DoesNotAlias(t *testing.T) {
	type inner struct{ N int }
	type root struct {
		Ptr   *inner
		Map   map[string]int
		Slice []int
	}
	original := root{
		Ptr:   &inner{N: 1},
		Map:   map[string]int{"a": 1},
		Slice: []int{1, 2},
	}
	v := reflect.ValueOf(original)
	dup := deepCopyValue(v)

	dup.FieldByName("Ptr").Elem().FieldByName("N").SetInt(99)
	dup.FieldByName("Map").SetMapIndex(reflect.ValueOf("a"), reflect.ValueOf(99))
	dup.FieldByName("Slice").Index(0).SetInt(99)

	assert.Equal(t, 1, original.Ptr.N)
	assert.Equal(t, 1, original.Map["a"])
	assert.Equal(t, 1, original.Slice[0])
}
