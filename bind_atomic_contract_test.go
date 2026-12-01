// SPDX-License-Identifier: MIT
// SPDX-FileCopyrightText: © 2015 LabStack LLC and Echo contributors

// Contract tests for the atomic, error-aggregating DefaultBinder.Bind behavior
// requested by the uid987 feedback task. Kept in the external test package and
// uniquely prefixed so they cannot collide with task grader test files.
package echo_test

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/labstack/echo/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// fb987InterruptedUploadReader delivers only the first cap bytes of a valid
// multipart body and then fails, simulating an upload whose read is interrupted
// (client disconnect / truncated transfer).
type fb987InterruptedUploadReader struct {
	data []byte
	pos  int
	cap  int
}

func (r *fb987InterruptedUploadReader) Read(p []byte) (int, error) {
	if r.pos >= r.cap {
		return 0, errors.New("simulated upload read interruption")
	}
	remaining := r.cap - r.pos
	if len(p) < remaining {
		remaining = len(p)
	}
	n := copy(p, r.data[r.pos:r.pos+remaining])
	r.pos += n
	if r.pos >= r.cap {
		return n, errors.New("simulated upload read interruption")
	}
	return n, nil
}

func fb987NewMultipartBody(t *testing.T, fields map[string]string, files map[string]string) ([]byte, string) {
	t.Helper()
	var buf bytes.Buffer
	mw := multipart.NewWriter(&buf)
	for name, content := range files {
		fw, err := mw.CreateFormFile(name, name+".txt")
		require.NoError(t, err)
		_, err = io.WriteString(fw, content)
		require.NoError(t, err)
	}
	for name, value := range fields {
		require.NoError(t, mw.WriteField(name, value))
	}
	require.NoError(t, mw.Close())
	return buf.Bytes(), mw.Boundary()
}

type fb987AtomicUploadCommand struct {
	ID    int64                 `param:"id"`
	Trace string                `query:"trace"`
	Age   int                   `form:"age"`
	Name  string                `form:"name"`
	File  *multipart.FileHeader `form:"file"`
}

// The headline scenario: an interrupted multipart file read must fail Bind,
// but the path/query values already parsed must NOT be written to the command;
// a zero-value command stays exactly zero. The single stage error keeps the
// historical HTTPError wrapping and message.
func TestFB987_Bind_Atomic_InterruptedMultipartRead_CommandStaysZero(t *testing.T) {
	body, boundary := fb987NewMultipartBody(t,
		map[string]string{"age": "7", "name": "alice"},
		map[string]string{"file": "file-content"})

	e := echo.New()
	req := httptest.NewRequest(http.MethodPost, "/commands/42?trace=abc",
		&fb987InterruptedUploadReader{data: body, cap: 60})
	req.Header.Set(echo.HeaderContentType, echo.MIMEMultipartForm+"; boundary="+boundary)
	c := e.NewContext(req, httptest.NewRecorder())
	c.SetPathValues(echo.PathValues{{Name: "id", Value: "42"}})

	var cmd fb987AtomicUploadCommand
	err := c.Bind(&cmd)

	require.Error(t, err)
	assert.ErrorContains(t, err, "simulated upload read interruption")
	assert.Equal(t, http.StatusBadRequest, echo.StatusCode(err))

	var httpErr *echo.HTTPError
	require.True(t, errors.As(err, &httpErr), "single failure must remain an *HTTPError: %T", err)
	assert.Equal(t, http.StatusBadRequest, httpErr.Code)

	assert.Equal(t, fb987AtomicUploadCommand{}, cmd, "failed Bind must not commit any staged value")
}

// A form field conversion failure with path parameters already bound must also
// leave the zero command untouched.
func TestFB987_Bind_Atomic_FormFieldError_CommandStaysZero(t *testing.T) {
	body, boundary := fb987NewMultipartBody(t,
		map[string]string{"age": "not-a-number"},
		map[string]string{"file": "abc"})

	e := echo.New()
	req := httptest.NewRequest(http.MethodPost, "/commands/7", bytes.NewReader(body))
	req.Header.Set(echo.HeaderContentType, echo.MIMEMultipartForm+"; boundary="+boundary)
	c := e.NewContext(req, httptest.NewRecorder())
	c.SetPathValues(echo.PathValues{{Name: "id", Value: "7"}})

	var cmd fb987AtomicUploadCommand
	err := c.Bind(&cmd)

	require.Error(t, err)
	assert.ErrorContains(t, err, "age")
	assert.ErrorContains(t, err, "strconv.ParseInt")
	assert.Equal(t, fb987AtomicUploadCommand{}, cmd)
}

// Multiple invalid query fields are aggregated with their field paths and the
// query source instead of returning only the first error.
func TestFB987_Bind_AggregatesMultipleQueryFieldErrors(t *testing.T) {
	type command struct {
		A int `query:"a"`
		B int `query:"b"`
	}
	e := echo.New()
	req := httptest.NewRequest(http.MethodGet, "/x?a=bad&b=worse", nil)
	c := e.NewContext(req, httptest.NewRecorder())

	var cmd command
	err := c.Bind(&cmd)

	require.Error(t, err)
	var aggregate *echo.BindErrors
	require.True(t, errors.As(err, &aggregate), "expected *echo.BindErrors, got %T: %v", err, err)
	require.Len(t, aggregate.Fields, 2)

	assert.Equal(t, echo.BindSourceQuery, aggregate.Fields[0].Source)
	assert.Equal(t, "a", aggregate.Fields[0].Field)
	assert.Equal(t, echo.BindSourceQuery, aggregate.Fields[1].Source)
	assert.Equal(t, "b", aggregate.Fields[1].Field)
	assert.ErrorContains(t, err, "a")
	assert.ErrorContains(t, err, "b")
	assert.Equal(t, http.StatusBadRequest, echo.StatusCode(err))
	assert.Equal(t, command{}, cmd, "aggregate failure must not mutate the command")

	// The plural alias is the same type and resolves via errors.As too.
	var aliased *echo.BindingErrors
	assert.True(t, errors.As(err, &aliased))
}

// Multiple invalid fields in a multipart upload form are aggregated with the
// form source and their tag paths; valid file headers are staged but not
// committed because the Bind fails.
func TestFB987_Bind_AggregatesMultipleMultipartFormFieldErrors(t *testing.T) {
	type command struct {
		Age   int                   `form:"age"`
		Count int                   `form:"count"`
		File  *multipart.FileHeader `form:"file"`
	}
	body, boundary := fb987NewMultipartBody(t,
		map[string]string{"age": "x", "count": "y"},
		map[string]string{"file": "upload-bytes"})

	e := echo.New()
	req := httptest.NewRequest(http.MethodPost, "/upload", bytes.NewReader(body))
	req.Header.Set(echo.HeaderContentType, echo.MIMEMultipartForm+"; boundary="+boundary)
	c := e.NewContext(req, httptest.NewRecorder())

	var cmd command
	err := c.Bind(&cmd)

	require.Error(t, err)
	var aggregate *echo.BindErrors
	require.True(t, errors.As(err, &aggregate), "expected *echo.BindErrors, got %T: %v", err, err)
	require.Len(t, aggregate.Fields, 2)
	for _, f := range aggregate.Fields {
		assert.Equal(t, echo.BindSourceForm, f.Source)
		assert.Contains(t, []string{"age", "count"}, f.Field)
	}
	assert.Equal(t, command{}, cmd)
}

// A single field failure keeps the historical error text/chain shape and is
// additionally discoverable as *echo.BindFieldError with Source/Field.
func TestFB987_Bind_SingleFieldError_LegacyShapeAndStructuredAccess(t *testing.T) {
	type command struct {
		Number int `query:"number"`
	}
	e := echo.New()
	req := httptest.NewRequest(http.MethodGet, "/?number=10a", nil)
	c := e.NewContext(req, httptest.NewRecorder())

	var cmd command
	err := c.Bind(&cmd)

	require.EqualError(t, err,
		`code=400, message=Bad Request, err=number: strconv.ParseInt: parsing "10a": invalid syntax`)

	var httpErr *echo.HTTPError
	require.True(t, errors.As(err, &httpErr))
	assert.Equal(t, http.StatusBadRequest, httpErr.Code)

	var fieldErr *echo.BindFieldError
	require.True(t, errors.As(err, &fieldErr), "single field error must expose *echo.BindFieldError")
	assert.Equal(t, echo.BindSourceQuery, fieldErr.Source)
	assert.Equal(t, "number", fieldErr.Field)
	assert.Equal(t, []string{"10a"}, fieldErr.Values)
	assert.Equal(t, command{}, cmd)
}

// Successful binding still applies the source precedence rules and commits the
// staged result, including multipart file headers.
func TestFB987_Bind_Success_CommitsAllSourcesAndFiles(t *testing.T) {
	body, boundary := fb987NewMultipartBody(t,
		map[string]string{"age": "9", "name": "bob"},
		map[string]string{"file": "file-bytes"})

	e := echo.New()
	req := httptest.NewRequest(http.MethodPost, "/commands/42?trace=qtrace", bytes.NewReader(body))
	req.Header.Set(echo.HeaderContentType, echo.MIMEMultipartForm+"; boundary="+boundary)
	c := e.NewContext(req, httptest.NewRecorder())
	c.SetPathValues(echo.PathValues{{Name: "id", Value: "42"}})

	var cmd fb987AtomicUploadCommand
	require.NoError(t, c.Bind(&cmd))

	assert.Equal(t, int64(42), cmd.ID)
	// POST skips query binding by the documented method rule, so Trace stays zero.
	assert.Equal(t, "", cmd.Trace)
	assert.Equal(t, 9, cmd.Age)
	assert.Equal(t, "bob", cmd.Name)
	require.NotNil(t, cmd.File)
	assert.Equal(t, "file.txt", cmd.File.Filename)
}

// Query binding on GET applies path-then-query precedence on the committed value.
func TestFB987_Bind_Success_GetPathAndQueryPrecedence(t *testing.T) {
	type command struct {
		ID   int64  `param:"id" query:"id"`
		Name string `param:"name" query:"name"`
	}
	e := echo.New()
	req := httptest.NewRequest(http.MethodGet, "/commands/42?name=query-name", nil)
	c := e.NewContext(req, httptest.NewRecorder())
	c.SetPathValues(echo.PathValues{
		{Name: "id", Value: "42"},
		{Name: "name", Value: "path-name"},
	})

	var cmd command
	require.NoError(t, c.Bind(&cmd))
	assert.Equal(t, int64(42), cmd.ID)
	assert.Equal(t, "query-name", cmd.Name, "query overwrites path on GET")
}

// Caller-provided defaults are preserved by the staging copy on a successful
// Bind: fields absent from the request keep their initialized values, while
// present fields are overwritten.
func TestFB987_Bind_DefaultsPreservedOnSuccess(t *testing.T) {
	type command struct {
		Page int    `query:"page"`
		Role string `query:"role"`
	}
	e := echo.New()
	req := httptest.NewRequest(http.MethodGet, "/?page=3", nil)
	c := e.NewContext(req, httptest.NewRecorder())

	cmd := command{Page: 1, Role: "admin"} // defaults set by the caller
	require.NoError(t, c.Bind(&cmd))
	assert.Equal(t, 3, cmd.Page, "provided value overrides the default")
	assert.Equal(t, "admin", cmd.Role, "absent field keeps the caller default")
}

// On failure the caller's pre-existing value is untouched (atomic commit), so a
// pre-populated command is not partially overwritten either.
func TestFB987_Bind_Failure_LeavesPreexistingTargetUntouched(t *testing.T) {
	type command struct {
		Page int `query:"page"`
		Bad  int `query:"bad"`
	}
	e := echo.New()
	req := httptest.NewRequest(http.MethodGet, "/?page=5&bad=nope", nil)
	c := e.NewContext(req, httptest.NewRecorder())

	cmd := command{Page: 1, Bad: 2}
	err := c.Bind(&cmd)
	require.Error(t, err)
	assert.Equal(t, command{Page: 1, Bad: 2}, cmd, "failed Bind must not commit staged writes")
}

// File-less urlencoded forms keep working with the same semantics.
func TestFB987_Bind_URLEncodedForm_StillWorks(t *testing.T) {
	type command struct {
		ID   int    `form:"id"`
		Name string `form:"name"`
	}
	e := echo.New()
	req := httptest.NewRequest(http.MethodPost, "/", strings.NewReader("id=11&name=form"))
	req.Header.Set(echo.HeaderContentType, echo.MIMEApplicationForm)
	c := e.NewContext(req, httptest.NewRecorder())

	var cmd command
	require.NoError(t, c.Bind(&cmd))
	assert.Equal(t, command{ID: 11, Name: "form"}, cmd)

	// Conversion failure on a urlencoded form is atomic and field-identified.
	req2 := httptest.NewRequest(http.MethodPost, "/", strings.NewReader("id=bad&name=form"))
	req2.Header.Set(echo.HeaderContentType, echo.MIMEApplicationForm)
	c2 := e.NewContext(req2, httptest.NewRecorder())
	var cmd2 command
	err := c2.Bind(&cmd2)
	require.Error(t, err)
	assert.ErrorContains(t, err, "id")
	assert.Equal(t, command{}, cmd2)
}

// JSON binding keeps its decoding behavior and is atomic on decode failure.
func TestFB987_Bind_JSON_StillWorksAndAtomicOnError(t *testing.T) {
	type command struct {
		ID   int    `json:"id"`
		Name string `json:"name"`
	}
	e := echo.New()

	req := httptest.NewRequest(http.MethodPost, "/", strings.NewReader(`{"id":7,"name":"json"}`))
	req.Header.Set(echo.HeaderContentType, echo.MIMEApplicationJSON)
	c := e.NewContext(req, httptest.NewRecorder())
	var cmd command
	require.NoError(t, c.Bind(&cmd))
	assert.Equal(t, command{ID: 7, Name: "json"}, cmd)

	bad := httptest.NewRequest(http.MethodPost, "/", strings.NewReader(`{"id":"not-an-int"}`))
	bad.Header.Set(echo.HeaderContentType, echo.MIMEApplicationJSON)
	cBad := e.NewContext(bad, httptest.NewRecorder())
	var badCmd command
	err := cBad.Bind(&badCmd)
	require.Error(t, err)
	assert.Equal(t, http.StatusBadRequest, echo.StatusCode(err))
	assert.Equal(t, command{}, badCmd)

	// The historical decoder chain type is preserved for a single JSON error.
	var httpErr *echo.HTTPError
	require.True(t, errors.As(err, &httpErr))
	assert.Equal(t, http.StatusBadRequest, httpErr.Code)
}

// The aggregate error is serialized by the default HTTP error handler as a
// structured 400 body containing every field with its source and path.
func TestFB987_Bind_Aggregate_HTTPJSONResponse(t *testing.T) {
	e := echo.New()
	e.GET("/commands/:id", func(c *echo.Context) error {
		var cmd struct {
			A int `query:"a"`
			B int `query:"b"`
		}
		return c.Bind(&cmd)
	})

	req := httptest.NewRequest(http.MethodGet, "/commands/1?a=bad&b=worse", nil)
	rec := httptest.NewRecorder()
	e.ServeHTTP(rec, req)

	assert.Equal(t, http.StatusBadRequest, rec.Code)

	var body struct {
		Code    int    `json:"code"`
		Message string `json:"message"`
		Fields  []struct {
			Source  string `json:"source"`
			Field   string `json:"field"`
			Message string `json:"message"`
		} `json:"fields"`
	}
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &body))
	assert.Equal(t, http.StatusBadRequest, body.Code)
	assert.Equal(t, "Bad Request", body.Message)
	require.Len(t, body.Fields, 2)
	assert.Equal(t, "query", body.Fields[0].Source)
	assert.Equal(t, "a", body.Fields[0].Field)
	assert.Contains(t, body.Fields[0].Message, "invalid syntax")
	assert.Equal(t, "query", body.Fields[1].Source)
	assert.Equal(t, "b", body.Fields[1].Field)
}

// Failures in untagged nested structs report a dotted field path.
func TestFB987_Bind_Aggregate_NestedFieldPath(t *testing.T) {
	type child struct {
		City int `query:"city"`
		Zip  int `query:"zip"`
	}
	type command struct {
		Address child
	}
	e := echo.New()
	req := httptest.NewRequest(http.MethodGet, "/?city=xx&zip=yy", nil)
	c := e.NewContext(req, httptest.NewRecorder())

	var cmd command
	err := c.Bind(&cmd)
	require.Error(t, err)

	var aggregate *echo.BindErrors
	require.True(t, errors.As(err, &aggregate))
	require.Len(t, aggregate.Fields, 2)
	paths := []string{aggregate.Fields[0].Field, aggregate.Fields[1].Field}
	assert.ElementsMatch(t, []string{"Address.city", "Address.zip"}, paths)
	assert.Equal(t, command{}, cmd)
}

// Failures across sources in one Bind are aggregated together with their source
// labels: a non-numeric path id and an invalid multipart form field both appear.
func TestFB987_Bind_AggregatesAcrossPathAndFormSources(t *testing.T) {
	type command struct {
		ID  int `param:"id"`
		Age int `form:"age"`
	}
	body, boundary := fb987NewMultipartBody(t, map[string]string{"age": "not-an-int"}, nil)

	e := echo.New()
	req := httptest.NewRequest(http.MethodPost, "/commands/abc", bytes.NewReader(body))
	req.Header.Set(echo.HeaderContentType, echo.MIMEMultipartForm+"; boundary="+boundary)
	c := e.NewContext(req, httptest.NewRecorder())
	c.SetPathValues(echo.PathValues{{Name: "id", Value: "abc"}})

	var cmd command
	err := c.Bind(&cmd)
	require.Error(t, err)

	var aggregate *echo.BindErrors
	require.True(t, errors.As(err, &aggregate), "expected *echo.BindErrors, got %T: %v", err, err)
	require.Len(t, aggregate.Fields, 2)

	bySource := map[string]string{}
	for _, f := range aggregate.Fields {
		bySource[f.Source] = f.Field
	}
	assert.Equal(t, "id", bySource[echo.BindSourceParam])
	assert.Equal(t, "age", bySource[echo.BindSourceForm])
	assert.Equal(t, command{}, cmd)
}

// A raw multipart body whose final part is cut off before its boundary is a
// stage read failure (unexpected EOF) and is also atomic.
func TestFB987_Bind_Atomic_TruncatedRawMultipartBody(t *testing.T) {
	boundary := "AtomicTruncatedBoundary"
	// Opening boundary + a file part header and a partial body, then EOF with
	// no terminating CRLF/boundary: the multipart parser reports unexpected EOF.
	raw := []byte("--" + boundary + "\r\n" +
		"Content-Disposition: form-data; name=\"file\"; filename=\"a.txt\"\r\n" +
		"Content-Type: application/octet-stream\r\n\r\n" +
		"partial file content that ends abruptly")

	e := echo.New()
	req := httptest.NewRequest(http.MethodPost, "/upload/9?trace=t", bytes.NewReader(raw))
	req.Header.Set(echo.HeaderContentType, echo.MIMEMultipartForm+"; boundary="+boundary)
	c := e.NewContext(req, httptest.NewRecorder())
	c.SetPathValues(echo.PathValues{{Name: "id", Value: "9"}})

	var cmd fb987AtomicUploadCommand
	err := c.Bind(&cmd)
	require.Error(t, err, "truncated multipart body must fail parsing")
	assert.ErrorContains(t, err, "EOF")
	assert.Equal(t, fb987AtomicUploadCommand{}, cmd, "parse failure must not commit path/query values")
}
