// SPDX-License-Identifier: MIT
// SPDX-FileCopyrightText: © 2015 LabStack LLC and Echo contributors

// run tests as external package to verify the public API surface end to end
package echo_test

import (
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/labstack/echo/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type externalDTO struct {
	ID int `json:"id" form:"id" query:"id"`
}

// TestExternal_AtomicBind_ErrorResponseClassification verifies the aggregate
// error flows through the standard DefaultHTTPErrorHandler as a 400 with a
// structured, machine-readable body — existing handler classification keeps
// working without special casing the new binder.
func TestExternal_AtomicBind_ErrorResponseClassification(t *testing.T) {
	e := echo.New()
	req := httptest.NewRequest(http.MethodPost, "/", strings.NewReader("id=not-a-number"))
	req.Header.Set(echo.HeaderContentType, echo.MIMEApplicationForm)
	rec := httptest.NewRecorder()
	c := e.NewContext(req, rec)

	var dto externalDTO
	err := (&echo.AtomicBinder{}).Bind(c, &dto)
	require.Error(t, err)

	// Classifiable as an HTTP error and as the aggregate type.
	assert.Equal(t, http.StatusBadRequest, echo.StatusCode(err))
	var bindErrs *echo.BindErrors
	require.True(t, errors.As(err, &bindErrs))
	assert.Equal(t, "id", bindErrs.Details[0].Field)
	assert.Equal(t, echo.BindSourceForm, bindErrs.Details[0].Source)

	// Render through the real default error handler.
	e.HTTPErrorHandler(c, err)
	assert.Equal(t, http.StatusBadRequest, rec.Code)

	var rendered []map[string]string
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &rendered))
	require.Len(t, rendered, 1)
	assert.Equal(t, "id", rendered[0]["field"])
	assert.Equal(t, echo.BindSourceForm, rendered[0]["source"])
}

// TestExternal_AtomicBind_SuccessAndIsolation covers the coexistence story:
// the old c.Bind path still mutates in place while AtomicBinder publishes only
// on full success and leaves the target intact on failure.
func TestExternal_AtomicBind_SuccessAndIsolation(t *testing.T) {
	e := echo.New()

	t.Run("success swaps merged value", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodPost, "/", strings.NewReader(`{"id":7}`))
		req.Header.Set(echo.HeaderContentType, echo.MIMEApplicationJSON)
		c := e.NewContext(req, httptest.NewRecorder())

		dto, err := echo.BindAtomic[externalDTO](c)
		require.NoError(t, err)
		assert.Equal(t, 7, dto.ID)
	})

	t.Run("failure preserves caller target", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodPost, "/", strings.NewReader(`{`))
		req.Header.Set(echo.HeaderContentType, echo.MIMEApplicationJSON)
		c := e.NewContext(req, httptest.NewRecorder())

		dto := externalDTO{ID: 123}
		err := (&echo.AtomicBinder{}).Bind(c, &dto)
		require.Error(t, err)
		assert.Equal(t, 123, dto.ID, "failed atomic bind must not touch the target")
	})

	t.Run("legacy binder still works unchanged", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodPost, "/", strings.NewReader(`{"id":9}`))
		req.Header.Set(echo.HeaderContentType, echo.MIMEApplicationJSON)
		c := e.NewContext(req, httptest.NewRecorder())

		var dto externalDTO
		require.NoError(t, c.Bind(&dto))
		assert.Equal(t, 9, dto.ID)
	})
}

// TestExternal_Idempotent_BindFlow drives the three distinguishable outcomes
// through the generic public API.
func TestExternal_Idempotent_BindFlow(t *testing.T) {
	e := echo.New()
	store := &echo.MemoryIdempotencyStore{}

	// First success.
	req1 := httptest.NewRequest(http.MethodPost, "/", strings.NewReader(`{"id":1}`))
	req1.Header.Set(echo.HeaderContentType, echo.MIMEApplicationJSON)
	res1, err := echo.BindIdempotent[externalDTO](e.NewContext(req1, httptest.NewRecorder()), store, "k")
	require.NoError(t, err)
	assert.False(t, res1.Replay)
	assert.Equal(t, echo.IdempotencyConfirmed, res1.State)

	// Replay ignores the new body.
	req2 := httptest.NewRequest(http.MethodPost, "/", strings.NewReader(`{"id":2}`))
	req2.Header.Set(echo.HeaderContentType, echo.MIMEApplicationJSON)
	res2, err := echo.BindIdempotent[externalDTO](e.NewContext(req2, httptest.NewRecorder()), store, "k")
	require.NoError(t, err)
	assert.True(t, res2.Replay)
	assert.Equal(t, 1, res2.Value.ID)

	// A different key held in flight is a 409 duplicate.
	_, lease := store.Begin("busy")
	require.NotNil(t, lease)
	req3 := httptest.NewRequest(http.MethodPost, "/", strings.NewReader(`{"id":3}`))
	req3.Header.Set(echo.HeaderContentType, echo.MIMEApplicationJSON)
	_, err = echo.BindIdempotent[externalDTO](e.NewContext(req3, httptest.NewRecorder()), store, "busy")
	require.ErrorIs(t, err, echo.ErrBindDuplicate)
	assert.Equal(t, http.StatusConflict, echo.StatusCode(err))
}
