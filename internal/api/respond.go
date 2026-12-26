package api

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"net/http"

	"github.com/Dev-OSAbhi/Tomato/internal/domain"
	"github.com/gin-gonic/gin"
)

// WriteError emits the single consistent Tomato error JSON envelope.
func WriteError(c *gin.Context, err *domain.AppError) {
	if err == nil {
		err = domain.NewAppError(http.StatusInternalServerError, "INTERNAL_ERROR", "unexpected error")
	}
	c.JSON(err.HTTPStatus, domain.ErrorResponse{
		Error: domain.APIError{
			Code:    err.Code,
			Message: err.Message,
			Details: err.Details,
		},
	})
}

// BindJSON strictly decodes a JSON request body and emits VALIDATION_ERROR on malformed input.
func BindJSON(c *gin.Context, dst any) *domain.AppError {
	raw, err := io.ReadAll(io.LimitReader(c.Request.Body, 1<<20))
	if err != nil {
		return domain.NewAppError(http.StatusBadRequest, "VALIDATION_ERROR", "failed to read request body")
	}
	if len(bytes.TrimSpace(raw)) == 0 {
		return domain.NewAppError(http.StatusBadRequest, "VALIDATION_ERROR", "request body must not be empty")
	}
	// Restore body in case downstream handlers need raw bytes.
	c.Request.Body = io.NopCloser(bytes.NewReader(raw))

	dec := json.NewDecoder(bytes.NewReader(raw))
	if err := dec.Decode(dst); err != nil {
		var syntaxErr *json.SyntaxError
		var typeErr *json.UnmarshalTypeError
		switch {
		case errors.As(err, &syntaxErr):
			return domain.NewAppError(http.StatusBadRequest, "VALIDATION_ERROR", "malformed JSON payload")
		case errors.As(err, &typeErr):
			return domain.NewAppError(http.StatusBadRequest, "VALIDATION_ERROR", "invalid field type for "+typeErr.Field)
		default:
			return domain.NewAppError(http.StatusBadRequest, "VALIDATION_ERROR", "invalid JSON request body")
		}
	}
	return nil
}
