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
	raw, appErr := readBody(c)
	if appErr != nil {
		return appErr
	}
	if !json.Valid(raw) {
		return domain.NewAppError(http.StatusBadRequest, "VALIDATION_ERROR", "expected one valid JSON value")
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

func readBody(c *gin.Context) ([]byte, *domain.AppError) {
	raw, err := io.ReadAll(http.MaxBytesReader(c.Writer, c.Request.Body, 1<<20))
	var tooLarge *http.MaxBytesError
	if errors.As(err, &tooLarge) {
		return nil, domain.NewAppError(413, "PAYLOAD_TOO_LARGE", "request body exceeds 1 MiB")
	}
	if err != nil {
		return nil, domain.NewAppError(400, "VALIDATION_ERROR", "failed to read request body")
	}
	return raw, nil
}
