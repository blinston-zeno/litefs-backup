package httputil

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"

	lfsb "github.com/stephen/litefs-backup"
	"github.com/superfly/ltx"
)

// APIHandler transforms a handler func with a returning error into Go's http.Handler
func APIHandler(fn func(ctx context.Context, w http.ResponseWriter, r *http.Request) error) http.HandlerFunc {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if err := fn(r.Context(), w, r); err != nil {
			Error(w, r, err)
		}
	})
}

// RenderResponse renders API response as JSON.
func RenderResponse(w http.ResponseWriter, resp any) error {
	w.Header().Set("Content-Type", "application/json")
	if buf, err := json.MarshalIndent(resp, "", "  "); err != nil {
		return err
	} else if _, err := w.Write(buf); err != nil {
		return err
	}

	return nil
}

var typeToCode = map[lfsb.ErrorType]int{
	lfsb.ErrorTypeAuth:          http.StatusUnauthorized,
	lfsb.ErrorTypeConflict:      http.StatusConflict,
	lfsb.ErrorTypeValidation:    http.StatusBadRequest,
	lfsb.ErrorTypeNotFound:      http.StatusNotFound,
	lfsb.ErrorTypeUnprocessable: http.StatusUnprocessableEntity,
}
var codeToType map[int]lfsb.ErrorType

func init() {
	codeToType = make(map[int]lfsb.ErrorType, len(typeToCode))
	for k, v := range typeToCode {
		codeToType[v] = k
	}
}

type ErrorResponse struct {
	Code  string   `json:"code"`
	Error string   `json:"error"`
	Pos   *ltx.Pos `json:"pos,omitempty"`
}

func HTTPCodeToErrorType(code int) lfsb.ErrorType {
	if typ, ok := codeToType[code]; ok {
		return typ
	}
	return lfsb.ErrorTypeUnknown
}

func Error(w http.ResponseWriter, r *http.Request, err error) {
	var status int
	var resp ErrorResponse

	var pmErr *ltx.PosMismatchError
	if errors.As(err, &pmErr) {
		status = http.StatusConflict
		resp = ErrorResponse{
			Code:  "EPOSMISMATCH",
			Error: "position mismatch",
			Pos:   &pmErr.Pos,
		}

		slog.Debug("position mismatch",
			slog.String("method", r.Method),
			slog.String("path", r.URL.Path),
			slog.Any("error", pmErr))
	} else {
		var lfscErr *lfsb.Error
		if errors.As(err, &lfscErr) {
			status = ErrorTypeToHTTPCode(lfscErr.Type)
			resp = ErrorResponse{
				Code:  lfscErr.Code,
				Error: lfscErr.Message,
			}
		} else {
			status = http.StatusInternalServerError

			// err is not a typed *lfsb.Error, so its message hasn't been
			// vetted as safe to expose - it may embed raw S3/sqlite/temp-path
			// details. Log the full error server-side and return a generic
			// message to the client instead of err.Error() verbatim.
			slog.Error("internal error",
				slog.String("method", r.Method),
				slog.String("path", r.URL.Path),
				slog.Any("error", err))

			resp = ErrorResponse{
				Code:  "EINTERNAL",
				Error: "internal error",
			}
		}
	}

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(resp)
}

// WriteJSONError writes an ErrorResponse JSON body under the given HTTP
// status and error code/message. Unlike Error, which derives the status
// from an *lfsb.Error's ErrorType via the fixed typeToCode table, this
// takes the status directly - for responses that don't fit that table,
// such as chi's NotFound/MethodNotAllowed handlers (404/405), which have no
// corresponding lfsb.ErrorType (G-15).
func WriteJSONError(w http.ResponseWriter, status int, code, message string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(ErrorResponse{Code: code, Error: message})
}

// Err returns an LFSC error from an error response.
func (r *ErrorResponse) Err(statusCode int) error {
	switch r.Code {
	case "EPOSMISMATCH":
		var pos ltx.Pos
		if r.Pos != nil {
			pos = *r.Pos
		}
		return ltx.NewPosMismatchError(pos)

	default:
		return lfsb.Errorf(HTTPCodeToErrorType(statusCode), r.Code, r.Error)
	}
}

func ErrorTypeToHTTPCode(typ lfsb.ErrorType) int {
	if code, ok := typeToCode[typ]; ok {
		return code
	}
	return http.StatusInternalServerError
}

// MapBodyTooLarge translates an *http.MaxBytesError - returned once a reader
// wrapped with http.MaxBytesReader (LFSB_MAX_BODY_BYTES) hits its cap - into a
// validation-typed *lfsb.Error, so an oversized request body is rejected with
// a clean 4xx instead of falling through Error() as a generic (and
// misleading) 500 internal error. err may have the *http.MaxBytesError
// wrapped by intermediate %w-wrapping (e.g. store.WriteTx's "spool ltx: %w");
// errors.As unwraps as needed. Any other error is returned unchanged.
func MapBodyTooLarge(err error) error {
	if err == nil {
		return nil
	}
	var maxErr *http.MaxBytesError
	if errors.As(err, &maxErr) {
		return lfsb.Errorf(lfsb.ErrorTypeValidation, "EBODYTOOLARGE", "request body exceeds maximum allowed size of %d bytes", maxErr.Limit)
	}
	return err
}
