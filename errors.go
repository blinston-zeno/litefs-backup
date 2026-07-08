package lfsb

import (
	"errors"
	"fmt"

	"github.com/superfly/ltx"
)

type ErrorType string

const (
	ErrorTypeAuth          ErrorType = "auth"
	ErrorTypeConflict      ErrorType = "conflict"
	ErrorTypeNotFound      ErrorType = "notfound"
	ErrorTypeValidation    ErrorType = "validation"
	ErrorTypeUnprocessable ErrorType = "unprocessable"

	ErrorTypeUnknown = "unknown"
)

type Error struct {
	Type              ErrorType
	Code              string
	Message           string
	TXID              ltx.TXID
	PostApplyChecksum ltx.Pos
}

// Error implements Error interace
func (e *Error) Error() string {
	return fmt.Sprintf("%s (%s): %s", e.Type, e.Code, e.Message)
}

// Errorf is a helper function for returning Error values.
func Errorf(typ ErrorType, code, format string, a ...any) *Error {
	return &Error{
		Type:    typ,
		Code:    code,
		Message: fmt.Sprintf(format, a...),
	}
}

func (e *Error) Is(err error) bool {
	if re, ok := err.(*Error); ok {
		return e.Type == re.Type && e.Code == re.Code && e.Message == re.Message
	}

	return false
}

// ErrorCode returns the error code from an error. Returns blank if err is nil.
// Returns EINTERNAL if no lfsc.Error is found.
func ErrorCode(err error) string {
	if err == nil {
		return ""
	}

	for {
		switch x := err.(type) {
		case *Error:
			return x.Code
		case interface{ Unwrap() error }:
			err = x.Unwrap()
		default:
			return "EINTERNAL"
		}
	}
}

// Common error codes. Used for compile-time checks.
const (
	EPOSMISMATCH       = "EPOSMISMATCH"
	ENOCLUSTER         = "ENOCLUSTER"
	ENOCOMPACTION      = "ENOCOMPACTION"
	EPARTIALCOMPACTION = "EPARTIALCOMPACTION"
	EAUTHREQUIRED      = "EAUTHREQUIRED"
	EBADTOKEN          = "EBADTOKEN"

	// ELEASE is returned when an operation against shared remote storage
	// (a conditional-create used to coordinate the bucket-scoped singleton
	// lease, or a compaction/retention write gated on holding it) cannot
	// proceed because another Store already holds -- or this Store no
	// longer holds -- that lease. See store/lease.go.
	ELEASE = "ELEASE"
)

var (
	ErrInvalidLTXFilename = Errorf(ErrorTypeValidation, "EBADPATH", "invalid ltx filename")

	ErrClusterRequired = Errorf(ErrorTypeValidation, "EBADCLUSTER", "cluster required")
	ErrClusterInvalid  = Errorf(ErrorTypeValidation, "EBADCLUSTER", "cluster invalid")

	ErrDatabaseRequired = Errorf(ErrorTypeValidation, "EBADDB", "database required")
	ErrDatabaseNotFound = Errorf(ErrorTypeNotFound, "ENODB", "database not found")

	ErrMinTXIDRequired = Errorf(ErrorTypeValidation, "EBADTXID", "minimum transaction id required")
	ErrMaxTXIDRequired = Errorf(ErrorTypeValidation, "EBADTXID", "maximum transaction id required")
	// ErrInvalidPos      = Errorf(ErrorTypeValidation, "EBADPOS", "DB position is invalid")

	ErrCannotCompactToLevelZero = Errorf(ErrorTypeValidation, "EBADLEVEL", "cannot compact to level zero")
	ErrCompactionLevelTooHigh   = Errorf(ErrorTypeValidation, "EBADLEVEL", "compaction level too high")

	ErrTxNotAvailable = Errorf(ErrorTypeNotFound, "ENOTXID", "tx not available")
	// ErrPgnoOutOfBounds = Errorf(ErrorTypeNotFound, "EPGNOOOB", "page number out of bounds")
	ErrPageNotFound = Errorf(ErrorTypeNotFound, "ENOPAGE", "page not found")
	// ErrInvalidPgno     = Errorf(ErrorTypeValidation, "EINVALIDPGNO", "invalid page number")

	ErrTimestampNotAvailable = Errorf(ErrorTypeNotFound, "ENOTIMESTAMP", "timestamp not available")

	// ErrSnapshotSourceVanished is returned when a file selected by a
	// snapshot/compaction plan disappears (e.g. deleted by retention)
	// before it can be opened. This is a benign race between planning and
	// reading the plan's files; the caller should retry the operation
	// against a freshly-computed plan, so it is typed as a conflict (like a
	// position mismatch) rather than an opaque internal error.
	ErrSnapshotSourceVanished = Errorf(ErrorTypeConflict, "ESNAPSHOTRACE", "snapshot source file no longer available; retry")

	ErrPageSizeMismatch = Errorf(ErrorTypeUnprocessable, "EBADHEADER", "page size mismatch")

	// ErrAuthTokenRequired is returned when shared-secret authentication is
	// enabled (Config.AuthTokens non-empty) but the request's Authorization
	// header did not include a token (i.e. "cluster <name>" with no third
	// part).
	ErrAuthTokenRequired = Errorf(ErrorTypeAuth, EAUTHREQUIRED, "authentication required: token missing from authorization header")
	// ErrAuthTokenInvalid is returned when a token was supplied but does not
	// match any of the server's configured tokens.
	ErrAuthTokenInvalid = Errorf(ErrorTypeAuth, EBADTOKEN, "authentication failed: invalid token")
)

// IsApplicationError returns true if err is an lfsc.Error or ltx.PositionMismatchError.
func IsApplicationError(err error) bool {
	if err == nil {
		return false
	}

	var lfscError *Error
	if errors.As(err, &lfscError) {
		return true
	}

	var posMismatchError *ltx.PosMismatchError
	return errors.As(err, &posMismatchError)
}
