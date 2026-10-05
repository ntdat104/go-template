package apperr

import (
	"errors"
	"fmt"
)

// Error is a business error carrying a code and the arguments used to render its message.
type Error struct {
	Code Code
	Args []any
	// Err is the underlying cause, logged but never exposed to clients.
	Err error
}

func New(code Code, args ...any) *Error {
	return &Error{Code: code, Args: args}
}

// Wrap attaches a code to an underlying error.
func Wrap(err error, code Code, args ...any) *Error {
	return &Error{Code: code, Args: args, Err: err}
}

func (e *Error) Error() string {
	if e.Err != nil {
		return fmt.Sprintf("code=%d args=%v: %v", e.Code, e.Args, e.Err)
	}
	return fmt.Sprintf("code=%d args=%v", e.Code, e.Args)
}

func (e *Error) Unwrap() error { return e.Err }

// As extracts an *Error from err's chain.
func As(err error) (*Error, bool) {
	var e *Error
	ok := errors.As(err, &e)
	return e, ok
}
