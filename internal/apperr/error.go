package apperr

import (
	"fmt"

	"github.com/pkg/errors"
)

type Error struct {
	Code Code
	Args []any

	Err error
}

func New(code Code, args ...any) *Error {
	return &Error{Code: code, Args: args}
}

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

func As(err error) (*Error, bool) {
	var e *Error
	ok := errors.As(err, &e)
	return e, ok
}
