package apperr

import "fmt"

// Violation is one invalid field of a request.
type Violation struct {
	Field         string
	RejectedValue any
	Code          Code
}

// ValidationError groups the violations of a request. It renders as INVALID_PARAMETERS.
type ValidationError struct {
	Violations []Violation
}

func (e *ValidationError) Error() string {
	return fmt.Sprintf("validation failed: %d violation(s)", len(e.Violations))
}
