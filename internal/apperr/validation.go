package apperr

import "fmt"

type Violation struct {
	Field         string
	RejectedValue any
	Code          Code
}

type ValidationError struct {
	Violations []Violation
}

func (e *ValidationError) Error() string {
	return fmt.Sprintf("validation failed: %d violation(s)", len(e.Violations))
}
