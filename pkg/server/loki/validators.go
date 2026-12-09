package loki

import (
	"errors"
	"fmt"
)

// validationError marks a request the caller got wrong, as opposed to a failure of ours.
type validationError struct{ error }

func invalid(format string, a ...any) error { return validationError{fmt.Errorf(format, a...)} }

// isValidation reports whether err is a request error.
func isValidation(err error) bool {
	var v validationError
	return errors.As(err, &v)
}
