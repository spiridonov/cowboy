package loki

import (
	"errors"
	"fmt"
)

// MaxQueryLimit is the largest limit a query may ask for.
const MaxQueryLimit = 5000

// validationError marks a request the caller got wrong, as opposed to a failure of ours.
type validationError struct{ error }

func invalid(format string, a ...any) error { return validationError{fmt.Errorf(format, a...)} }

// ValidateQueryRange checks a parsed query_range request. Structural validation of
// requests lives here and only here; the layers below assume it was done.
func ValidateQueryRange(r *QueryRangeRequest) error {
	if r.Limit <= 0 || r.Limit > MaxQueryLimit {
		return invalid("limit must be between 1 and %d", MaxQueryLimit)
	}
	if r.End <= r.Start {
		return invalid("end must be after start")
	}
	return nil
}

// isValidation reports whether err is a request error.
func isValidation(err error) bool {
	var v validationError
	return errors.As(err, &v)
}
