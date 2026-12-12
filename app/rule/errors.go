package rule

import (
	"fmt"
	"strconv"
)

// ValidationError says which part of a rule is wrong and how to fix it.
type ValidationError struct {
	Field  string
	Reason string
}

func (e *ValidationError) Error() string { return e.Field + ": " + e.Reason }

func invalid(field, format string, args ...any) error {
	return &ValidationError{Field: field, Reason: fmt.Sprintf(format, args...)}
}

func indexPath(path string, i int) string { return path + "[" + strconv.Itoa(i) + "]" }
