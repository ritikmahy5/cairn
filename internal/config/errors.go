package config

import "fmt"

// FieldError reports an invalid value. Field is the dotted path of the
// field, for example "index.segment_len"; Line is its line in the YAML
// document, or 0 when the field was not written in the document.
type FieldError struct {
	Field string
	Line  int
	Msg   string
}

func (e *FieldError) Error() string {
	if e.Line > 0 {
		return fmt.Sprintf("%s (line %d): %s", e.Field, e.Line, e.Msg)
	}
	return fmt.Sprintf("%s: %s", e.Field, e.Msg)
}

// UnknownFieldError reports a key that is not part of the schema, usually a
// typo.
type UnknownFieldError struct {
	Field string
	Line  int
}

func (e *UnknownFieldError) Error() string {
	return fmt.Sprintf("%s (line %d): unknown field", e.Field, e.Line)
}
