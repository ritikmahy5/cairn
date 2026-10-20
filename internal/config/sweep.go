package config

import (
	"errors"
	"fmt"
	"reflect"
	"strings"

	"gopkg.in/yaml.v3"
)

// Sweep lists the fields a run varies, in the order the document gives them.
// Each point of the Cartesian product of the axes' values is its own run.
type Sweep []SweepAxis

// SweepAxis is one varied field.
type SweepAxis struct {
	// Field is the dotted path of the field, for example "index.segment_len".
	Field  string
	Line   int
	Values []yaml.Node
}

// UnmarshalYAML reads a mapping from field path to a non-empty list of
// values. Whether the paths and values are valid is checked by Validate.
func (s *Sweep) UnmarshalYAML(n *yaml.Node) error {
	if n.Kind != yaml.MappingNode {
		return &FieldError{Field: "sweep", Line: n.Line, Msg: "must be a mapping from field path to a list of values"}
	}
	var errs []error
	seen := map[string]bool{}
	axes := Sweep{}
	for i := 0; i+1 < len(n.Content); i += 2 {
		key, val := n.Content[i], n.Content[i+1]
		field := sweepField(key.Value)
		switch {
		case seen[key.Value]:
			errs = append(errs, &FieldError{Field: field, Line: key.Line, Msg: "duplicate key"})
		case val.Kind != yaml.SequenceNode || len(val.Content) == 0:
			errs = append(errs, &FieldError{Field: field, Line: key.Line, Msg: "must be a non-empty list of values"})
		default:
			values := make([]yaml.Node, len(val.Content))
			for j, item := range val.Content {
				values[j] = *item
			}
			axes = append(axes, SweepAxis{Field: key.Value, Line: key.Line, Values: values})
		}
		seen[key.Value] = true
	}
	if len(errs) > 0 {
		return errors.Join(errs...)
	}
	*s = axes
	return nil
}

func sweepField(path string) string { return "sweep[" + path + "]" }

// validateSweep checks that every axis names a field that can vary and that
// every value is valid for it: each value is applied to a copy of c, and the
// copy must pass validation.
func (c *Config) validateSweep() []error {
	var errs []error
	for _, axis := range c.Sweep {
		field := sweepField(axis.Field)
		if axis.Field == "experiment" || axis.Field == "mode" || axis.Field == "sweep" {
			errs = append(errs, &FieldError{Field: field, Line: axis.Line, Msg: "cannot be swept: it defines the run itself"})
			continue
		}
		if _, err := scalarField(reflect.ValueOf(c).Elem(), axis.Field); err != nil {
			errs = append(errs, &FieldError{Field: field, Line: axis.Line, Msg: err.Error()})
			continue
		}
		for i := range axis.Values {
			point := *c
			point.Sweep = nil
			valueField := fmt.Sprintf("%s[%d]", field, i)
			if err := point.set(axis.Field, &axis.Values[i], valueField); err != nil {
				errs = append(errs, err)
				continue
			}
			for _, e := range point.validateFields() {
				msg := e.Error()
				var fe *FieldError
				if errors.As(e, &fe) {
					msg = fe.Msg
				}
				errs = append(errs, &FieldError{
					Field: valueField, Line: axis.Values[i].Line,
					Msg: fmt.Sprintf("value %q is invalid: %s", axis.Values[i].Value, msg),
				})
			}
		}
	}
	return errs
}

// set decodes n into the field at path, reporting errors under errField.
func (c *Config) set(path string, n *yaml.Node, errField string) error {
	v, err := scalarField(reflect.ValueOf(c).Elem(), path)
	if err != nil {
		return &FieldError{Field: errField, Line: n.Line, Msg: err.Error()}
	}
	d := &decoder{lines: map[string]int{}}
	d.decode(n, v, errField)
	return errors.Join(d.errs...)
}

// scalarField returns the settable scalar field of v at a dotted path.
func scalarField(v reflect.Value, path string) (reflect.Value, error) {
	for _, name := range strings.Split(path, ".") {
		if v.Kind() != reflect.Struct {
			return reflect.Value{}, fmt.Errorf("%q is not a field path", path)
		}
		idx, ok := yamlFields(v.Type())[name]
		if !ok {
			return reflect.Value{}, fmt.Errorf("%q does not name a field", path)
		}
		v = v.Field(idx)
	}
	switch v.Kind() {
	case reflect.String, reflect.Bool, reflect.Int, reflect.Int64, reflect.Uint32, reflect.Uint64, reflect.Float64:
		return v, nil
	}
	return reflect.Value{}, fmt.Errorf("%q is not a single-valued field", path)
}
