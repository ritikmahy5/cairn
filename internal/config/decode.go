package config

import (
	"errors"
	"fmt"
	"reflect"
	"regexp"
	"strings"

	"gopkg.in/yaml.v3"
)

// decoder fills a struct from a YAML node tree field by field. It exists
// because yaml.v3's own struct decoding accepts duplicate keys when decoding
// via yaml.Node and reports type errors by line only; walking the tree here
// lets every error name its field. Values already in the target (the
// defaults) are kept for fields the document does not set.
type decoder struct {
	errs []error
	// lines maps the dotted path of every field present in the document to
	// its line.
	lines map[string]int
}

var (
	nodeType        = reflect.TypeFor[yaml.Node]()
	unmarshalerType = reflect.TypeFor[yaml.Unmarshaler]()
	zeroPadded      = regexp.MustCompile(`^[-+]?0[0-9_]`)
)

func (d *decoder) fail(path string, n *yaml.Node, format string, args ...any) {
	d.errs = append(d.errs, &FieldError{Field: path, Line: n.Line, Msg: fmt.Sprintf(format, args...)})
}

func (d *decoder) decode(n *yaml.Node, v reflect.Value, path string) {
	if n.Kind == yaml.AliasNode {
		n = n.Alias
	}
	switch {
	case v.Type() == nodeType:
		v.Set(reflect.ValueOf(*n))
		return
	case reflect.PointerTo(v.Type()).Implements(unmarshalerType):
		if err := n.Decode(v.Addr().Interface()); err != nil {
			d.errs = append(d.errs, prefixErrors(path, n, err)...)
		}
		return
	}

	switch v.Kind() {
	case reflect.Struct:
		if n.Kind != yaml.MappingNode {
			d.fail(path, n, "must be a mapping of fields")
			return
		}
		fields := yamlFields(v.Type())
		seen := map[string]bool{}
		for i := 0; i+1 < len(n.Content); i += 2 {
			key, val := n.Content[i], n.Content[i+1]
			field := joinPath(path, key.Value)
			if seen[key.Value] {
				d.fail(field, key, "duplicate key")
				continue
			}
			seen[key.Value] = true
			idx, ok := fields[key.Value]
			if !ok {
				d.errs = append(d.errs, &UnknownFieldError{Field: field, Line: key.Line})
				continue
			}
			d.lines[field] = key.Line
			d.decode(val, v.Field(idx), field)
		}

	case reflect.Slice:
		if n.Kind != yaml.SequenceNode {
			d.fail(path, n, "must be a list")
			return
		}
		s := reflect.MakeSlice(v.Type(), len(n.Content), len(n.Content))
		for i, item := range n.Content {
			d.decode(item, s.Index(i), fmt.Sprintf("%s[%d]", path, i))
		}
		v.Set(s)

	case reflect.String, reflect.Bool, reflect.Int, reflect.Int64, reflect.Uint32, reflect.Uint64, reflect.Float64:
		if n.Kind != yaml.ScalarNode {
			d.fail(path, n, "must be a single value, not a mapping or list")
			return
		}
		if n.Tag == "!!null" {
			d.fail(path, n, `has no value; write "" for an empty string or remove the key to use the default`)
			return
		}
		// yaml.v3 converts between scalar types silently (1.5 into an integer
		// field becomes 1), so the resolved YAML type must match the field's.
		if !tagFits(n.ShortTag(), v.Kind()) {
			d.fail(path, n, "cannot use %q as %s", n.Value, typeName(v.Type()))
			return
		}
		// yaml.v3 reads a leading zero as octal (0042 is 34). Nobody writes a
		// seed or a count that way on purpose, so require an explicit prefix.
		if v.Kind() != reflect.String && n.ShortTag() == "!!int" && n.Style == 0 && zeroPadded.MatchString(n.Value) {
			d.fail(path, n, "%q has a leading zero, which YAML reads as octal; write it without the zero, or use 0o for octal", n.Value)
			return
		}
		tmp := reflect.New(v.Type())
		if err := n.Decode(tmp.Interface()); err != nil {
			d.fail(path, n, "cannot use %q as %s", n.Value, typeName(v.Type()))
			return
		}
		v.Set(tmp.Elem())

	default:
		panic(fmt.Sprintf("config: field %s has type %s, which the decoder does not support", path, v.Type()))
	}
}

// tagFits reports whether a scalar with the given resolved YAML tag may be
// stored in a field of kind k. Strings accept any scalar as its literal text.
func tagFits(tag string, k reflect.Kind) bool {
	switch k {
	case reflect.Int, reflect.Int64, reflect.Uint32, reflect.Uint64:
		return tag == "!!int"
	case reflect.Float64:
		return tag == "!!int" || tag == "!!float"
	case reflect.Bool:
		return tag == "!!bool"
	}
	return true
}

// yamlFields maps each yaml tag name of t's fields to the field index.
func yamlFields(t reflect.Type) map[string]int {
	fields := make(map[string]int, t.NumField())
	for i := range t.NumField() {
		name, _, _ := strings.Cut(t.Field(i).Tag.Get("yaml"), ",")
		if name == "" || name == "-" {
			panic(fmt.Sprintf("config: field %s.%s has no yaml name", t.Name(), t.Field(i).Name))
		}
		fields[name] = i
	}
	return fields
}

func joinPath(parent, name string) string {
	if parent == "" {
		return name
	}
	return parent + "." + name
}

func typeName(t reflect.Type) string {
	switch t.Kind() {
	case reflect.String:
		return "a string"
	case reflect.Bool:
		return "true or false"
	case reflect.Uint32, reflect.Uint64:
		return "a non-negative integer"
	case reflect.Int, reflect.Int64:
		return "an integer"
	case reflect.Float64:
		return "a number"
	}
	return t.String()
}

// prefixErrors attaches path to errors returned by a custom unmarshaler.
// FieldErrors from nested decoders already carry a full path.
func prefixErrors(path string, n *yaml.Node, err error) []error {
	var out []error
	for _, e := range flatten(err) {
		var fe *FieldError
		if errors.As(e, &fe) {
			out = append(out, fe)
			continue
		}
		out = append(out, &FieldError{Field: path, Line: n.Line, Msg: e.Error()})
	}
	return out
}

func flatten(err error) []error {
	if j, ok := err.(interface{ Unwrap() []error }); ok {
		var out []error
		for _, e := range j.Unwrap() {
			out = append(out, flatten(e)...)
		}
		return out
	}
	return []error{err}
}
