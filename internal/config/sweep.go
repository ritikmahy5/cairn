package config

import (
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strconv"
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

// MarshalYAML writes the sweep back as a mapping from field path to values,
// the form UnmarshalYAML reads, so a resolved configuration can be loaded
// again.
func (s Sweep) MarshalYAML() (any, error) {
	m := &yaml.Node{Kind: yaml.MappingNode}
	for _, axis := range s {
		values := &yaml.Node{Kind: yaml.SequenceNode, Style: yaml.FlowStyle}
		for i := range axis.Values {
			v := axis.Values[i]
			values.Content = append(values.Content, &v)
		}
		m.Content = append(m.Content, &yaml.Node{Kind: yaml.ScalarNode, Value: axis.Field}, values)
	}
	return m, nil
}

func sweepField(path string) string { return "sweep[" + path + "]" }

// maxSweepPoints bounds the number of runs one configuration may expand to.
// Run ids rely on it: a point's position has at most five digits, so it
// cannot be confused with the six-digit configuration tag after it.
const maxSweepPoints = 10_000

// Expand returns one configuration per point of the sweep's Cartesian
// product, each with its sweep removed; the first axis varies slowest.
// Without a sweep it returns a copy of c. It does not validate the points.
func (c *Config) Expand() ([]Config, error) {
	points, _, err := c.expand()
	return points, err
}

// expand also returns a label such as "index.segment_len=4, seed=2" for each
// point.
func (c *Config) expand() ([]Config, []string, error) {
	if len(c.Sweep) == 0 {
		return []Config{*c}, []string{""}, nil
	}
	total := 1
	for _, axis := range c.Sweep {
		total *= len(axis.Values)
		if total > maxSweepPoints {
			return nil, nil, &FieldError{Field: "sweep", Line: c.Sweep[0].Line,
				Msg: fmt.Sprintf("expands to more than %d runs", maxSweepPoints)}
		}
	}
	points := make([]Config, 0, total)
	labels := make([]string, 0, total)
	idx := make([]int, len(c.Sweep))
	for {
		point := c.detached()
		point.Sweep = nil
		coords := make([]string, len(c.Sweep))
		for i, axis := range c.Sweep {
			value := &axis.Values[idx[i]]
			if err := point.set(axis.Field, value, fmt.Sprintf("%s[%d]", sweepField(axis.Field), idx[i])); err != nil {
				return nil, nil, err
			}
			coords[i] = axis.Field + "=" + value.Value
		}
		points = append(points, point)
		labels = append(labels, strings.Join(coords, ", "))

		// Advance the last axis first, carrying into earlier ones.
		k := len(idx) - 1
		for ; k >= 0; k-- {
			if idx[k]++; idx[k] < len(c.Sweep[k].Values) {
				break
			}
			idx[k] = 0
		}
		if k < 0 {
			return points, labels, nil
		}
	}
}

// validateSweepAxes checks that every axis names a field that can vary in
// this mode and that every value has the field's type.
func (c *Config) validateSweepAxes() []error {
	var errs []error
	for _, axis := range c.Sweep {
		field := sweepField(axis.Field)
		switch {
		case axis.Field == "experiment" || axis.Field == "mode" || axis.Field == "sweep":
			errs = append(errs, &FieldError{Field: field, Line: axis.Line, Msg: "cannot be swept: it defines the run itself"})
			continue
		case strings.HasPrefix(axis.Field, "network.") && c.Mode != ModeDES:
			errs = append(errs, &FieldError{Field: field, Line: axis.Line,
				Msg: `only applies to mode "des"; live runs use the real network`})
			continue
		}
		if _, err := scalarField(reflect.ValueOf(c).Elem(), axis.Field); err != nil {
			errs = append(errs, &FieldError{Field: field, Line: axis.Line, Msg: err.Error()})
			continue
		}
		for i := range axis.Values {
			probe := c.detached()
			if err := probe.set(axis.Field, &axis.Values[i], fmt.Sprintf("%s[%d]", field, i)); err != nil {
				errs = append(errs, flatten(err)...)
			}
		}
	}
	return errs
}

// validatePoints validates every run the configuration expands to. A problem
// shared by every point is reported once, as for an unswept configuration;
// a problem only some points have names the first such point.
func (c *Config) validatePoints() []error {
	points, labels, err := c.expand()
	if err != nil {
		return flatten(err)
	}
	type problem struct {
		err   *FieldError
		count int
		first string
	}
	var order []string
	seen := map[string]*problem{}
	for i := range points {
		for _, e := range points[i].validateFields() {
			var fe *FieldError
			if !errors.As(e, &fe) {
				panic(fmt.Sprintf("config: validateFields returned %T, want *FieldError", e))
			}
			key := fe.Field + "\x00" + fe.Msg
			if p, ok := seen[key]; ok {
				p.count++
				continue
			}
			seen[key] = &problem{err: fe, count: 1, first: labels[i]}
			order = append(order, key)
		}
	}
	errs := make([]error, 0, len(order))
	for _, key := range order {
		p := seen[key]
		if p.count == len(points) {
			errs = append(errs, p.err)
			continue
		}
		line := p.err.Line
		for _, axis := range c.Sweep {
			if axis.Field == p.err.Field {
				line = axis.Line
			}
		}
		errs = append(errs, &FieldError{Field: p.err.Field, Line: line,
			Msg: fmt.Sprintf("%s (in %d of %d sweep points, first at %s)", p.err.Msg, p.count, len(points), p.first)})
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
	for _, part := range strings.Split(path, ".") {
		// A part may index a list: faults[0].
		name, elem := part, -1
		if open := strings.IndexByte(part, '['); open > 0 && strings.HasSuffix(part, "]") {
			n, err := strconv.Atoi(part[open+1 : len(part)-1])
			if err != nil || n < 0 {
				return reflect.Value{}, fmt.Errorf("%q has a bad list index", path)
			}
			name, elem = part[:open], n
		}
		if v.Kind() != reflect.Struct {
			return reflect.Value{}, fmt.Errorf("%q is not a field path", path)
		}
		idx, ok := yamlFields(v.Type())[name]
		if !ok {
			return reflect.Value{}, fmt.Errorf("%q does not name a field", path)
		}
		v = v.Field(idx)
		if elem >= 0 {
			if v.Kind() != reflect.Slice || elem >= v.Len() {
				return reflect.Value{}, fmt.Errorf("%q indexes past the end of %s", path, name)
			}
			v = v.Index(elem)
		}
	}
	switch v.Kind() {
	case reflect.String, reflect.Bool, reflect.Int, reflect.Int64, reflect.Uint32, reflect.Uint64, reflect.Float64:
		return v, nil
	}
	return reflect.Value{}, fmt.Errorf("%q is not a single-valued field", path)
}

// detached returns a copy of c that shares no list with it, so setting a
// swept field (which may be inside the fault list) on the copy cannot
// change c or another copy.
func (c *Config) detached() Config {
	d := *c
	d.Faults = slices.Clone(c.Faults)
	for i := range d.Faults {
		d.Faults[i].Workers = slices.Clone(c.Faults[i].Workers)
	}
	return d
}

// Point returns point n (1-based) of c's sweep, or c itself if n is 0 and
// c has no sweep. A configuration with a sweep describes several runs and
// its base values none of them, so a component configured from one must be
// told which point it serves.
func (c *Config) Point(n int) (*Config, error) {
	points, err := c.Expand()
	if err != nil {
		return nil, err
	}
	switch {
	case n == 0 && len(c.Sweep) == 0:
		return c, nil
	case n == 0:
		return nil, fmt.Errorf("the configuration has a sweep of %d points and no point was chosen", len(points))
	case n < 1 || n > len(points):
		return nil, fmt.Errorf("point %d, the configuration has %d points", n, len(points))
	}
	return &points[n-1], nil
}
