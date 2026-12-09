package config

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"os"
	"reflect"

	"gopkg.in/yaml.v3"
)

// Load reads and validates the configuration in the file at path.
func Load(path string) (*Config, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read config: %w", err)
	}
	return Parse(data)
}

// Parse decodes and validates one YAML configuration document. Experiment,
// mode, seed and workload.kind are required. On failure the error joins every
// problem found; each is a *FieldError or an *UnknownFieldError naming the
// field.
func Parse(data []byte) (*Config, error) {
	root, err := parseDocument(data)
	if err != nil {
		return nil, err
	}

	cfg := Default()
	d := &decoder{lines: map[string]int{}}
	d.decode(root, reflect.ValueOf(&cfg).Elem(), "")
	errs := d.errs
	// These decide what a run is, so a default would hide a mistake.
	for _, field := range []string{"experiment", "mode", "seed", "workload.kind"} {
		if _, ok := d.lines[field]; !ok {
			errs = append(errs, &FieldError{Field: field, Msg: "is required"})
		}
	}
	if len(errs) > 0 {
		return nil, errors.Join(errs...)
	}

	if line, ok := d.lines["workload.synthetic"]; ok && cfg.Workload.Kind != "synthetic" {
		errs = append(errs, &FieldError{Field: "workload.synthetic", Line: line,
			Msg: `only applies when workload.kind is "synthetic"`})
	}
	if line, ok := d.lines["workload.conversations"]; ok && cfg.Workload.Kind != "conversations" {
		errs = append(errs, &FieldError{Field: "workload.conversations", Line: line,
			Msg: `only applies when workload.kind is "conversations"`})
	}
	if line, ok := d.lines["workload.mutations"]; ok && cfg.Workload.Kind != "mutations" {
		errs = append(errs, &FieldError{Field: "workload.mutations", Line: line,
			Msg: `only applies when workload.kind is "mutations"`})
	}
	if line, ok := d.lines["network"]; ok && cfg.Mode == ModeLive {
		errs = append(errs, &FieldError{Field: "network", Line: line,
			Msg: `only applies to mode "des"; live runs use the real network`})
	}
	if err := cfg.Validate(); err != nil {
		for _, e := range flatten(err) {
			var fe *FieldError
			if errors.As(e, &fe) && fe.Line == 0 {
				fe.Line = d.lines[fe.Field]
			}
			errs = append(errs, e)
		}
	}
	if len(errs) > 0 {
		return nil, errors.Join(errs...)
	}
	return &cfg, nil
}

// parseDocument returns the top-level mapping of the single YAML document in
// data.
func parseDocument(data []byte) (*yaml.Node, error) {
	dec := yaml.NewDecoder(bytes.NewReader(data))
	var doc yaml.Node
	if err := dec.Decode(&doc); err != nil {
		if errors.Is(err, io.EOF) {
			return nil, errors.New("config is empty")
		}
		return nil, fmt.Errorf("config is not valid YAML: %w", err)
	}
	var next yaml.Node
	if err := dec.Decode(&next); !errors.Is(err, io.EOF) {
		return nil, errors.New("config must be a single YAML document")
	}
	if len(doc.Content) != 1 || doc.Content[0].Kind != yaml.MappingNode {
		return nil, &FieldError{Field: "(top level)", Line: doc.Line, Msg: "must be a mapping of fields"}
	}
	return doc.Content[0], nil
}
