package config

import (
	"errors"
	"fmt"
	"os"
	"reflect"
	"slices"
	"strings"
	"testing"
)

const fixtures = "../../testdata/"

// base is a minimal valid document that tests extend.
const base = "experiment: test\nmode: des\nseed: 1\nworkload:\n  kind: synthetic\n"

func mustParse(t *testing.T, doc string) *Config {
	t.Helper()
	cfg, err := Parse([]byte(doc))
	if err != nil {
		t.Fatalf("Parse failed:\n%v\ndocument:\n%s", err, doc)
	}
	return cfg
}

// parseErrors returns every individual error Parse reported.
func parseErrors(t *testing.T, doc string) []error {
	t.Helper()
	_, err := Parse([]byte(doc))
	if err == nil {
		t.Fatalf("Parse accepted an invalid document:\n%s", doc)
	}
	return flatten(err)
}

// fieldError returns the *FieldError for field, failing the test if Parse
// did not report one.
func fieldError(t *testing.T, doc, field string) *FieldError {
	t.Helper()
	errs := parseErrors(t, doc)
	for _, e := range errs {
		var fe *FieldError
		if errors.As(e, &fe) && fe.Field == field {
			return fe
		}
	}
	t.Fatalf("no error for field %q; got:\n%v\ndocument:\n%s", field, errors.Join(errs...), doc)
	return nil
}

func TestMinimalConfigTakesDefaults(t *testing.T) {
	cfg, err := Load(fixtures + "synthetic_config_minimal.yaml")
	if err != nil {
		t.Fatal(err)
	}
	want := Default()
	want.Experiment, want.Mode, want.Seed, want.Workload.Kind = "config-minimal", ModeDES, 1, "synthetic"
	if !reflect.DeepEqual(*cfg, want) {
		t.Fatalf("got  %+v\nwant %+v", *cfg, want)
	}
}

func TestFullConfigSetsEveryField(t *testing.T) {
	cfg, err := Load(fixtures + "synthetic_config_full.yaml")
	if err != nil {
		t.Fatal(err)
	}
	// Every field in the fixture differs from its default, so comparing with
	// Default field by field shows that each one was read.
	assertAllDiffer(t, "", reflect.ValueOf(*cfg), reflect.ValueOf(Default()))
	if cfg.Namespace.TenantSalt != "tenant-7" || cfg.Index.SegmentLen != 64 || cfg.Router.Policy != "full_replica" ||
		cfg.Workload.Synthetic.Arrival.Process != "mmpp" || cfg.Workload.Synthetic.Conversations.MeanTurns != 4 {
		t.Fatalf("unexpected values: %+v", cfg)
	}
	if len(cfg.Sweep) != 2 || cfg.Sweep[0].Field != "index.segment_len" || cfg.Sweep[1].Field != "seed" ||
		len(cfg.Sweep[0].Values) != 5 {
		t.Fatalf("sweep axes not read in document order: %+v", cfg.Sweep)
	}
}

func assertAllDiffer(t *testing.T, path string, got, def reflect.Value) {
	t.Helper()
	if got.Kind() == reflect.Struct {
		for i := range got.NumField() {
			name := strings.Split(got.Type().Field(i).Tag.Get("yaml"), ",")[0]
			switch joinPath(path, name) {
			case "faults", "sweep": // empty by default and checked separately
				continue
			case "fleet.cost_model.kind", "fleet.cost_model.provenance", "network.latency.dist":
				continue // the default is the only value valid without other changes
			case "workload.path":
				continue // must stay empty for the synthetic workload the fixture uses
			case "workload.mutations":
				continue // only valid for the load generator; see TestLoadGeneratorConfig
			case "workload.conversations":
				continue // only valid for its own kind; see TestConversationsConfig
			case "router.lookup.batch_by_shard":
				continue // not valid with the fixture's policy; see TestBatchByShard
			}
			assertAllDiffer(t, joinPath(path, name), got.Field(i), def.Field(i))
		}
		return
	}
	if reflect.DeepEqual(got.Interface(), def.Interface()) {
		t.Errorf("%s still has its default value %v; the fixture should set it", path, got.Interface())
	}
}

func TestUnknownFieldsAreReportedWithPathAndLine(t *testing.T) {
	_, err := Load(fixtures + "synthetic_config_unknown_field.yaml")
	var unknown *UnknownFieldError
	if !errors.As(err, &unknown) {
		t.Fatalf("want an UnknownFieldError, got %v", err)
	}
	if unknown.Field != "fleet.wrokers" || unknown.Line != 6 {
		t.Fatalf("got field %q line %d, want fleet.wrokers line 6", unknown.Field, unknown.Line)
	}
	if !strings.Contains(err.Error(), "fleet.wrokers") {
		t.Fatalf("message %q does not name the field", err)
	}

	errs := parseErrors(t, base+"colour: blue\nindex:\n  batch:\n    max_mutation: 5\n")
	var fields []string
	for _, e := range errs {
		if errors.As(e, &unknown) {
			fields = append(fields, unknown.Field)
		}
	}
	if want := []string{"colour", "index.batch.max_mutation"}; !reflect.DeepEqual(fields, want) {
		t.Fatalf("unknown fields %v, want %v (all of them, in document order)", fields, want)
	}
}

func TestDuplicateKeysAreRejected(t *testing.T) {
	fe := fieldError(t, base+"index:\n  shards: 2\n  shards: 4\n", "index.shards")
	if fe.Msg != "duplicate key" || fe.Line != 8 {
		t.Fatalf("got %v, want a duplicate-key error on line 8", fe)
	}
	_ = fieldError(t, base+"sweep:\n  seed: [1]\n  seed: [2]\n", "sweep[seed]")
}

func TestWrongTypesNameTheField(t *testing.T) {
	for doc, field := range map[string]string{
		base + "fleet:\n  workers: many\n":          "fleet.workers",
		base + "fleet: 3\n":                         "fleet",
		base + "duration_s: [1, 2]\n":               "duration_s",
		base + "namespace:\n  block_size: 1.5\n":    "namespace.block_size",
		base + "namespace:\n  block_size: \"16\"\n": "namespace.block_size",
		base + "fleet:\n  workers: 1e3\n":           "fleet.workers",
		"experiment: test\nmode: des\nseed: 2.0\n":  "seed",
		base + "namespace:\n  block_size: -16\n":    "namespace.block_size",
		base + "namespace:\n  lora_id:\n":           "namespace.lora_id",
		base + "faults: {kind: crash}\n":            "faults",
		base + "sweep: [index.segment_len]\n":       "sweep",
		"experiment: test\nmode: des\nseed: -1\n":   "seed",
	} {
		fe := fieldError(t, doc, field)
		if fe.Line == 0 {
			t.Errorf("%s: error has no line: %v", field, fe)
		}
	}
}

func TestStringFieldsKeepTheirLiteralText(t *testing.T) {
	cfg := mustParse(t, base+"namespace:\n  model_revision: 1e10\n  lora_id: 0x10\n")
	if cfg.Namespace.ModelRevision != "1e10" || cfg.Namespace.LoRAID != "0x10" {
		t.Fatalf("got revision %q, lora %q; want the literal text", cfg.Namespace.ModelRevision, cfg.Namespace.LoRAID)
	}
}

func TestRequiredFields(t *testing.T) {
	errs := parseErrors(t, "duration_s: 10\n")
	var missing []string
	for _, e := range errs {
		var fe *FieldError
		if errors.As(e, &fe) && fe.Msg == "is required" {
			missing = append(missing, fe.Field)
		}
	}
	if want := []string{"experiment", "mode", "seed", "workload.kind"}; !reflect.DeepEqual(missing, want) {
		t.Fatalf("missing %v, want %v", missing, want)
	}
}

func TestDocumentShape(t *testing.T) {
	for name, doc := range map[string]string{
		"empty":          "",
		"comments only":  "# nothing here\n",
		"two documents":  base + "---\n" + base,
		"top-level list": "- experiment: test\n",
		"bad syntax":     "experiment: [unclosed\n",
	} {
		if _, err := Parse([]byte(doc)); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
}

func TestValidationRules(t *testing.T) {
	for _, tc := range []struct{ doc, field string }{
		{"experiment: Bad_Name\nmode: des\nseed: 1\nworkload:\n  kind: synthetic\n", "experiment"},
		{"experiment: test\nmode: sim\nseed: 1\nworkload:\n  kind: synthetic\n", "mode"},
		{base + "duration_s: 0\n", "duration_s"},
		{base + "duration_s: .nan\n", "duration_s"},
		{base + "warmup_s: 600\n", "warmup_s"},
		{base + "fleet:\n  workers: 0\n", "fleet.workers"},
		{base + "fleet:\n  capacity_blocks: 0\n", "fleet.capacity_blocks"},
		{base + "fleet:\n  max_concurrency: 0\n", "fleet.max_concurrency"},
		{base + "fleet:\n  cost_model:\n    kind: quadratic\n", "fleet.cost_model.kind"},
		{base + "fleet:\n  cost_model:\n    b_us_per_tok: -1\n", "fleet.cost_model.b_us_per_tok"},
		{base + "fleet:\n  cost_model:\n    provenance: measured\n", "fleet.cost_model.provenance"},
		{base + "fleet:\n  cost_model:\n    provenance: \"calibrated:\"\n", "fleet.cost_model.provenance"},
		{base + "namespace:\n  model_id: \"\"\n", "namespace.model_id"},
		{base + "namespace:\n  block_size: 0\n", "namespace.block_size"},
		{"experiment: test\nmode: des\nseed: 1\nworkload:\n  kind: replay\n", "workload.kind"},
		{"experiment: test\nmode: des\nseed: 1\nworkload:\n  kind: mooncake\n", "workload.path"},
		{base + "  path: traces/x.jsonl\n", "workload.path"},
		{base + "  time_scale: 0\n", "workload.time_scale"},
		{base + "index:\n  shards: 0\n", "index.shards"},
		{base + "index:\n  replicas: 0\n", "index.replicas"},
		{base + "index:\n  hot_shards: [1]\n", "index.hot_replicas"},
		{base + "index:\n  hot_replicas: 4\n", "index.hot_shards"},
		{base + "index:\n  shards: 4\n  hot_shards: [4]\n  hot_replicas: 4\n", "index.hot_shards[0]"},
		{base + "index:\n  shards: 4\n  hot_shards: [1, 1]\n  hot_replicas: 4\n", "index.hot_shards[1]"},
		{base + "index:\n  segment_len: 0\n", "index.segment_len"},
		{base + "index:\n  vnodes_per_node: 0\n", "index.vnodes_per_node"},
		{base + "index:\n  batch:\n    max_mutations: 0\n", "index.batch.max_mutations"},
		{base + "index:\n  batch:\n    max_delay_ms: -1\n", "index.batch.max_delay_ms"},
		{base + "index:\n  replay_buffer_batches: 0\n", "index.replay_buffer_batches"},
		{base + "index:\n  anti_entropy_interval_s: -1\n", "index.anti_entropy_interval_s"},
		{base + "router:\n  replicas: 0\n", "router.replicas"},
		{base + "router:\n  policy: smart\n", "router.policy"},
		{base + "router:\n  lookup:\n    replica_choice: random\n", "router.lookup.replica_choice"},
		{base + "router:\n  full_replica_threads: 4\n", "router.full_replica_threads"},
		{base + "router:\n  lookup:\n    cache_ttl_ms: 100\n", "router.lookup.cache_entries"},
		{base + "router:\n  lookup:\n    cache_entries: 10\n", "router.lookup.cache_entries"},
		{base + "router:\n  lookup:\n    cache_ttl_ms: -1\n", "router.lookup.cache_ttl_ms"},
		{base + "router:\n  policy: least_loaded\n  lookup:\n    batch_by_shard: true\n", "router.lookup.batch_by_shard"},
		{base + "router:\n  policy: full_replica\n  lookup:\n    batch_by_shard: true\n", "router.lookup.batch_by_shard"},
		{base + "router:\n  policy: shared_store\n", "router.policy"},
		{base + "router:\n  score:\n    alpha: -1\n", "router.score.alpha"},
		{base + "router:\n  score:\n    epsilon: -0.1\n", "router.score.epsilon"},
		{base + "router:\n  lookup:\n    parallelism: 0\n", "router.lookup.parallelism"},
		{base + "router:\n  lookup:\n    hedge_after_quantile: 0\n", "router.lookup.hedge_after_quantile"},
		{base + "router:\n  lookup:\n    hedge_after_quantile: 1.5\n", "router.lookup.hedge_after_quantile"},
		{base + "network:\n  latency:\n    dist: pareto\n", "network.latency.dist"},
		{base + "network:\n  latency:\n    median_us: 0\n", "network.latency.median_us"},
		{base + "network:\n  latency:\n    p99_us: 100\n", "network.latency.p99_us"},
		{base + "network:\n  latency:\n    dist: constant\n", "network.latency.p99_us"},
		{base + "network:\n  loss: 1\n", "network.loss"},
		{base + "network:\n  duplicate: -0.1\n", "network.duplicate"},
		{base + "network:\n  reorder: 2\n", "network.reorder"},
		{base + "faults:\n  - {kind: meteor}\n", "faults[0].kind"},
		{base + "membership:\n  lease_ttl_ms: 0\n", "membership.lease_ttl_ms"},
		{base + "membership:\n  renew_ms: 5000\n", "membership.renew_ms"},
		{base + "membership:\n  grace_ms: -1\n", "membership.grace_ms"},
		{base + "index:\n  retransmit_ms: 0\n", "index.retransmit_ms"},
		{base + "index:\n  retransmit_max_ms: 10\n", "index.retransmit_max_ms"},
		{base + "index:\n  retransmit_max_ms: -1\n", "index.retransmit_max_ms"},
		{base + "index:\n  reorder_window: 0\n", "index.reorder_window"},
		{base + "index:\n  replay_retry_ms: -1\n", "index.replay_retry_ms"},
		{base + "index:\n  tombstone_grace_s: 0\n", "index.tombstone_grace_s"},
		{base + "router:\n  load_sample_ms: 0\n", "router.load_sample_ms"},
		{base + "router:\n  lookup:\n    timeout_ms: 0\n", "router.lookup.timeout_ms"},
		{base + "  synthetic:\n    arrival: {process: bursty}\n", "workload.synthetic.arrival.process"},
		{base + "  synthetic:\n    arrival: {rate_per_s: 0}\n", "workload.synthetic.arrival.rate_per_s"},
		{base + "  synthetic:\n    arrival: {process: mmpp, mean_high_s: 0}\n", "workload.synthetic.arrival.mean_high_s"},
		{base + "  synthetic:\n    system_prompts: {count: 0}\n", "workload.synthetic.system_prompts.count"},
		{base + "  synthetic:\n    documents: {probability: 1.5}\n", "workload.synthetic.documents.probability"},
		{base + "  synthetic:\n    conversations: {mean_turns: 0.5}\n", "workload.synthetic.conversations.mean_turns"},
		{base + "  synthetic:\n    conversations: {user_tokens_min: 10, user_tokens_max: 5}\n", "workload.synthetic.conversations.user_tokens_max"},
		{"experiment: test\nmode: des\nseed: 1\nworkload:\n  kind: mooncake\n  path: t.jsonl\n  synthetic:\n    arrival: {rate_per_s: 3}\n", "workload.synthetic"},
	} {
		fe := fieldError(t, tc.doc, tc.field)
		if fe.Line == 0 && strings.Contains(tc.doc, tc.field[strings.LastIndex(tc.field, ".")+1:]+":") {
			t.Errorf("%s: written in the document but the error has no line: %v", tc.field, fe)
		}
	}
}

func TestConstantLatencyAllowsZero(t *testing.T) {
	cfg := mustParse(t, base+"network:\n  latency: {dist: constant, median_us: 0, p99_us: 0}\n")
	if cfg.Network.Latency.MedianUs != 0 {
		t.Fatalf("got %+v", cfg.Network.Latency)
	}
}

func TestModeSpecificSettings(t *testing.T) {
	live := "experiment: test\nmode: live\nseed: 1\nworkload:\n  kind: synthetic\n"
	mustParse(t, live)
	mustParse(t, live+"router:\n  policy: shared_store\n")
	_ = fieldError(t, live+"network:\n  loss: 0.1\n", "network")
	_ = fieldError(t, live+"router:\n  policy: oracle\n", "router.policy")
	mustParse(t, base+"router:\n  policy: oracle\n")
}

func TestSweepValidation(t *testing.T) {
	cfg := mustParse(t, base+"sweep:\n  index.segment_len: [1, 16]\n  network.loss: [0, 0.1]\n  seed: [7]\n")
	if len(cfg.Sweep) != 3 || cfg.Sweep[1].Field != "network.loss" {
		t.Fatalf("got %+v", cfg.Sweep)
	}
	for _, tc := range []struct{ doc, field string }{
		{base + "sweep:\n  index.segment_length: [1]\n", "sweep[index.segment_length]"},
		{base + "sweep:\n  index: [1]\n", "sweep[index]"},
		{base + "sweep:\n  index.segment_len: 16\n", "sweep[index.segment_len]"},
		{base + "sweep:\n  index.segment_len: []\n", "sweep[index.segment_len]"},
		{base + "sweep:\n  experiment: [a, b]\n", "sweep[experiment]"},
		{base + "sweep:\n  index.segment_len: [16, many]\n", "sweep[index.segment_len][1]"},
		{base + "sweep:\n  network.loss: [0, .nan]\n", "network.loss"},
		{"experiment: test\nmode: live\nseed: 1\nworkload:\n  kind: synthetic\nsweep:\n  network.loss: [5]\n",
			"sweep[network.loss]"},
	} {
		fe := fieldError(t, tc.doc, tc.field)
		if fe.Line == 0 {
			t.Errorf("%s: error has no line: %v", tc.field, fe)
		}
	}
}

// A swept value that is invalid at some points is reported under the field it
// breaks, with the first failing point.
func TestSweepValueErrorsNameFieldAndPoint(t *testing.T) {
	fe := fieldError(t, base+"sweep:\n  index.segment_len: [16, 0]\n", "index.segment_len")
	if fe.Line != 7 || !strings.Contains(fe.Msg, "in 1 of 2 sweep points, first at index.segment_len=0") {
		t.Fatalf("got %v", fe)
	}
	fe = fieldError(t, base+"sweep:\n  router.policy: [cairn, shared_store]\n", "router.policy")
	if !strings.Contains(fe.Msg, "first at router.policy=shared_store") {
		t.Fatalf("got %v", fe)
	}
}

// Every point of the Cartesian product is validated, not each value against
// the unswept configuration.
func TestSweepIsValidatedPointByPoint(t *testing.T) {
	fe := fieldError(t, base+"sweep:\n  warmup_s: [100, 500]\n  duration_s: [200, 1000]\n", "warmup_s")
	if !strings.Contains(fe.Msg, "in 1 of 4 sweep points, first at warmup_s=500, duration_s=200") {
		t.Fatalf("got %v", fe)
	}
	mustParse(t, base+"sweep:\n  warmup_s: [700]\n  duration_s: [1000]\n")
	mustParse(t, base+"sweep:\n  workload.kind: [mooncake]\n  workload.path: [traces/a.jsonl]\n")
}

// A problem in the unswept part of a configuration is reported once, at its
// own field and line, however many points the sweep has.
func TestBaseErrorsAreNotRepeatedPerSweepPoint(t *testing.T) {
	errs := parseErrors(t, base+"fleet:\n  workers: 0\nsweep:\n  seed: [1, 2, 3]\n  index.segment_len: [4, 8]\n")
	if len(errs) != 1 {
		t.Fatalf("got %d errors, want 1:\n%v", len(errs), errors.Join(errs...))
	}
	var fe *FieldError
	if !errors.As(errs[0], &fe) || fe.Field != "fleet.workers" || fe.Line != 7 || strings.Contains(fe.Msg, "sweep") {
		t.Fatalf("got %v", errs[0])
	}
}

func TestExpandVisitsEveryPointInOrder(t *testing.T) {
	cfg := mustParse(t, base+"sweep:\n  index.segment_len: [1, 4]\n  router.policy: [random, cairn]\n")
	points, err := cfg.Expand()
	if err != nil {
		t.Fatal(err)
	}
	var got []string
	for _, p := range points {
		if p.Sweep != nil {
			t.Fatal("expanded point still has a sweep")
		}
		got = append(got, fmt.Sprintf("%d/%s", p.Index.SegmentLen, p.Router.Policy))
	}
	if want := []string{"1/random", "1/cairn", "4/random", "4/cairn"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("points %v, want %v", got, want)
	}
	if cfg.Index.SegmentLen != 16 || cfg.Router.Policy != "cairn" || len(cfg.Sweep) != 2 {
		t.Fatalf("Expand modified the original: %+v", cfg)
	}
	single, err := mustParse(t, base).Expand()
	if err != nil || len(single) != 1 {
		t.Fatalf("unswept config expanded to %d points, err %v", len(single), err)
	}
}

func TestSweepSizeIsBounded(t *testing.T) {
	values := "[0, 1, 2, 3, 4, 5, 6, 7, 8, 9]"
	doc := base + "sweep:\n  seed: " + values + "\n  fleet.workers: [1, 2, 3, 4, 5, 6, 7, 8, 9, 10]\n" +
		"  index.shards: [1, 2, 3, 4, 5, 6, 7, 8, 9, 10]\n  index.replicas: [1, 2, 3, 4, 5, 6, 7, 8, 9, 10]\n" +
		"  index.segment_len: [1, 2]\n"
	fe := fieldError(t, doc, "sweep")
	if !strings.Contains(fe.Msg, "more than 10000 runs") {
		t.Fatalf("got %v", fe)
	}
}

func TestLeadingZeroIntegersAreRejected(t *testing.T) {
	_ = fieldError(t, "experiment: test\nmode: des\nseed: 0042\nworkload:\n  kind: synthetic\n", "seed")
	_ = fieldError(t, base+"fleet:\n  workers: 010\n", "fleet.workers")
	_ = fieldError(t, base+"duration_s: 0600\n", "duration_s")
	cfg := mustParse(t, "experiment: test\nmode: des\nseed: 0o52\nworkload:\n  kind: synthetic\nnamespace:\n  model_revision: 0042\n")
	if cfg.Seed != 42 || cfg.Namespace.ModelRevision != "0042" {
		t.Fatalf("seed %d, revision %q; want 42 and the literal \"0042\"", cfg.Seed, cfg.Namespace.ModelRevision)
	}
	mustParse(t, "experiment: test\nmode: des\nseed: 0\nworkload:\n  kind: synthetic\n")
}

func TestTimeValuesMustFitNanoseconds(t *testing.T) {
	for doc, field := range map[string]string{
		base + "duration_s: 1e12\n":                             "duration_s",
		base + "index:\n  anti_entropy_interval_s: 1e10\n":      "index.anti_entropy_interval_s",
		base + "network:\n  latency:\n    p99_us: .inf\n":       "network.latency.p99_us",
		base + "network:\n  latency:\n    p99_us: .nan\n":       "network.latency.p99_us",
		base + "fleet:\n  cost_model:\n    t_decode_ms: 1e13\n": "fleet.cost_model.t_decode_ms",
	} {
		if errs := parseErrors(t, doc); len(errs) != 1 {
			t.Errorf("%s: want exactly one error, got:\n%v", field, errors.Join(errs...))
		}
		_ = fieldError(t, doc, field)
	}
}

func FuzzParse(f *testing.F) {
	for _, name := range []string{
		"synthetic_config_minimal.yaml", "synthetic_config_full.yaml", "synthetic_config_unknown_field.yaml",
		"synthetic_config_conversations.yaml",
	} {
		data, err := os.ReadFile(fixtures + name)
		if err != nil {
			f.Fatal(err)
		}
		f.Add(data)
	}
	f.Add([]byte(base + "sweep:\n  seed: [1, *a]\n"))
	f.Add([]byte("a: &x {b: *x}\n"))
	f.Fuzz(func(t *testing.T, data []byte) {
		cfg, err := Parse(data)
		if err == nil {
			if verr := cfg.Validate(); verr != nil {
				t.Fatalf("Parse accepted a config that fails Validate: %v", verr)
			}
		}
	})
}

func TestMarshalRoundTrips(t *testing.T) {
	cfg, err := Load(fixtures + "synthetic_config_full.yaml")
	if err != nil {
		t.Fatal(err)
	}
	points, err := cfg.Expand()
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range append([]Config{*cfg}, points[0], points[len(points)-1]) {
		data, err := c.Marshal()
		if err != nil {
			t.Fatal(err)
		}
		back, err := Parse(data)
		if err != nil {
			t.Fatalf("resolved config does not parse: %v\n%s", err, data)
		}
		if !slices.Equal(sweepText(back.Sweep), sweepText(c.Sweep)) {
			t.Fatalf("sweep changed: %v vs %v", sweepText(back.Sweep), sweepText(c.Sweep))
		}
		a, b := *back, c
		a.Sweep, b.Sweep, a.Faults, b.Faults = nil, nil, nil, nil
		if !reflect.DeepEqual(a, b) || len(back.Faults) != len(c.Faults) {
			t.Fatalf("round trip changed the config:\n%s", data)
		}
	}
}

// A resolved config is stored with every run and loaded again to check the
// run, so it must parse whatever the mode and workload.
func TestMarshalOmitsSectionsTheRunDoesNotUse(t *testing.T) {
	base, err := Load(fixtures + "synthetic_config_full.yaml")
	if err != nil {
		t.Fatal(err)
	}
	live := *base
	live.Mode, live.Network, live.Sweep = ModeLive, Default().Network, nil
	trace := *base
	trace.Workload.Kind, trace.Workload.Path, trace.Workload.Synthetic, trace.Sweep = "mooncake", "trace.jsonl", Default().Workload.Synthetic, nil
	for name, c := range map[string]Config{"live": live, "mooncake": trace} {
		data, err := c.Marshal()
		if err != nil {
			t.Fatal(err)
		}
		back, err := Parse(data)
		if err != nil {
			t.Fatalf("%s: resolved config does not parse: %v\n%s", name, err, data)
		}
		a, b := *back, c
		a.Sweep, b.Sweep, a.Faults, b.Faults = nil, nil, nil, nil
		if !reflect.DeepEqual(a, b) {
			t.Fatalf("%s: round trip changed the config:\n%+v\nvs\n%+v", name, a, b)
		}
	}
}

// sweepText renders a sweep without the positions its values were read
// from.
func sweepText(s Sweep) []string {
	var out []string
	for _, a := range s {
		line := a.Field + "="
		for _, v := range a.Values {
			line += v.Value + ","
		}
		out = append(out, line)
	}
	return out
}

func TestLoadGeneratorConfig(t *testing.T) {
	cfg, err := Load(fixtures + "synthetic_config_mutations.yaml")
	if err != nil {
		t.Fatal(err)
	}
	if m := cfg.Workload.Mutations; m.RatePerWorker != 2500 || m.BlocksPerWorker != 4096 || m.ChainBlocks != 32 {
		t.Fatalf("mutations %+v", m)
	}
	data, err := cfg.Marshal()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := Parse(data); err != nil {
		t.Fatalf("resolved load-generator config does not parse: %v\n%s", err, data)
	}
	base := "experiment: x\nseed: 1\nworkload: {kind: %s%s}\nmode: %s\n"
	for name, c := range map[string]struct{ doc, field string }{
		"needs live mode":       {fmt.Sprintf(base, "mutations", "", "des"), "workload.kind"},
		"section for synthetic": {fmt.Sprintf(base, "synthetic", ", mutations: {rate_per_worker: 5}", "des"), "workload.mutations"},
		"chain over resident":   {fmt.Sprintf(base, "mutations", ", mutations: {blocks_per_worker: 8, chain_blocks: 16}", "live"), "workload.mutations.blocks_per_worker"},
		"zero rate":             {fmt.Sprintf(base, "mutations", ", mutations: {rate_per_worker: 0}", "live"), "workload.mutations.rate_per_worker"},
		"live lease not whole":  {fmt.Sprintf(base, "synthetic", "", "live") + "membership: {lease_ttl_ms: 2500}\n", "membership.lease_ttl_ms"},
	} {
		t.Run(name, func(t *testing.T) { _ = fieldError(t, c.doc, c.field) })
	}
}

func TestConversationsConfig(t *testing.T) {
	cfg, err := Load(fixtures + "synthetic_config_conversations.yaml")
	if err != nil {
		t.Fatal(err)
	}
	assertAllDiffer(t, "workload.conversations", reflect.ValueOf(cfg.Workload.Conversations),
		reflect.ValueOf(Default().Workload.Conversations))
	data, err := cfg.Marshal()
	if err != nil {
		t.Fatal(err)
	}
	back, err := Parse(data)
	if err != nil {
		t.Fatalf("resolved conversations config does not parse: %v\n%s", err, data)
	}
	if !reflect.DeepEqual(back.Workload, cfg.Workload) {
		t.Fatalf("round trip changed the workload:\n%s", data)
	}
	// A synthetic run's resolved config leaves the section out, or it
	// would not load again.
	syn := *cfg
	syn.Workload.Kind = "synthetic"
	if data, err = syn.Marshal(); err != nil {
		t.Fatal(err)
	}
	if _, err := Parse(data); err != nil {
		t.Fatalf("resolved synthetic config does not parse: %v\n%s", err, data)
	}

	base := "experiment: x\nseed: 1\nmode: des\nworkload:\n  kind: %s\n  conversations: {%s}\n"
	for name, c := range map[string]struct{ kind, set, field string }{
		"section for synthetic": {"synthetic", "rate_per_s: 3", "workload.conversations"},
		"zero rate":             {"conversations", "rate_per_s: 0", "workload.conversations.rate_per_s"},
		"no system prompts":     {"conversations", "system_prompts: {count: 0}", "workload.conversations.system_prompts.count"},
		"context range":         {"conversations", "context_tokens_min: 900, context_tokens_max: 800", "workload.conversations.context_tokens_max"},
		"fewer than one turn":   {"conversations", "mean_turns: 0.5", "workload.conversations.mean_turns"},
		"user range":            {"conversations", "user_tokens_min: 10, user_tokens_max: 5", "workload.conversations.user_tokens_max"},
		"output range":          {"conversations", "output_tokens_min: 10, output_tokens_max: 5", "workload.conversations.output_tokens_max"},
		"negative think time":   {"conversations", "think_time_s: -1", "workload.conversations.think_time_s"},
		"first turn too long":   {"conversations", "max_context_tokens: 9000", "workload.conversations.max_context_tokens"},
		"token range":           {"conversations", "token_min: 50, token_max: 10", "workload.conversations.token_max"},
	} {
		t.Run(name, func(t *testing.T) { _ = fieldError(t, fmt.Sprintf(base, c.kind, c.set), c.field) })
	}
	t.Run("longer than a worker's cache", func(t *testing.T) {
		doc := fmt.Sprintf(base, "conversations", "max_context_tokens: 20000") + "fleet: {capacity_blocks: 1000}\n"
		_ = fieldError(t, doc, "workload.conversations.max_context_tokens")
	})
}

func TestFaultsOfEveryKindAreRead(t *testing.T) {
	cfg, err := Load(fixtures + "synthetic_config_faults.yaml")
	if err != nil {
		t.Fatal(err)
	}
	if len(cfg.Faults) != len(FaultKinds()) {
		t.Fatalf("%d faults read, the fixture has one of each of %d kinds", len(cfg.Faults), len(FaultKinds()))
	}
	for i, k := range FaultKinds() {
		if cfg.Faults[i].Kind != k {
			t.Fatalf("fault %d is %q, want %q", i, cfg.Faults[i].Kind, k)
		}
	}
	if f := cfg.Faults[0]; f.From != "agents" || f.To != "replica-0-*" || f.Probability != 0.5 || f.UntilS != 90 {
		t.Fatalf("link_loss read as %+v", f)
	}
	if f := cfg.Faults[4]; f.Count != 2 || f.UntilS != 65 {
		t.Fatalf("worker_restart read as %+v", f)
	}
	data, err := cfg.Marshal()
	if err != nil {
		t.Fatal(err)
	}
	back, err := Parse(data)
	if err != nil || !reflect.DeepEqual(back.Faults, cfg.Faults) {
		t.Fatalf("faults did not survive a round trip: %v", err)
	}
}

func TestFaultValidation(t *testing.T) {
	base := "experiment: x\nseed: 1\nmode: %s\nduration_s: 100\nwarmup_s: 10\nfleet: {workers: 4}\nworkload: {kind: synthetic}\nfaults:\n  - %s\n"
	for name, c := range map[string]struct{ mode, fault, field string }{
		"unknown kind":     {"des", "{kind: meteor, at_s: 1}", "faults[0].kind"},
		"live mode":        {"live", "{kind: worker_crash, at_s: 1}", "faults[0].kind"},
		"after the run":    {"des", "{kind: worker_crash, at_s: 200}", "faults[0].at_s"},
		"never heals":      {"des", "{kind: partition, at_s: 5, from: agents, to: replicas}", "faults[0].until_s"},
		"heal on instant":  {"des", "{kind: cache_clear, at_s: 5, until_s: 6}", "faults[0].until_s"},
		"no link":          {"des", "{kind: link_loss, at_s: 5, until_s: 6, probability: 0.5}", "faults[0].from"},
		"bad probability":  {"des", "{kind: link_loss, at_s: 5, until_s: 6, from: agents, to: replicas, probability: 1.5}", "faults[0].probability"},
		"worker not there": {"des", "{kind: worker_crash, at_s: 5, workers: [9]}", "faults[0].workers"},
		"no node":          {"des", "{kind: replica_restart, at_s: 5, until_s: 6}", "faults[0].node"},
		"negative delay":   {"des", "{kind: link_delay, at_s: 5, until_s: 6, from: agents, to: replicas, delay_ms: -1}", "faults[0].delay_ms"},
		"no shards":        {"des", "{kind: reshard, at_s: 5}", "faults[0].shards"},
	} {
		t.Run(name, func(t *testing.T) { _ = fieldError(t, fmt.Sprintf(base, c.mode, c.fault), c.field) })
	}
}

func TestSweepCanVaryAFaultField(t *testing.T) {
	doc := "experiment: x\nseed: 1\nmode: des\nduration_s: 100\nwarmup_s: 10\nworkload: {kind: synthetic}\n" +
		"faults:\n  - {kind: link_delay, at_s: 0, until_s: 100, from: agents, to: replicas, delay_ms: 1}\n" +
		"sweep:\n  faults[0].delay_ms: [10, 100, 1000]\n"
	cfg := mustParse(t, doc)
	points, err := cfg.Expand()
	if err != nil {
		t.Fatal(err)
	}
	var got []float64
	for _, p := range points {
		got = append(got, p.Faults[0].DelayMs)
	}
	if !slices.Equal(got, []float64{10, 100, 1000}) || cfg.Faults[0].DelayMs != 1 {
		t.Fatalf("delays %v, base %v: points must not share their faults", got, cfg.Faults[0].DelayMs)
	}
	if _, err := Parse([]byte(strings.Replace(doc, "faults[0]", "faults[3]", 1))); err == nil {
		t.Fatal("a sweep past the end of the fault list was accepted")
	}
}

func TestPointOfASweep(t *testing.T) {
	cfg, err := Load("../../testdata/synthetic_config_full.yaml")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := cfg.Point(0); err == nil {
		t.Fatal("a sweep without a point was accepted")
	}
	p, err := cfg.Point(2)
	if err != nil || p.Index.SegmentLen != 1 || p.Seed != 2 || len(p.Sweep) != 0 {
		t.Fatalf("point 2: segment_len %d, seed %d, sweep %v, %v", p.Index.SegmentLen, p.Seed, p.Sweep, err)
	}
	if _, err := cfg.Point(26); err == nil {
		t.Fatal("point beyond the sweep accepted")
	}
	plain, err := Parse([]byte("experiment: smoke\nmode: des\nseed: 1\nworkload:\n  kind: synthetic\n"))
	if err != nil {
		t.Fatal(err)
	}
	if p, err := plain.Point(0); err != nil || p != plain {
		t.Fatalf("a configuration without a sweep: %v, %v", p, err)
	}
	// Without a sweep a configuration is its own only point, as for cairn-sim.
	if p, err := plain.Point(1); err != nil || p.Seed != 1 {
		t.Fatalf("point 1 of a configuration without a sweep: %v, %v", p, err)
	}
	if _, err := plain.Point(2); err == nil {
		t.Fatal("point 2 of a configuration without a sweep accepted")
	}
}

func TestHotShardsHaveTheirOwnReplicaCount(t *testing.T) {
	ix := Index{Shards: 4, Replicas: 2, HotShards: []int{1, 3}, HotReplicas: 5}
	for s, want := range []int{2, 5, 2, 5} {
		if got := ix.ReplicasOf(s); got != want {
			t.Errorf("shard %d has %d replicas, want %d", s, got, want)
		}
	}
	if got := (Index{Shards: 4, Replicas: 2}).ReplicasOf(1); got != 2 {
		t.Errorf("without hot shards shard 1 has %d replicas, want 2", got)
	}
}

// Unused hot-shard settings stay out of a resolved configuration, so the
// configurations (and run-id tags) of runs without them do not change.
func TestUnusedHotShardsAreLeftOutOfAResolvedConfig(t *testing.T) {
	cfg, err := Parse([]byte(base))
	if err != nil {
		t.Fatal(err)
	}
	out, err := cfg.Marshal()
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(out), "hot_") {
		t.Fatalf("resolved configuration mentions hot shards:\n%s", out)
	}
}

// Batching is read, kept in a resolved configuration when on and left out
// when off (so configurations without it, and their run ids, do not
// change), and can be swept like any other setting.
func TestBatchByShard(t *testing.T) {
	on, err := Parse([]byte(base + "router:\n  lookup:\n    batch_by_shard: true\n"))
	if err != nil {
		t.Fatal(err)
	}
	if !on.Router.Lookup.BatchByShard {
		t.Fatal("batch_by_shard: true was not read")
	}
	out, err := on.Marshal()
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(out), "batch_by_shard: true") {
		t.Fatalf("resolved configuration lost batch_by_shard:\n%s", out)
	}
	off, err := Parse([]byte(base))
	if err != nil {
		t.Fatal(err)
	}
	if out, err = off.Marshal(); err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(out), "batch_by_shard") {
		t.Fatalf("resolved configuration mentions batch_by_shard while it is off:\n%s", out)
	}
	swept, err := Parse([]byte(base + "sweep:\n  seed: [1, 2]\n  router.lookup.batch_by_shard: [false, true]\n"))
	if err != nil {
		t.Fatal(err)
	}
	points, err := swept.Expand()
	if err != nil {
		t.Fatal(err)
	}
	var got []bool
	for _, p := range points {
		got = append(got, p.Router.Lookup.BatchByShard)
	}
	// The last axis advances first, so off and on alternate within a seed.
	if !slices.Equal(got, []bool{false, true, false, true}) {
		t.Fatalf("points batch %v, want off and on alternating", got)
	}
}
