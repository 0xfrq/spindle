package workflows

import (
	"encoding/json"
	"strings"
	"testing"
	"time"
)

const orderYAML = `
name: order-processing
version: 1
description: Process an order end to end
timeout: 1h
parameters:
  - name: order_id
    type: string
    required: true
  - name: region
    type: string
    default: ap-southeast
tasks:
  validate-payment:
    type: payment.validate
    timeout: 30s
    retries: 3
    input:
      order_id: {$ref: "input.order_id"}
      region: {$ref: "input.region"}
  reserve-inventory:
    type: inventory.reserve
    depends_on: [validate-payment]
    input:
      order_id: {$ref: "input.order_id"}
      payment: {$ref: "tasks.validate-payment.output"}
  generate-invoice:
    type: invoice.generate
    depends_on: [validate-payment]
  send-confirmation:
    type: notification.send
    depends_on: [reserve-inventory, generate-invoice]
    timeout: 20s
    retry:
      max_attempts: 5
      initial_delay: 500ms
      max_delay: 10s
      multiplier: 2
      jitter: true
`

func testDefaults() Defaults {
	return Defaults{TaskTimeout: 5 * time.Minute, WorkflowTimeout: 24 * time.Hour, MaxAttempts: 1, WorkflowConcurrency: 100, TaskQueue: "default"}
}

func mustPrepare(t *testing.T, raw string) (*Definition, json.RawMessage, string) {
	t.Helper()
	def, canonical, sum, err := Prepare([]byte(raw), testDefaults())
	if err != nil {
		t.Fatalf("Prepare returned error: %v", err)
	}
	return def, canonical, sum
}

func TestParseYAMLAndNormalize(t *testing.T) {
	def, canonical, sum := mustPrepare(t, orderYAML)
	if def.Name != "order-processing" || def.Version != 1 {
		t.Fatalf("unexpected identity: %s v%d", def.Name, def.Version)
	}
	if def.Timeout.Std() != time.Hour {
		t.Errorf("workflow timeout = %s, want 1h", def.Timeout)
	}
	if def.Concurrency.MaxRunning != 100 {
		t.Errorf("concurrency.max_running = %d, want default 100", def.Concurrency.MaxRunning)
	}
	vp := def.Tasks["validate-payment"]
	if vp.Timeout.Std() != 30*time.Second {
		t.Errorf("validate-payment timeout = %s", vp.Timeout)
	}
	if vp.Retry.MaxAttempts != 3 {
		t.Errorf("validate-payment max_attempts = %d, want 3 from retries shorthand", vp.Retry.MaxAttempts)
	}
	if vp.Retry.InitialDelay.Std() != time.Second || vp.Retry.MaxDelay.Std() != 60*time.Second || vp.Retry.Multiplier != 2 {
		t.Errorf("validate-payment retry defaults not applied: %+v", vp.Retry)
	}
	inv := def.Tasks["reserve-inventory"]
	if inv.Timeout.Std() != 5*time.Minute {
		t.Errorf("reserve-inventory should get default task timeout, got %s", inv.Timeout)
	}
	if inv.Queue != "default" {
		t.Errorf("queue = %q, want default", inv.Queue)
	}
	conf := def.Tasks["send-confirmation"]
	if conf.Retry.MaxAttempts != 5 || conf.Retry.InitialDelay.Std() != 500*time.Millisecond || !conf.Retry.Jitter {
		t.Errorf("send-confirmation retry = %+v", conf.Retry)
	}
	if len(conf.DependsOn) != 2 || conf.DependsOn[0] != "generate-invoice" {
		t.Errorf("depends_on not sorted: %v", conf.DependsOn)
	}
	if def.Parameters[0].Name != "order_id" || !def.Parameters[0].Required {
		t.Errorf("parameters not parsed: %+v", def.Parameters)
	}
	// Canonical JSON must not contain the retries shorthand and must round-trip.
	if strings.Contains(string(canonical), "\"retries\"") {
		t.Errorf("canonical JSON kept retries shorthand: %s", canonical)
	}
	rt, err := UnmarshalDefinition(canonical)
	if err != nil {
		t.Fatalf("round-trip decode: %v", err)
	}
	rtCanonical, rtSum, err := Canonicalize(rt)
	if err != nil {
		t.Fatalf("re-canonicalize: %v", err)
	}
	if rtSum != sum || string(rtCanonical) != string(canonical) {
		t.Errorf("canonical form is not stable across round-trip")
	}
	if len(sum) != 64 {
		t.Errorf("checksum should be sha256 hex, got %q", sum)
	}
}

func TestParseJSON(t *testing.T) {
	raw := `{"name":"json-flow","version":2,"tasks":{"a":{"type":"core.echo","timeout":"5s"}}}`
	def, _, _ := mustPrepare(t, raw)
	if def.Tasks["a"].Type != "core.echo" || def.Version != 2 {
		t.Fatalf("unexpected parse result: %+v", def)
	}
}

func TestParseRejectsUnknownField(t *testing.T) {
	raw := `name: x-flow
version: 1
unknown_top: true
tasks:
  a:
    type: core.echo
`
	_, _, _, err := Prepare([]byte(raw), testDefaults())
	if err == nil || !strings.Contains(err.Error(), "unknown_top") {
		t.Fatalf("expected unknown field error, got %v", err)
	}
}

func TestParseEmptyAndMalformed(t *testing.T) {
	for _, raw := range []string{"", "   ", "name: [unclosed", "[1,2,3]", "name: x\n---\nname: y"} {
		if _, _, _, err := Prepare([]byte(raw), testDefaults()); err == nil {
			t.Errorf("Prepare(%q) should fail", raw)
		}
	}
}

func TestValidationCycles(t *testing.T) {
	raw := `name: cyclic
version: 1
tasks:
  a:
    type: core.echo
    depends_on: [c]
  b:
    type: core.echo
    depends_on: [a]
  c:
    type: core.echo
    depends_on: [b]
`
	_, _, _, err := Prepare([]byte(raw), testDefaults())
	ve, ok := IsValidationError(err)
	if !ok {
		t.Fatalf("expected ValidationError, got %v", err)
	}
	found := false
	for _, is := range ve.Issues {
		if strings.Contains(is.Message, "cycle") {
			found = true
		}
	}
	if !found {
		t.Fatalf("expected cycle issue, got %+v", ve.Issues)
	}
}

func TestValidationIssues(t *testing.T) {
	cases := []struct {
		name string
		raw  string
		want string
	}{
		{"empty tasks", "name: ab\nversion: 1\ntasks: {}", "at least one task"},
		{"bad name", "name: Bad Name\nversion: 1\ntasks:\n  a:\n    type: core.echo", "name"},
		{"bad version", "name: ab\nversion: 0\ntasks:\n  a:\n    type: core.echo", "version"},
		{"bad type", "name: ab\nversion: 1\ntasks:\n  a:\n    type: Bad Type", "tasks.a.type"},
		{"missing dependency", "name: ab\nversion: 1\ntasks:\n  a:\n    type: core.echo\n    depends_on: [ghost]", "unknown task"},
		{"self dependency", "name: ab\nversion: 1\ntasks:\n  a:\n    type: core.echo\n    depends_on: [a]", "cannot depend on itself"},
		{"duplicate dependency", "name: ab\nversion: 1\ntasks:\n  a:\n    type: core.echo\n  b:\n    type: core.echo\n    depends_on: [a, a]", "duplicate dependency"},
		{"short timeout", "name: ab\nversion: 1\ntasks:\n  a:\n    type: core.echo\n    timeout: 1ms", "tasks.a.timeout"},
		{"negative delay", "name: ab\nversion: 1\ntasks:\n  a:\n    type: core.echo\n    delay: -5s", "tasks.a.delay"},
		{"retry too many", "name: ab\nversion: 1\ntasks:\n  a:\n    type: core.echo\n    retries: 99", "retries"},
		{"retry conflict", "name: ab\nversion: 1\ntasks:\n  a:\n    type: core.echo\n    retries: 3\n    retry:\n      max_attempts: 2", "not both"},
		{"retry multiplier below one", "name: ab\nversion: 1\ntasks:\n  a:\n    type: core.echo\n    retry:\n      max_attempts: 3\n      multiplier: 0.5", "multiplier"},
		{"delay exceeds max", "name: ab\nversion: 1\ntasks:\n  a:\n    type: core.echo\n    retry:\n      max_attempts: 3\n      initial_delay: 10s\n      max_delay: 5s", "max_delay"},
		{"required with default", "name: ab\nversion: 1\nparameters:\n  - name: x\n    type: string\n    required: true\n    default: hi\ntasks:\n  a:\n    type: core.echo", "required parameter"},
		{"bad default type", "name: ab\nversion: 1\nparameters:\n  - name: n\n    type: integer\n    default: \"abc\"\ntasks:\n  a:\n    type: core.echo", "integer"},
		{"bad queue", "name: ab\nversion: 1\ntasks:\n  a:\n    type: core.echo\n    queue: Bad Queue", "queue"},
		{"unknown task output ref", "name: ab\nversion: 1\ntasks:\n  a:\n    type: core.echo\n    input:\n      x: {$ref: \"tasks.ghost.output\"}", "unknown task"},
		{"non-ancestor ref", "name: ab\nversion: 1\ntasks:\n  a:\n    type: core.echo\n  b:\n    type: core.echo\n    input:\n      x: {$ref: \"tasks.a.output\"}", "not a dependency"},
		{"unknown parameter ref", "name: ab\nversion: 1\nparameters:\n  - name: p\n    type: string\ntasks:\n  a:\n    type: core.echo\n    input:\n      x: {$ref: \"input.q\"}", "undeclared parameter"},
		{"bad ref shape", "name: ab\nversion: 1\ntasks:\n  a:\n    type: core.echo\n    input:\n      x: {$ref: \"secrets.token\"}", "must start with"},
		{"ref with sibling keys", "name: ab\nversion: 1\ntasks:\n  a:\n    type: core.echo\n    input:\n      x: {$ref: \"input.a\", extra: 1}", "must not contain other keys"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, _, _, err := Prepare([]byte(tc.raw), testDefaults())
			if err == nil {
				t.Fatalf("expected validation error containing %q, got nil", tc.want)
			}
			if !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("error %q does not contain %q", err.Error(), tc.want)
			}
		})
	}
}

func TestTaskCountLimit(t *testing.T) {
	var b strings.Builder
	b.WriteString("name: big\nversion: 1\ntasks:\n")
	for i := 0; i < MaxTasks+1; i++ {
		b.WriteString("  t")
		b.WriteString(strings.Repeat("a", 3))
		b.WriteString(string(rune('0'+i%10)) + string(rune('a'+i/10%26)) + string(rune('a'+i/260)))
		b.WriteString(":\n    type: core.echo\n")
	}
	if _, _, _, err := Prepare([]byte(b.String()), testDefaults()); err == nil || !strings.Contains(err.Error(), "at most 200 tasks") {
		t.Fatalf("expected task count error, got %v", err)
	}
}

func TestTopologicalSort(t *testing.T) {
	def, _, _ := mustPrepare(t, orderYAML)
	order, err := TopologicalSort(def)
	if err != nil {
		t.Fatalf("TopologicalSort: %v", err)
	}
	pos := map[string]int{}
	for i, k := range order {
		pos[k] = i
	}
	if len(order) != 4 {
		t.Fatalf("order = %v", order)
	}
	for key, task := range def.Tasks {
		for _, dep := range task.DependsOn {
			if pos[dep] >= pos[key] {
				t.Errorf("dependency %s must precede %s in %v", dep, key, order)
			}
		}
	}
	// Deterministic: validate-payment first, send-confirmation last.
	if order[0] != "validate-payment" || order[3] != "send-confirmation" {
		t.Errorf("unexpected deterministic order: %v", order)
	}
}

func TestAncestorsAndRoots(t *testing.T) {
	def, _, _ := mustPrepare(t, orderYAML)
	anc := Ancestors(def, "send-confirmation")
	for _, want := range []string{"reserve-inventory", "generate-invoice", "validate-payment"} {
		if !anc[want] {
			t.Errorf("expected %s to be an ancestor", want)
		}
	}
	if anc["send-confirmation"] {
		t.Error("task must not be its own ancestor")
	}
	roots := Roots(def)
	if len(roots) != 1 || roots[0] != "validate-payment" {
		t.Errorf("roots = %v", roots)
	}
}

func TestResolveInput(t *testing.T) {
	ctx := EvalContext{
		Input: json.RawMessage(`{"order_id":"ORD-1","amount":42.5,"items":[{"sku":"A"},{"sku":"B"}],"region":"eu"}`),
		Tasks: map[string]json.RawMessage{
			"validate-payment": json.RawMessage(`{"approved":true,"receipt":{"id":"R-9"}}`),
		},
	}
	tests := []struct {
		name     string
		template string
		want     string
	}{
		{"absent passes whole input", "", `{"amount":42.5,"items":[{"sku":"A"},{"sku":"B"}],"order_id":"ORD-1","region":"eu"}`},
		{"single ref primitive", `{"id":{"$ref":"input.order_id"}}`, `{"id":"ORD-1"}`},
		{"nested ref preserves number", `{"amount":{"$ref":"input.amount"}}`, `{"amount":42.5}`},
		{"array index", `{"first":{"$ref":"input.items.1.sku"}}`, `{"first":"B"}`},
		{"task output whole", `{"payment":{"$ref":"tasks.validate-payment.output"}}`, `{"payment":{"approved":true,"receipt":{"id":"R-9"}}}`},
		{"task output field", `{"receipt":{"$ref":"tasks.validate-payment.output.receipt.id"},"ok":{"$ref":"tasks.validate-payment.output.approved"}}`, `{"ok":true,"receipt":"R-9"}`},
		{"mixed literals", `{"literal":"x","obj":{"nested":[{"$ref":"input.region"},1,true]}}`, `{"literal":"x","obj":{"nested":["eu",1,true]}}`},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := ResolveInput(json.RawMessage(tc.template), ctx)
			if err != nil {
				t.Fatalf("ResolveInput: %v", err)
			}
			if string(got) != tc.want {
				t.Errorf("got %s, want %s", got, tc.want)
			}
		})
	}
	if _, err := ResolveInput(json.RawMessage(`{"x":{"$ref":"input.missing"}}`), ctx); err == nil {
		t.Error("expected error for missing reference")
	}
	if _, err := ResolveInput(json.RawMessage(`{"x":{"$ref":"tasks.validate-payment.output.missing.deeper"}}`), ctx); err == nil {
		t.Error("expected error for missing output field")
	}
}

func TestValidateRunInput(t *testing.T) {
	def, _, _ := mustPrepare(t, orderYAML)
	// Missing required parameter.
	if _, err := ValidateAndPrepareRunInput(def, json.RawMessage(`{}`), 0); err == nil || !strings.Contains(err.Error(), "order_id") {
		t.Fatalf("expected required error, got %v", err)
	}
	// Wrong type.
	if _, err := ValidateAndPrepareRunInput(def, json.RawMessage(`{"order_id": 12}`), 0); err == nil || !strings.Contains(err.Error(), "string") {
		t.Fatalf("expected type error, got %v", err)
	}
	// Default injected, extra field kept.
	out, err := ValidateAndPrepareRunInput(def, json.RawMessage(`{"order_id":"ORD-1","extra":{"k":1}}`), 0)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	var got map[string]any
	if err := json.Unmarshal(out, &got); err != nil {
		t.Fatal(err)
	}
	if got["region"] != "ap-southeast" || got["order_id"] != "ORD-1" || got["extra"] == nil {
		t.Errorf("unexpected prepared input: %s", out)
	}
	// Non-object input rejected.
	if _, err := ValidateAndPrepareRunInput(def, json.RawMessage(`[1,2]`), 0); err == nil {
		t.Error("expected non-object input error")
	}
	// Oversize input rejected.
	if _, err := ValidateAndPrepareRunInput(def, json.RawMessage(`{"order_id":"`+strings.Repeat("x", 200)+`"}`), 100); err == nil || !strings.Contains(err.Error(), "exceeds") {
		t.Fatalf("expected size error, got %v", err)
	}
}

func TestValidateRunInputIntegerTypes(t *testing.T) {
	raw := `name: typed
version: 1
parameters:
  - name: count
    type: integer
  - name: ratio
    type: number
  - name: flag
    type: boolean
  - name: payload
    type: object
  - name: list
    type: array
tasks:
  a:
    type: core.echo
`
	def, _, _ := mustPrepare(t, raw)
	ok := `{"count":3,"ratio":1.5,"flag":true,"payload":{},"list":[]}`
	if _, err := ValidateAndPrepareRunInput(def, json.RawMessage(ok), 0); err != nil {
		t.Fatalf("valid input rejected: %v", err)
	}
	bad := `{"count":3.5,"ratio":"x","flag":"yes","payload":[],"list":{}}`
	_, err := ValidateAndPrepareRunInput(def, json.RawMessage(bad), 0)
	ve, isVE := IsValidationError(err)
	if !isVE || len(ve.Issues) != 5 {
		t.Fatalf("expected 5 type issues, got %v", err)
	}
}
