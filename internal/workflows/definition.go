// Package workflows implements Spindle's workflow definition model: parsing
// (YAML/JSON), normalization, validation, DAG analysis, input reference
// evaluation and immutable persistence of workflow versions.
package workflows

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"
	"time"

	"gopkg.in/yaml.v3"

	"github.com/spindle-workflow/spindle/internal/retries"
)

// Hard limits that bound resource consumption for any single definition.
const (
	MaxTasks           = 200
	MaxEdges           = 2000
	MaxParameters      = 50
	MaxInputDepth      = 32
	MaxDescription     = 1024
	MaxTaskTimeout     = 24 * time.Hour
	MaxWorkflowTimeout = 7 * 24 * time.Hour
	MaxTaskDelay       = 24 * time.Hour
)

// Duration is a JSON/YAML duration encoded as a Go duration string ("30s").
type Duration time.Duration

// Std returns the standard library duration.
func (d Duration) Std() time.Duration { return time.Duration(d) }

// String implements fmt.Stringer.
func (d Duration) String() string { return time.Duration(d).String() }

// MarshalJSON encodes the duration as a string.
func (d Duration) MarshalJSON() ([]byte, error) {
	return json.Marshal(time.Duration(d).String())
}

// UnmarshalJSON accepts only strings parseable by time.ParseDuration.
func (d *Duration) UnmarshalJSON(b []byte) error {
	var s string
	if err := json.Unmarshal(b, &s); err != nil {
		return errors.New("duration must be a string such as \"30s\"")
	}
	if s == "" {
		*d = 0
		return nil
	}
	parsed, err := time.ParseDuration(s)
	if err != nil {
		return fmt.Errorf("invalid duration %q", s)
	}
	*d = Duration(parsed)
	return nil
}

// Issue is one validation problem tied to a field path.
type Issue struct {
	Field   string `json:"field"`
	Message string `json:"message"`
}

// ValidationError aggregates validation issues found in a definition or run
// input. API handlers map it to HTTP 422 with the issue list.
type ValidationError struct {
	Issues []Issue
}

func (e *ValidationError) Error() string {
	parts := make([]string, 0, len(e.Issues))
	for _, is := range e.Issues {
		parts = append(parts, is.Field+": "+is.Message)
	}
	return "validation failed: " + strings.Join(parts, "; ")
}

func issuef(field, format string, args ...any) Issue {
	return Issue{Field: field, Message: fmt.Sprintf(format, args...)}
}

// NewValidationError builds a ValidationError from a list of issues.
func NewValidationError(issues ...Issue) *ValidationError {
	return &ValidationError{Issues: issues}
}

// Definition is a complete, normalized workflow definition. After Normalize
// it is immutable: the canonical JSON is stored once in workflow_versions and
// executing runs never observe a mutated definition.
type Definition struct {
	Name        string            `json:"name"`
	Version     int               `json:"version"`
	Description string            `json:"description"`
	Timeout     Duration          `json:"timeout"`
	Concurrency ConcurrencyPolicy `json:"concurrency"`
	Parameters  []Parameter       `json:"parameters"`
	Tasks       map[string]Task   `json:"tasks"`
}

// ConcurrencyPolicy bounds concurrently in-flight tasks across all runs of a
// workflow definition.
type ConcurrencyPolicy struct {
	MaxRunning int `json:"max_running"`
}

// Task describes one node of the workflow DAG.
type Task struct {
	Type      string          `json:"type"`
	DependsOn []string        `json:"depends_on"`
	Timeout   Duration        `json:"timeout"`
	Delay     Duration        `json:"delay"`
	Retry     RetryPolicy     `json:"retry"`
	Queue     string          `json:"queue"`
	Input     json.RawMessage `json:"input,omitempty"`
	// Retries is the task-level shorthand for retry.max_attempts (total
	// attempts). It is input-only and removed during normalization.
	Retries *int `json:"retries,omitempty"`
}

// RetryPolicy is the resolved retry configuration. Retries is an input-only
// shorthand (retries: N == retry.max_attempts: N) that Normalize clears.
type RetryPolicy struct {
	MaxAttempts  int      `json:"max_attempts"`
	InitialDelay Duration `json:"initial_delay"`
	MaxDelay     Duration `json:"max_delay"`
	Multiplier   float64  `json:"multiplier"`
	Jitter       bool     `json:"jitter"`
}

// Policy converts the schema retry policy to the retries engine policy.
func (r RetryPolicy) Policy() retries.Policy {
	return retries.Policy{
		MaxAttempts:  r.MaxAttempts,
		InitialDelay: r.InitialDelay.Std(),
		MaxDelay:     r.MaxDelay.Std(),
		Multiplier:   r.Multiplier,
		Jitter:       r.Jitter,
	}
}

// Parameter declares a run input field.
type Parameter struct {
	Name     string          `json:"name"`
	Type     string          `json:"type"`
	Required bool            `json:"required,omitempty"`
	Default  json.RawMessage `json:"default,omitempty"`
}

// Policy returns the retry policy of a task.
func (t Task) Policy() retries.Policy { return t.Retry.Policy() }

// Defaults supplies deployment-level fallback values applied during
// normalization so the canonical definition is fully resolved.
type Defaults struct {
	TaskTimeout         time.Duration
	WorkflowTimeout     time.Duration
	MaxAttempts         int
	WorkflowConcurrency int
	TaskQueue           string
}

// Parse decodes a YAML or JSON workflow definition with strict unknown-field
// rejection. YAML is converted to JSON first so both formats share one
// validation path.
func Parse(data []byte) (*Definition, error) {
	trimmed := bytes.TrimSpace(data)
	if len(trimmed) == 0 {
		return nil, &ValidationError{Issues: []Issue{{Field: "definition", Message: "definition is empty"}}}
	}
	var jsonBytes []byte
	if trimmed[0] == '{' {
		jsonBytes = trimmed
	} else {
		var node yaml.Node
		if err := yaml.Unmarshal(trimmed, &node); err != nil {
			return nil, &ValidationError{Issues: []Issue{{Field: "definition", Message: "invalid YAML: " + err.Error()}}}
		}
		if node.Kind != yaml.DocumentNode || len(node.Content) == 0 || node.Content[0].Kind != yaml.MappingNode {
			return nil, &ValidationError{Issues: []Issue{{Field: "definition", Message: "definition must be a YAML mapping"}}}
		}
		var raw any
		if err := node.Decode(&raw); err != nil {
			return nil, &ValidationError{Issues: []Issue{{Field: "definition", Message: "invalid YAML: " + err.Error()}}}
		}
		converted, ok := toStringKeys(raw)
		if !ok {
			return nil, &ValidationError{Issues: []Issue{{Field: "definition", Message: "all mapping keys must be strings"}}}
		}
		var err error
		jsonBytes, err = json.Marshal(converted)
		if err != nil {
			return nil, &ValidationError{Issues: []Issue{{Field: "definition", Message: "convert YAML: " + err.Error()}}}
		}
	}
	dec := json.NewDecoder(bytes.NewReader(jsonBytes))
	dec.DisallowUnknownFields()
	var def Definition
	if err := dec.Decode(&def); err != nil {
		return nil, &ValidationError{Issues: []Issue{{Field: "definition", Message: "invalid definition: " + err.Error()}}}
	}
	if err := dec.Decode(&struct{}{}); err != io.EOF {
		return nil, &ValidationError{Issues: []Issue{{Field: "definition", Message: "unexpected trailing content after definition"}}}
	}
	return &def, nil
}

// toStringKeys converts YAML-decoded maps into JSON-compatible string-keyed maps.
func toStringKeys(v any) (any, bool) {
	switch t := v.(type) {
	case map[string]any:
		out := make(map[string]any, len(t))
		for k, val := range t {
			c, ok := toStringKeys(val)
			if !ok {
				return nil, false
			}
			out[k] = c
		}
		return out, true
	case map[any]any:
		out := make(map[string]any, len(t))
		for k, val := range t {
			ks, ok := k.(string)
			if !ok {
				return nil, false
			}
			c, ok := toStringKeys(val)
			if !ok {
				return nil, false
			}
			out[ks] = c
		}
		return out, true
	case []any:
		out := make([]any, len(t))
		for i, item := range t {
			c, ok := toStringKeys(item)
			if !ok {
				return nil, false
			}
			out[i] = c
		}
		return out, true
	default:
		return v, true
	}
}

// Normalize fills deployment defaults into a parsed definition and resolves
// the retries shorthand. It returns issues for conflicting shorthand usage.
func Normalize(def *Definition, d Defaults) []Issue {
	var issues []Issue
	if def.Parameters == nil {
		def.Parameters = []Parameter{}
	}
	if def.Tasks == nil {
		def.Tasks = map[string]Task{}
	}
	if def.Timeout == 0 {
		def.Timeout = Duration(d.WorkflowTimeout)
	}
	if def.Concurrency.MaxRunning == 0 {
		def.Concurrency.MaxRunning = d.WorkflowConcurrency
	}
	for key, task := range def.Tasks {
		if task.DependsOn == nil {
			task.DependsOn = []string{}
		}
		sortStrings(task.DependsOn)
		if task.Timeout == 0 {
			task.Timeout = Duration(d.TaskTimeout)
		}
		if task.Queue == "" {
			defaultQueue := d.TaskQueue
			if defaultQueue == "" {
				defaultQueue = "default"
			}
			task.Queue = defaultQueue
		}
		r := task.Retry
		if task.Retries != nil {
			if r.MaxAttempts != 0 {
				issues = append(issues, Issue{Field: "tasks." + key + ".retry", Message: "use either \"retries\" or \"retry.max_attempts\", not both"})
			} else {
				r.MaxAttempts = *task.Retries
			}
			task.Retries = nil
		}
		if r.MaxAttempts == 0 {
			r.MaxAttempts = d.MaxAttempts
			if r.MaxAttempts == 0 {
				r.MaxAttempts = 1
			}
		}
		if r.InitialDelay == 0 {
			r.InitialDelay = Duration(time.Second)
		}
		if r.MaxDelay == 0 {
			maxDelay := 60 * time.Second
			if r.InitialDelay.Std() > maxDelay {
				maxDelay = r.InitialDelay.Std()
			}
			r.MaxDelay = Duration(maxDelay)
		}
		if r.Multiplier == 0 {
			r.Multiplier = 2
		}
		task.Retry = r
		def.Tasks[key] = task
	}
	return issues
}

// Canonicalize removes input-only shorthands and returns deterministic JSON
// plus its SHA-256 checksum. The definition must already be validated.
func Canonicalize(def *Definition) (json.RawMessage, string, error) {
	for _, t := range def.Tasks {
		t.Retries = nil
	}
	raw, err := json.Marshal(def)
	if err != nil {
		return nil, "", fmt.Errorf("marshal canonical definition: %w", err)
	}
	sum := sha256.Sum256(raw)
	return raw, hex.EncodeToString(sum[:]), nil
}

// UnmarshalDefinition decodes a stored canonical definition.
func UnmarshalDefinition(raw []byte) (*Definition, error) {
	def := &Definition{}
	if err := json.Unmarshal(raw, def); err != nil {
		return nil, fmt.Errorf("decode stored definition: %w", err)
	}
	if def.Tasks == nil {
		def.Tasks = map[string]Task{}
	}
	return def, nil
}

func sortStrings(s []string) {
	// Insertion sort keeps this dependency-free and is fast for the tiny
	// dependency lists allowed by MaxTasks.
	for i := 1; i < len(s); i++ {
		for j := i; j > 0 && s[j] < s[j-1]; j-- {
			s[j], s[j-1] = s[j-1], s[j]
		}
	}
}
