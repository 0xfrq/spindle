package workflows

import (
	"encoding/json"
	"fmt"
	"regexp"
	"sort"
	"strings"
	"time"
)

var (
	namePattern     = regexp.MustCompile(`^[a-z0-9][a-z0-9_-]{1,62}$`)
	taskKeyPattern  = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_-]{0,63}$`)
	taskTypePattern = regexp.MustCompile(`^[a-z0-9][a-z0-9_-]{0,31}(\.[a-z0-9][a-z0-9_-]{0,31}){0,7}$`)
	queuePattern    = regexp.MustCompile(`^[a-z0-9][a-z0-9_-]{0,31}$`)
	paramPattern    = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]{0,63}$`)
)

const (
	minTaskTimeout     = 100 * time.Millisecond
	maxTaskTimeout     = 24 * time.Hour
	minWorkflowTimeout = time.Second
	maxWorkflowTimeout = 168 * time.Hour
	maxTaskDelay       = 24 * time.Hour
)

// CheckShorthands reports conflicts that must be detected before Normalize
// copies the "retries" shorthand into max_attempts.
func CheckShorthands(def *Definition) []Issue {
	var issues []Issue
	for _, key := range sortedTaskKeys(def) {
		t := def.Tasks[key]
		if t.Retries != nil {
			if t.Retry.MaxAttempts != 0 {
				issues = append(issues, issuef("tasks."+key+".retry", "use either \"retries\" or \"retry.max_attempts\", not both"))
			}
			if *t.Retries < 1 || *t.Retries > 20 {
				issues = append(issues, issuef("tasks."+key+".retries", "must be between 1 and 20"))
			}
		}
	}
	return issues
}

// Validate checks a normalized definition and returns every issue found.
func Validate(def *Definition) []Issue {
	var issues []Issue
	add := func(field, format string, args ...any) { issues = append(issues, issuef(field, format, args...)) }

	if !namePattern.MatchString(def.Name) {
		add("name", "must be 2-63 characters of lowercase letters, digits, '-' or '_' and start with a letter or digit")
	}
	if def.Version < 1 || def.Version > 1_000_000 {
		add("version", "must be an integer between 1 and 1000000")
	}
	if len([]rune(def.Description)) > MaxDescription {
		add("description", "must be at most %d characters", MaxDescription)
	}
	if wt := def.Timeout.Std(); wt < minWorkflowTimeout || wt > maxWorkflowTimeout {
		add("timeout", "must be between %s and %s", minWorkflowTimeout, maxWorkflowTimeout)
	}
	if def.Concurrency.MaxRunning < 1 || def.Concurrency.MaxRunning > 100000 {
		add("concurrency.max_running", "must be between 1 and 100000")
	}

	// Parameters.
	if len(def.Parameters) > MaxParameters {
		add("parameters", "at most %d parameters are allowed", MaxParameters)
	}
	seenParams := map[string]bool{}
	for i, p := range def.Parameters {
		field := fmt.Sprintf("parameters[%d]", i)
		if !paramPattern.MatchString(p.Name) {
			add(field+".name", "must match [A-Za-z_][A-Za-z0-9_]* and be at most 64 characters")
		}
		if seenParams[p.Name] {
			add(field+".name", "duplicate parameter name %q", p.Name)
		}
		seenParams[p.Name] = true
		switch p.Type {
		case "string", "number", "integer", "boolean", "object", "array":
		default:
			add(field+".type", "must be one of string, number, integer, boolean, object, array")
		}
		if len(p.Default) > 0 {
			if p.Required {
				add(field, "a required parameter cannot declare a default")
			}
			if err := checkJSONType(p.Default, p.Type); err != nil {
				add(field+".default", "%v", err)
			}
		}
	}
	// The parameter list is semantically a set; keep canonical order stable.
	if len(def.Parameters) > 1 {
		sort.SliceStable(def.Parameters, func(i, j int) bool { return def.Parameters[i].Name < def.Parameters[j].Name })
	}

	// Tasks.
	if len(def.Tasks) == 0 {
		add("tasks", "a workflow must define at least one task")
	}
	if len(def.Tasks) > MaxTasks {
		add("tasks", "at most %d tasks are allowed", MaxTasks)
	}
	edges := 0
	keys := sortedTaskKeys(def)
	for _, key := range keys {
		t := def.Tasks[key]
		field := "tasks." + key
		if !taskKeyPattern.MatchString(key) {
			add(field, "task key must match [A-Za-z0-9][A-Za-z0-9_-]* and be at most 64 characters")
		}
		if !taskTypePattern.MatchString(t.Type) {
			add(field+".type", "must be lowercase dot-separated tokens (for example payment.validate)")
		}
		if d := t.Timeout.Std(); d < minTaskTimeout || d > maxTaskTimeout {
			add(field+".timeout", "must be between %s and %s", minTaskTimeout, maxTaskTimeout)
		}
		if d := t.Delay.Std(); d < 0 || d > maxTaskDelay {
			add(field+".delay", "must be between 0s and %s", maxTaskDelay)
		}
		if !queuePattern.MatchString(t.Queue) {
			add(field+".queue", "must be 1-32 characters of lowercase letters, digits, '-' or '_'")
		}
		if len(t.DependsOn) > 50 {
			add(field+".depends_on", "a task may depend on at most 50 tasks")
		}
		seenDeps := map[string]bool{}
		for _, dep := range t.DependsOn {
			switch {
			case dep == key:
				add(field+".depends_on", "a task cannot depend on itself")
			case seenDeps[dep]:
				add(field+".depends_on", "duplicate dependency %q", dep)
			}
			seenDeps[dep] = true
			if _, ok := def.Tasks[dep]; !ok {
				add(field+".depends_on", "depends on unknown task %q", dep)
			}
		}
		edges += len(t.DependsOn)

		// Retry policy (already resolved by Normalize).
		if err := t.Policy().Validate(); err != nil {
			add(field+".retry", "%v", err)
		}

		// Input references.
		if len(t.Input) > 0 {
			if err := validateInputRefs(key, t.Input, def); err != nil {
				add(field+".input", "%v", err)
			}
		}
	}
	if edges > MaxEdges {
		add("tasks", "at most %d dependency edges are allowed (got %d)", MaxEdges, edges)
	}

	// Cycle detection (only meaningful once dependencies exist).
	if len(def.Tasks) > 0 {
		if _, err := TopologicalSort(def); err != nil {
			if strings.Contains(err.Error(), "cycle") {
				add("tasks", "%v", err)
			}
		}
	}
	return issues
}

// ValidateOrError runs Validate and wraps issues in *ValidationError.
func ValidateOrError(def *Definition) error {
	if issues := Validate(def); len(issues) > 0 {
		return &ValidationError{Issues: issues}
	}
	return nil
}

// Prepare parses, normalizes, validates and canonicalizes a definition. The
// returned canonical JSON and checksum are what gets persisted.
func Prepare(raw []byte, defaults Defaults) (*Definition, json.RawMessage, string, error) {
	def, err := Parse(raw)
	if err != nil {
		return nil, nil, "", err
	}
	if issues := CheckShorthands(def); len(issues) > 0 {
		return nil, nil, "", &ValidationError{Issues: issues}
	}
	if normIssues := Normalize(def, defaults); len(normIssues) > 0 {
		return nil, nil, "", &ValidationError{Issues: normIssues}
	}
	if issues := Validate(def); len(issues) > 0 {
		return nil, nil, "", &ValidationError{Issues: issues}
	}
	canonical, checksum, err := Canonicalize(def)
	if err != nil {
		return nil, nil, "", err
	}
	return def, canonical, checksum, nil
}

func sortedTaskKeys(def *Definition) []string {
	keys := make([]string, 0, len(def.Tasks))
	for k := range def.Tasks {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}
