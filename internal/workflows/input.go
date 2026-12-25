package workflows

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
)

// maxRunInputDepth bounds nesting so hostile inputs cannot exhaust the stack.
const maxRunInputDepth = 20

// ValidateAndPrepareRunInput checks the run input against the declared
// parameters, injects parameter defaults, enforces the size limit and returns
// compacted JSON. The result is always a JSON object.
func ValidateAndPrepareRunInput(def *Definition, raw json.RawMessage, maxBytes int) (json.RawMessage, error) {
	if len(bytes.TrimSpace(raw)) == 0 {
		raw = json.RawMessage(`{}`)
	}
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) > 0 && trimmed[0] != '{' {
		return nil, NewValidationError(issuef("input", "workflow run input must be a JSON object"))
	}
	dec := json.NewDecoder(bytes.NewReader(trimmed))
	dec.UseNumber()
	var obj map[string]any
	if err := dec.Decode(&obj); err != nil {
		return nil, NewValidationError(issuef("input", "must be valid JSON: %v", err))
	}
	if obj == nil {
		obj = map[string]any{}
	}

	paramByName := make(map[string]Parameter, len(def.Parameters))
	for _, p := range def.Parameters {
		paramByName[p.Name] = p
	}

	var issues []Issue
	for _, p := range def.Parameters {
		val, present := obj[p.Name]
		if !present {
			if p.Required {
				issues = append(issues, issuef("input."+p.Name, "is required"))
				continue
			}
			if len(p.Default) > 0 {
				dv, err := decodeAny(p.Default)
				if err == nil {
					obj[p.Name] = dv
				}
			}
			continue
		}
		if err := checkDecodedType(val, p.Type); err != nil {
			issues = append(issues, issuef("input."+p.Name, "%v", err))
		}
	}
	if len(issues) > 0 {
		return nil, &ValidationError{Issues: issues}
	}
	// Unknown fields are allowed (forward compatible) and kept.
	out, err := json.Marshal(obj)
	if err != nil {
		return nil, fmt.Errorf("encode run input: %w", err)
	}
	if maxBytes > 0 && len(out) > maxBytes {
		return nil, NewValidationError(issuef("input", "run input is %d bytes which exceeds the %d byte limit", len(out), maxBytes))
	}
	return out, nil
}

func decodeAny(raw []byte) (any, error) {
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	var v any
	if err := dec.Decode(&v); err != nil {
		return nil, err
	}
	return v, nil
}

func checkJSONType(raw []byte, typ string) error {
	v, err := decodeAny(raw)
	if err != nil {
		return errors.New("invalid JSON value")
	}
	return checkDecodedType(v, typ)
}

func checkDecodedType(v any, typ string) error {
	ok := false
	switch typ {
	case "string":
		_, ok = v.(string)
	case "number":
		_, ok = v.(json.Number)
		if !ok {
			_, ok = v.(float64)
		}
	case "integer":
		switch n := v.(type) {
		case json.Number:
			_, err := n.Int64()
			ok = err == nil
		case float64:
			ok = n == float64(int64(n))
		}
	case "boolean":
		_, ok = v.(bool)
	case "object":
		_, ok = v.(map[string]any)
	case "array":
		_, ok = v.([]any)
	}
	if !ok {
		return fmt.Errorf("must be of type %s", typ)
	}
	return nil
}

// parseRef parses a "$ref" expression into its path segments. Supported forms:
//
//	input                     (the whole run input)
//	input.<field>[.<field>...]
//	tasks.<task_key>.output   (the whole output of an ancestor task)
//	tasks.<task_key>.output.<field>[.<field>...]
func parseRef(ref string) ([]string, error) {
	if ref == "" || len(ref) > 512 {
		return nil, errors.New("$ref must be a non-empty string of at most 512 characters")
	}
	parts := strings.Split(ref, ".")
	for _, p := range parts {
		if p == "" {
			return nil, fmt.Errorf("$ref %q contains an empty path segment", ref)
		}
	}
	switch parts[0] {
	case "input":
		return parts, nil
	case "tasks":
		if len(parts) < 3 || parts[2] != "output" {
			return nil, fmt.Errorf("$ref %q must have the form tasks.<task_key>.output or tasks.<task_key>.output.<path>", ref)
		}
		return parts, nil
	default:
		return nil, fmt.Errorf("$ref %q must start with \"input\" or \"tasks.\"", ref)
	}
}

// walkRefs invokes fn for every "$ref" string in a JSON document. An object
// containing "$ref" must contain nothing else.
func walkRefs(node any, depth int, fn func(ref string) error) error {
	if depth > maxRunInputDepth {
		return errors.New("input mapping is nested too deeply")
	}
	switch v := node.(type) {
	case map[string]any:
		if raw, ok := v["$ref"]; ok {
			if len(v) != 1 {
				return errors.New("an object containing \"$ref\" must not contain other keys")
			}
			ref, ok := raw.(string)
			if !ok {
				return errors.New("\"$ref\" must be a string")
			}
			return fn(ref)
		}
		keys := make([]string, 0, len(v))
		for k := range v {
			keys = append(keys, k)
		}
		// Deterministic error reporting.
		sortStrings(keys)
		for _, k := range keys {
			if err := walkRefs(v[k], depth+1, fn); err != nil {
				return err
			}
		}
	case []any:
		for _, item := range v {
			if err := walkRefs(item, depth+1, fn); err != nil {
				return err
			}
		}
	}
	return nil
}

func validateInputRefs(taskKey string, input json.RawMessage, def *Definition) error {
	node, err := decodeAny(input)
	if err != nil {
		return errors.New("must be valid JSON")
	}
	ancestors := Ancestors(def, taskKey)
	params := make(map[string]bool, len(def.Parameters))
	for _, p := range def.Parameters {
		params[p.Name] = true
	}
	var errs []string
	werr := walkRefs(node, 0, func(ref string) error {
		parts, err := parseRef(ref)
		if err != nil {
			errs = append(errs, err.Error())
			return nil
		}
		if parts[0] == "input" {
			if len(params) > 0 && len(parts) > 1 && !params[parts[1]] {
				errs = append(errs, fmt.Sprintf("$ref %q references undeclared parameter %q", ref, parts[1]))
			}
			return nil
		}
		dep := parts[1]
		if _, ok := def.Tasks[dep]; !ok {
			errs = append(errs, fmt.Sprintf("$ref %q references unknown task %q", ref, dep))
			return nil
		}
		if !ancestors[dep] {
			errs = append(errs, fmt.Sprintf("$ref %q references task %q which is not a dependency of %q", ref, dep, taskKey))
		}
		return nil
	})
	if werr != nil {
		errs = append([]string{werr.Error()}, errs...)
	}
	if len(errs) > 0 {
		return errors.New(strings.Join(errs, "; "))
	}
	return nil
}

// EvalContext supplies runtime values for resolving a task input mapping.
type EvalContext struct {
	Input json.RawMessage            // run input (object)
	Tasks map[string]json.RawMessage // completed dependency outputs
}

// ResolveInput evaluates a task input mapping. An absent mapping (or null)
// passes the whole run input to the task. Objects of the form {"$ref": "..."}
// are replaced by the referenced value, preserving its JSON type.
func ResolveInput(template json.RawMessage, ctx EvalContext) (json.RawMessage, error) {
	inputVal, err := decodeAny(defaultRaw(ctx.Input, `{}`))
	if err != nil {
		return nil, fmt.Errorf("decode run input: %w", err)
	}
	if inputVal == nil {
		inputVal = map[string]any{}
	}
	if len(bytes.TrimSpace(template)) == 0 || string(bytes.TrimSpace(template)) == "null" {
		return json.Marshal(inputVal)
	}
	tmpl, err := decodeAny(template)
	if err != nil {
		return nil, fmt.Errorf("decode input mapping: %w", err)
	}

	// Lazily decoded task outputs keyed by task key.
	taskVals := map[string]any{}
	var resolve func(node any, depth int) (any, error)
	resolve = func(node any, depth int) (any, error) {
		if depth > maxRunInputDepth {
			return nil, errors.New("input mapping is nested too deeply")
		}
		switch v := node.(type) {
		case map[string]any:
			if raw, ok := v["$ref"]; ok && len(v) == 1 {
				ref, _ := raw.(string)
				return resolveRef(ref, inputVal, ctx, taskVals)
			}
			out := make(map[string]any, len(v))
			for k, child := range v {
				rv, err := resolve(child, depth+1)
				if err != nil {
					return nil, err
				}
				out[k] = rv
			}
			return out, nil
		case []any:
			out := make([]any, len(v))
			for i, child := range v {
				rv, err := resolve(child, depth+1)
				if err != nil {
					return nil, err
				}
				out[i] = rv
			}
			return out, nil
		default:
			return v, nil
		}
	}
	result, err := resolve(tmpl, 0)
	if err != nil {
		return nil, err
	}
	return json.Marshal(result)
}

func defaultRaw(raw json.RawMessage, fallback string) json.RawMessage {
	if len(bytes.TrimSpace(raw)) == 0 {
		return json.RawMessage(fallback)
	}
	return raw
}

func resolveRef(ref string, inputVal any, ctx EvalContext, taskVals map[string]any) (any, error) {
	parts, err := parseRef(ref)
	if err != nil {
		return nil, err
	}
	if parts[0] == "input" {
		return lookupPath(inputVal, parts[1:], ref)
	}
	taskKey := parts[1]
	tv, ok := taskVals[taskKey]
	if !ok {
		raw, present := ctx.Tasks[taskKey]
		if !present {
			return nil, fmt.Errorf("$ref %q: no output recorded for dependency task %q", ref, taskKey)
		}
		if len(bytes.TrimSpace(raw)) == 0 || string(bytes.TrimSpace(raw)) == "null" {
			tv = nil
		} else {
			decoded, derr := decodeAny(raw)
			if derr != nil {
				return nil, fmt.Errorf("$ref %q: dependency %q output is not valid JSON", ref, taskKey)
			}
			tv = decoded
		}
		taskVals[taskKey] = tv
	}
	rest := parts[3:]
	return lookupPath(tv, rest, ref)
}

func lookupPath(root any, path []string, ref string) (any, error) {
	cur := root
	for i, seg := range path {
		switch node := cur.(type) {
		case map[string]any:
			next, ok := node[seg]
			if !ok {
				return nil, fmt.Errorf("$ref %q: path segment %q not found", ref, seg)
			}
			cur = next
		case []any:
			idx, err := strconv.Atoi(seg)
			if err != nil || idx < 0 || idx >= len(node) {
				return nil, fmt.Errorf("$ref %q: %q is not a valid index at segment %d", ref, seg, i)
			}
			cur = node[idx]
		default:
			return nil, fmt.Errorf("$ref %q: cannot descend into %q (segment %d)", ref, seg, i)
		}
	}
	return cur, nil
}
