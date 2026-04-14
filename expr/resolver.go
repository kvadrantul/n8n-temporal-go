package expr

import (
	"encoding/json"
	"fmt"
	"regexp"
	"strings"

	"github.com/n8n-temporal-go/manifest"
	"github.com/tidwall/gjson"
)

var exprPattern = regexp.MustCompile(`\{\{\s*(.*?)\s*\}\}`)

// nodeRefPattern matches $node["NodeName"].json["field"] or $node["NodeName"].json.field
var nodeRefPattern = regexp.MustCompile(`^\$node\["([^"]+)"\]\.json(?:\["([^"]+)"\]|\.(\w+))(.*)$`)

// jsonRefPattern matches $json["field"] or $json.field
var jsonRefPattern = regexp.MustCompile(`^\$json(?:\["([^"]+)"\]|\.(\w+))(.*)$`)

// NodeOutputProvider is an interface for looking up node outputs.
// This breaks the dependency on engine.ExecutionState.
type NodeOutputProvider interface {
	GetNodeOutput(nodeName string) ([][]manifest.NodeExecutionData, bool)
}

// Resolver resolves n8n {{ }} expressions against the execution state.
type Resolver struct{}

// NewResolver creates a new expression resolver.
func NewResolver() *Resolver {
	return &Resolver{}
}

// ResolveParams recursively walks a parameter map and resolves all expressions.
func (r *Resolver) ResolveParams(
	params map[string]interface{},
	state NodeOutputProvider,
	inputData []manifest.NodeExecutionData,
) (map[string]interface{}, error) {
	result := make(map[string]interface{}, len(params))
	for k, v := range params {
		resolved, err := r.ResolveValue(v, state, inputData)
		if err != nil {
			return nil, fmt.Errorf("resolve param %q: %w", k, err)
		}
		result[k] = resolved
	}
	return result, nil
}

// ResolveValue resolves a single value, which may be a string with expressions,
// a nested map, or a slice.
func (r *Resolver) ResolveValue(
	val interface{},
	state NodeOutputProvider,
	inputData []manifest.NodeExecutionData,
) (interface{}, error) {
	switch v := val.(type) {
	case string:
		return r.resolveString(v, state, inputData)
	case map[string]interface{}:
		return r.ResolveParams(v, state, inputData)
	case []interface{}:
		result := make([]interface{}, len(v))
		for i, item := range v {
			resolved, err := r.ResolveValue(item, state, inputData)
			if err != nil {
				return nil, err
			}
			result[i] = resolved
		}
		return result, nil
	default:
		return val, nil
	}
}

// resolveString handles string values that may contain {{ }} expressions.
func (r *Resolver) resolveString(
	s string,
	state NodeOutputProvider,
	inputData []manifest.NodeExecutionData,
) (interface{}, error) {
	matches := exprPattern.FindAllStringSubmatchIndex(s, -1)
	if len(matches) == 0 {
		return s, nil
	}

	// If the entire string is a single expression, return the typed value.
	if len(matches) == 1 && matches[0][0] == 0 && matches[0][1] == len(s) {
		exprStr := s[matches[0][2]:matches[0][3]]
		exprStr = strings.TrimSpace(exprStr)
		// Strip leading = if present (n8n uses ={{ expr }}).
		exprStr = strings.TrimPrefix(exprStr, "=")
		exprStr = strings.TrimSpace(exprStr)
		return r.evaluateExpression(exprStr, state, inputData)
	}

	// Multiple expressions or embedded in string — do string interpolation.
	result := s
	for i := len(matches) - 1; i >= 0; i-- {
		fullStart, fullEnd := matches[i][0], matches[i][1]
		exprStr := s[matches[i][2]:matches[i][3]]
		exprStr = strings.TrimSpace(exprStr)
		exprStr = strings.TrimPrefix(exprStr, "=")
		exprStr = strings.TrimSpace(exprStr)

		val, err := r.evaluateExpression(exprStr, state, inputData)
		if err != nil {
			return nil, err
		}
		result = result[:fullStart] + fmt.Sprintf("%v", val) + result[fullEnd:]
	}
	return result, nil
}

// evaluateExpression evaluates a single expression like $json["field"] or $node["Name"].json["field"].
func (r *Resolver) evaluateExpression(
	expr string,
	state NodeOutputProvider,
	inputData []manifest.NodeExecutionData,
) (interface{}, error) {
	// Try $node["NodeName"].json["field"]...
	if m := nodeRefPattern.FindStringSubmatch(expr); m != nil {
		nodeName := m[1]
		field := m[2]
		if field == "" {
			field = m[3]
		}
		remainder := m[4]

		out, ok := state.GetNodeOutput(nodeName)
		if !ok || len(out) == 0 || len(out[0]) == 0 {
			return nil, fmt.Errorf("expression: node %q has no output data", nodeName)
		}

		jsonData := out[0][0].JSON
		gjsonPath := buildGjsonPath(field, remainder)
		return extractWithGjson(jsonData, gjsonPath)
	}

	// Try $json["field"]...
	if m := jsonRefPattern.FindStringSubmatch(expr); m != nil {
		field := m[1]
		if field == "" {
			field = m[2]
		}
		remainder := m[3]

		if len(inputData) == 0 {
			return nil, fmt.Errorf("expression: no input data for $json reference")
		}

		gjsonPath := buildGjsonPath(field, remainder)
		return extractWithGjson(inputData[0].JSON, gjsonPath)
	}

	return nil, fmt.Errorf("expression: unsupported expression %q", expr)
}

// buildGjsonPath converts n8n-style nested access to a gjson path.
func buildGjsonPath(field, remainder string) string {
	path := field

	if remainder == "" {
		return path
	}

	rest := remainder
	for len(rest) > 0 {
		if strings.HasPrefix(rest, `["`) {
			end := strings.Index(rest[2:], `"]`)
			if end == -1 {
				break
			}
			path += "." + rest[2:2+end]
			rest = rest[2+end+2:]
		} else if strings.HasPrefix(rest, ".") {
			rest = rest[1:]
			dotIdx := strings.IndexAny(rest, `.[`)
			if dotIdx == -1 {
				path += "." + rest
				break
			}
			path += "." + rest[:dotIdx]
			rest = rest[dotIdx:]
		} else {
			break
		}
	}

	return path
}

// extractWithGjson marshals data to JSON and uses gjson to extract the value.
func extractWithGjson(data map[string]interface{}, path string) (interface{}, error) {
	jsonBytes, err := json.Marshal(data)
	if err != nil {
		return nil, fmt.Errorf("expression: marshal data: %w", err)
	}

	result := gjson.GetBytes(jsonBytes, path)
	if !result.Exists() {
		return nil, nil
	}

	return result.Value(), nil
}
