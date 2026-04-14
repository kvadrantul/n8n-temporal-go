package engine

import (
	"fmt"
	"strings"

	"github.com/n8n-temporal-go/manifest"
)

// ExecuteIfNode evaluates an If node's conditions against input data items.
// Returns 2 outputs: output[0] = true items, output[1] = false items.
func ExecuteIfNode(params map[string]interface{}, inputData []manifest.NodeExecutionData) ([][]manifest.NodeExecutionData, error) {
	trueItems := make([]manifest.NodeExecutionData, 0)
	falseItems := make([]manifest.NodeExecutionData, 0)

	conditions, combineMode, err := parseIfConditions(params)
	if err != nil {
		return nil, err
	}

	for _, item := range inputData {
		match := evaluateConditionGroup(conditions, combineMode, item.JSON)
		if match {
			trueItems = append(trueItems, item)
		} else {
			falseItems = append(falseItems, item)
		}
	}

	return [][]manifest.NodeExecutionData{trueItems, falseItems}, nil
}

// ExecuteSwitchNode evaluates a Switch node's rules and routes items to outputs.
// Returns N+1 outputs where the last one is the fallback.
func ExecuteSwitchNode(params map[string]interface{}, inputData []manifest.NodeExecutionData) ([][]manifest.NodeExecutionData, error) {
	rules, fallbackIdx, err := parseSwitchRules(params)
	if err != nil {
		return nil, err
	}

	outputCount := fallbackIdx + 1
	outputs := make([][]manifest.NodeExecutionData, outputCount)
	for i := range outputs {
		outputs[i] = make([]manifest.NodeExecutionData, 0)
	}

	for _, item := range inputData {
		matched := false
		for ruleIdx, rule := range rules {
			if evaluateConditionGroup(rule.conditions, rule.combineMode, item.JSON) {
				if ruleIdx < len(outputs) {
					outputs[ruleIdx] = append(outputs[ruleIdx], item)
				}
				matched = true
				break // First matching rule wins.
			}
		}
		if !matched {
			outputs[fallbackIdx] = append(outputs[fallbackIdx], item)
		}
	}

	return outputs, nil
}

// ExecuteMergeNode combines inputs from multiple branches.
func ExecuteMergeNode(params map[string]interface{}, inputs map[int][]manifest.NodeExecutionData) ([][]manifest.NodeExecutionData, error) {
	mode := "append"
	if m, ok := params["mode"].(string); ok {
		mode = m
	}

	switch mode {
	case "append":
		var combined []manifest.NodeExecutionData
		// Collect from all input indices in order.
		for idx := 0; ; idx++ {
			data, ok := inputs[idx]
			if !ok {
				break
			}
			combined = append(combined, data...)
		}
		return [][]manifest.NodeExecutionData{combined}, nil

	case "chooseBranch":
		// Return data from the first non-empty input.
		for idx := 0; ; idx++ {
			data, ok := inputs[idx]
			if !ok {
				break
			}
			if len(data) > 0 {
				return [][]manifest.NodeExecutionData{data}, nil
			}
		}
		return [][]manifest.NodeExecutionData{{}}, nil

	default:
		// Fallback to append for unknown modes.
		var combined []manifest.NodeExecutionData
		for idx := 0; ; idx++ {
			data, ok := inputs[idx]
			if !ok {
				break
			}
			combined = append(combined, data...)
		}
		return [][]manifest.NodeExecutionData{combined}, nil
	}
}

// ExecuteNoOpNode passes input through unchanged.
func ExecuteNoOpNode(inputData []manifest.NodeExecutionData) [][]manifest.NodeExecutionData {
	return [][]manifest.NodeExecutionData{inputData}
}

// ExecuteTriggerNode produces an initial empty data item to start the workflow.
func ExecuteTriggerNode() [][]manifest.NodeExecutionData {
	return [][]manifest.NodeExecutionData{
		{
			{JSON: map[string]interface{}{}},
		},
	}
}

// --- Condition evaluation internals ---

type condition struct {
	field     string
	operation string
	value     interface{}
}

type switchRule struct {
	conditions  []condition
	combineMode string
}

func parseIfConditions(params map[string]interface{}) ([]condition, string, error) {
	combineMode := "AND"
	if cm, ok := params["combineOperation"].(string); ok {
		combineMode = strings.ToUpper(cm)
	}

	conditions, err := extractConditions(params)
	if err != nil {
		return nil, "", fmt.Errorf("if node: %w", err)
	}

	return conditions, combineMode, nil
}

func parseSwitchRules(params map[string]interface{}) ([]switchRule, int, error) {
	rulesRaw, ok := params["rules"]
	if !ok {
		return nil, 0, fmt.Errorf("switch node: missing 'rules' parameter")
	}

	rulesMap, ok := rulesRaw.(map[string]interface{})
	if !ok {
		return nil, 0, fmt.Errorf("switch node: 'rules' is not a map")
	}

	valuesRaw, ok := rulesMap["values"]
	if !ok {
		return nil, 0, fmt.Errorf("switch node: missing 'rules.values'")
	}

	valuesSlice, ok := valuesRaw.([]interface{})
	if !ok {
		return nil, 0, fmt.Errorf("switch node: 'rules.values' is not an array")
	}

	var rules []switchRule
	for _, rv := range valuesSlice {
		ruleMap, ok := rv.(map[string]interface{})
		if !ok {
			continue
		}
		conds, err := extractConditionsFromRule(ruleMap)
		if err != nil {
			return nil, 0, err
		}

		cm := "AND"
		if combineOp, ok := ruleMap["combineOperation"].(string); ok {
			cm = strings.ToUpper(combineOp)
		}

		rules = append(rules, switchRule{conditions: conds, combineMode: cm})
	}

	// Fallback is the last output index.
	fallbackIdx := len(rules)
	if fi, ok := params["fallbackOutput"].(float64); ok {
		fallbackIdx = int(fi)
	}
	if fallbackIdx < len(rules) {
		fallbackIdx = len(rules)
	}

	return rules, fallbackIdx, nil
}

func extractConditions(params map[string]interface{}) ([]condition, error) {
	conditionsRaw, ok := params["conditions"]
	if !ok {
		return nil, nil
	}

	condMap, ok := conditionsRaw.(map[string]interface{})
	if !ok {
		return nil, fmt.Errorf("conditions is not a map")
	}

	var result []condition

	// n8n v2 If stores conditions in typed groups: string, number, boolean, dateTime.
	for _, typeName := range []string{"string", "number", "boolean", "dateTime"} {
		groupRaw, ok := condMap[typeName]
		if !ok {
			continue
		}
		groupSlice, ok := groupRaw.([]interface{})
		if !ok {
			continue
		}
		for _, itemRaw := range groupSlice {
			item, ok := itemRaw.(map[string]interface{})
			if !ok {
				continue
			}
			c := condition{
				operation: toString(item["operation"]),
			}
			if v1, ok := item["value1"]; ok {
				c.field = toString(v1)
			}
			if v2, ok := item["value2"]; ok {
				c.value = v2
			}
			result = append(result, c)
		}
	}

	// n8n v3+ If uses a flat conditions array.
	if condArray, ok := condMap["conditions"].([]interface{}); ok {
		for _, itemRaw := range condArray {
			item, ok := itemRaw.(map[string]interface{})
			if !ok {
				continue
			}
			leftValue := extractOperand(item, "leftValue")
			rightValue := extractOperand(item, "rightValue")
			op := toString(item["operator"])

			result = append(result, condition{
				field:     toString(leftValue),
				operation: op,
				value:     rightValue,
			})
		}
	}

	return result, nil
}

func extractConditionsFromRule(ruleMap map[string]interface{}) ([]condition, error) {
	conditionsRaw, ok := ruleMap["conditions"]
	if !ok {
		return nil, nil
	}
	condSlice, ok := conditionsRaw.([]interface{})
	if !ok {
		return nil, nil
	}

	var conds []condition
	for _, cr := range condSlice {
		cm, ok := cr.(map[string]interface{})
		if !ok {
			continue
		}
		leftValue := extractOperand(cm, "leftValue")
		rightValue := extractOperand(cm, "rightValue")
		op := toString(cm["operator"])

		conds = append(conds, condition{
			field:     toString(leftValue),
			operation: op,
			value:     rightValue,
		})
	}
	return conds, nil
}

func extractOperand(m map[string]interface{}, key string) interface{} {
	v, ok := m[key]
	if !ok {
		return nil
	}
	return v
}

func evaluateConditionGroup(conditions []condition, combineMode string, data map[string]interface{}) bool {
	if len(conditions) == 0 {
		return true
	}

	for _, c := range conditions {
		result := evaluateCondition(c, data)
		if combineMode == "OR" && result {
			return true
		}
		if combineMode == "AND" && !result {
			return false
		}
	}

	return combineMode == "AND"
}

func evaluateCondition(c condition, data map[string]interface{}) bool {
	// The field value is either a direct key into data, or the already-resolved value.
	fieldVal := resolveFieldValue(c.field, data)

	switch strings.ToLower(c.operation) {
	case "equals", "equal":
		return fmt.Sprintf("%v", fieldVal) == fmt.Sprintf("%v", c.value)
	case "notequals", "notequal", "not_equals":
		return fmt.Sprintf("%v", fieldVal) != fmt.Sprintf("%v", c.value)
	case "contains":
		return strings.Contains(toString(fieldVal), toString(c.value))
	case "notcontains", "not_contains":
		return !strings.Contains(toString(fieldVal), toString(c.value))
	case "startswith", "starts_with":
		return strings.HasPrefix(toString(fieldVal), toString(c.value))
	case "endswith", "ends_with":
		return strings.HasSuffix(toString(fieldVal), toString(c.value))
	case "isempty", "is_empty", "empty":
		return toString(fieldVal) == "" || fieldVal == nil
	case "isnotempty", "is_not_empty", "notEmpty":
		return toString(fieldVal) != "" && fieldVal != nil
	case "exists":
		return fieldVal != nil
	case "notexists", "not_exists":
		return fieldVal == nil
	case "gt", "larger", "after":
		return toFloat(fieldVal) > toFloat(c.value)
	case "gte", "largerequal", "larger_equal":
		return toFloat(fieldVal) >= toFloat(c.value)
	case "lt", "smaller", "before":
		return toFloat(fieldVal) < toFloat(c.value)
	case "lte", "smallerequal", "smaller_equal":
		return toFloat(fieldVal) <= toFloat(c.value)
	case "istrue", "is_true", "true":
		return toBool(fieldVal)
	case "isfalse", "is_false", "false":
		return !toBool(fieldVal)
	case "regex":
		// Simplified regex: not implemented in basic version.
		return false
	default:
		return false
	}
}

func resolveFieldValue(field string, data map[string]interface{}) interface{} {
	if field == "" {
		return nil
	}
	// Direct key lookup in data.
	if v, ok := data[field]; ok {
		return v
	}
	// If field is the string representation of the value itself (already resolved by expr resolver).
	return field
}

func toString(v interface{}) string {
	if v == nil {
		return ""
	}
	return fmt.Sprintf("%v", v)
}

func toFloat(v interface{}) float64 {
	switch val := v.(type) {
	case float64:
		return val
	case float32:
		return float64(val)
	case int:
		return float64(val)
	case int64:
		return float64(val)
	case string:
		var f float64
		fmt.Sscanf(val, "%f", &f)
		return f
	default:
		return 0
	}
}

func toBool(v interface{}) bool {
	switch val := v.(type) {
	case bool:
		return val
	case string:
		return val == "true" || val == "1"
	case float64:
		return val != 0
	case int:
		return val != 0
	default:
		return v != nil
	}
}
