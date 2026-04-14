package engine

import (
	"fmt"
	"sort"
	"strings"

	"github.com/n8n-temporal-go/manifest"
)

// ExecuteFilterNode evaluates filter conditions against input data items.
// Returns 2 outputs: output[0] = kept items, output[1] = discarded items.
func ExecuteFilterNode(params map[string]interface{}, inputData []manifest.NodeExecutionData) ([][]manifest.NodeExecutionData, error) {
	conditions, combineMode, err := parseIfConditions(params)
	if err != nil {
		return nil, fmt.Errorf("filter node: %w", err)
	}

	kept := make([]manifest.NodeExecutionData, 0)
	discarded := make([]manifest.NodeExecutionData, 0)

	for _, item := range inputData {
		if evaluateConditionGroup(conditions, combineMode, item.JSON) {
			kept = append(kept, item)
		} else {
			discarded = append(discarded, item)
		}
	}

	return [][]manifest.NodeExecutionData{kept, discarded}, nil
}

// ExecuteSetNode modifies fields on input data items.
// Supports operations: add/update fields, remove fields, removeOtherFields.
// Returns 1 output with modified items.
func ExecuteSetNode(params map[string]interface{}, inputData []manifest.NodeExecutionData) ([][]manifest.NodeExecutionData, error) {
	removeOther := false
	if ro, ok := params["removeOtherFields"].(bool); ok {
		removeOther = ro
	}

	// Parse fields to set.
	fieldsToSet := parseSetFields(params)

	// Parse fields to remove.
	fieldsToRemove := parseRemoveFields(params)

	result := make([]manifest.NodeExecutionData, 0, len(inputData))
	for _, item := range inputData {
		newJSON := make(map[string]interface{})

		if !removeOther {
			// Copy existing fields.
			for k, v := range item.JSON {
				newJSON[k] = v
			}
		}

		// Set/add new fields.
		for k, v := range fieldsToSet {
			newJSON[k] = v
		}

		// Remove fields.
		for _, k := range fieldsToRemove {
			delete(newJSON, k)
		}

		result = append(result, manifest.NodeExecutionData{JSON: newJSON})
	}

	return [][]manifest.NodeExecutionData{result}, nil
}

// parseSetFields extracts fields to add/update from Set node parameters.
func parseSetFields(params map[string]interface{}) map[string]interface{} {
	fields := make(map[string]interface{})

	// n8n Set node uses "assignments.assignments" array with {name, value, type}.
	if assignments, ok := params["assignments"].(map[string]interface{}); ok {
		if items, ok := assignments["assignments"].([]interface{}); ok {
			for _, raw := range items {
				if entry, ok := raw.(map[string]interface{}); ok {
					name := toString(entry["name"])
					if name != "" {
						fields[name] = entry["value"]
					}
				}
			}
		}
	}

	// Legacy: "values" with "string", "number", "boolean" groups.
	if values, ok := params["values"].(map[string]interface{}); ok {
		for _, typeName := range []string{"string", "number", "boolean"} {
			if group, ok := values[typeName].([]interface{}); ok {
				for _, raw := range group {
					if entry, ok := raw.(map[string]interface{}); ok {
						name := toString(entry["name"])
						if name != "" {
							fields[name] = entry["value"]
						}
					}
				}
			}
		}
	}

	return fields
}

// parseRemoveFields extracts fields to remove from Set node parameters.
func parseRemoveFields(params map[string]interface{}) []string {
	var fields []string
	if remove, ok := params["removeFields"].(string); ok && remove != "" {
		for _, f := range strings.Split(remove, ",") {
			f = strings.TrimSpace(f)
			if f != "" {
				fields = append(fields, f)
			}
		}
	}
	return fields
}

// ExecuteItemListsNode performs operations on item lists.
// Operations: sort, limit, removeDuplicates, splitOut, summarize, concatenateItems.
func ExecuteItemListsNode(params map[string]interface{}, inputData []manifest.NodeExecutionData) ([][]manifest.NodeExecutionData, error) {
	operation := "limit"
	if op, ok := params["operation"].(string); ok {
		operation = op
	}

	switch operation {
	case "sort":
		return executeItemListsSort(params, inputData)
	case "limit":
		return executeItemListsLimit(params, inputData)
	case "removeDuplicates":
		return executeItemListsRemoveDuplicates(params, inputData)
	case "splitOut":
		return executeItemListsSplitOut(params, inputData)
	case "summarize":
		return executeItemListsSummarize(params, inputData)
	case "concatenateItems":
		return [][]manifest.NodeExecutionData{inputData}, nil
	default:
		return [][]manifest.NodeExecutionData{inputData}, nil
	}
}

func executeItemListsSort(params map[string]interface{}, inputData []manifest.NodeExecutionData) ([][]manifest.NodeExecutionData, error) {
	fieldName := ""
	order := "ascending"

	if sortFields, ok := params["sortFieldsUi"].(map[string]interface{}); ok {
		if items, ok := sortFields["sortField"].([]interface{}); ok && len(items) > 0 {
			if entry, ok := items[0].(map[string]interface{}); ok {
				fieldName = toString(entry["fieldName"])
				if o, ok := entry["order"].(string); ok {
					order = o
				}
			}
		}
	}

	if fieldName == "" {
		return [][]manifest.NodeExecutionData{inputData}, nil
	}

	sorted := make([]manifest.NodeExecutionData, len(inputData))
	copy(sorted, inputData)

	sort.SliceStable(sorted, func(i, j int) bool {
		vi := sorted[i].JSON[fieldName]
		vj := sorted[j].JSON[fieldName]
		fi := toFloat(vi)
		fj := toFloat(vj)
		if order == "descending" {
			return fi > fj
		}
		return fi < fj
	})

	return [][]manifest.NodeExecutionData{sorted}, nil
}

func executeItemListsLimit(params map[string]interface{}, inputData []manifest.NodeExecutionData) ([][]manifest.NodeExecutionData, error) {
	maxItems := len(inputData)
	if mi, ok := params["maxItems"].(float64); ok && int(mi) > 0 {
		maxItems = int(mi)
	}
	if maxItems > len(inputData) {
		maxItems = len(inputData)
	}
	return [][]manifest.NodeExecutionData{inputData[:maxItems]}, nil
}

func executeItemListsRemoveDuplicates(params map[string]interface{}, inputData []manifest.NodeExecutionData) ([][]manifest.NodeExecutionData, error) {
	fieldName := ""
	if fn, ok := params["fieldToCompare"].(string); ok {
		fieldName = fn
	}

	seen := make(map[string]bool)
	result := make([]manifest.NodeExecutionData, 0)

	for _, item := range inputData {
		key := ""
		if fieldName != "" {
			key = toString(item.JSON[fieldName])
		} else {
			key = fmt.Sprintf("%v", item.JSON)
		}
		if !seen[key] {
			seen[key] = true
			result = append(result, item)
		}
	}

	return [][]manifest.NodeExecutionData{result}, nil
}

func executeItemListsSplitOut(params map[string]interface{}, inputData []manifest.NodeExecutionData) ([][]manifest.NodeExecutionData, error) {
	fieldName := ""
	if fn, ok := params["fieldToSplitOut"].(string); ok {
		fieldName = fn
	}
	if fieldName == "" {
		return [][]manifest.NodeExecutionData{inputData}, nil
	}

	result := make([]manifest.NodeExecutionData, 0)
	for _, item := range inputData {
		val, ok := item.JSON[fieldName]
		if !ok {
			result = append(result, item)
			continue
		}

		// If the field is a slice, unnest into separate items.
		if arr, ok := val.([]interface{}); ok {
			for _, elem := range arr {
				newJSON := make(map[string]interface{})
				for k, v := range item.JSON {
					newJSON[k] = v
				}
				newJSON[fieldName] = elem
				result = append(result, manifest.NodeExecutionData{JSON: newJSON})
			}
		} else {
			result = append(result, item)
		}
	}

	return [][]manifest.NodeExecutionData{result}, nil
}

func executeItemListsSummarize(params map[string]interface{}, inputData []manifest.NodeExecutionData) ([][]manifest.NodeExecutionData, error) {
	fieldName := ""
	operation := "count"

	if fn, ok := params["fieldToSummarize"].(string); ok {
		fieldName = fn
	}
	if op, ok := params["aggregation"].(string); ok {
		operation = op
	}

	var resultValue interface{}

	switch operation {
	case "count":
		resultValue = float64(len(inputData))
	case "sum":
		sum := 0.0
		for _, item := range inputData {
			sum += toFloat(item.JSON[fieldName])
		}
		resultValue = sum
	case "min":
		if len(inputData) == 0 {
			resultValue = 0.0
		} else {
			min := toFloat(inputData[0].JSON[fieldName])
			for _, item := range inputData[1:] {
				v := toFloat(item.JSON[fieldName])
				if v < min {
					min = v
				}
			}
			resultValue = min
		}
	case "max":
		if len(inputData) == 0 {
			resultValue = 0.0
		} else {
			max := toFloat(inputData[0].JSON[fieldName])
			for _, item := range inputData[1:] {
				v := toFloat(item.JSON[fieldName])
				if v > max {
					max = v
				}
			}
			resultValue = max
		}
	case "average":
		if len(inputData) == 0 {
			resultValue = 0.0
		} else {
			sum := 0.0
			for _, item := range inputData {
				sum += toFloat(item.JSON[fieldName])
			}
			resultValue = sum / float64(len(inputData))
		}
	default:
		resultValue = float64(len(inputData))
	}

	summaryItem := manifest.NodeExecutionData{
		JSON: map[string]interface{}{
			operation: resultValue,
		},
	}

	return [][]manifest.NodeExecutionData{{summaryItem}}, nil
}

// ExecuteCompareDatasets compares items from two inputs based on matching fields.
// Returns 4 outputs: inAOnly, same, different, inBOnly.
func ExecuteCompareDatasets(params map[string]interface{}, inputs map[int][]manifest.NodeExecutionData) ([][]manifest.NodeExecutionData, error) {
	// Get matching field(s).
	matchField := "id"
	if mf, ok := params["mergeByField"].(string); ok && mf != "" {
		matchField = mf
	}
	if mf, ok := params["matchField"].(string); ok && mf != "" {
		matchField = mf
	}

	inputA := inputs[0]
	inputB := inputs[1]

	// Index B by match field.
	bByKey := make(map[string]manifest.NodeExecutionData)
	bUsed := make(map[string]bool)
	for _, item := range inputB {
		key := toString(item.JSON[matchField])
		bByKey[key] = item
	}

	var inAOnly, same, different, inBOnly []manifest.NodeExecutionData

	for _, itemA := range inputA {
		keyA := toString(itemA.JSON[matchField])
		if itemB, found := bByKey[keyA]; found {
			bUsed[keyA] = true
			// Compare all fields.
			if jsonEqual(itemA.JSON, itemB.JSON) {
				same = append(same, itemA)
			} else {
				different = append(different, itemA)
			}
		} else {
			inAOnly = append(inAOnly, itemA)
		}
	}

	for _, itemB := range inputB {
		keyB := toString(itemB.JSON[matchField])
		if !bUsed[keyB] {
			inBOnly = append(inBOnly, itemB)
		}
	}

	// Ensure non-nil slices.
	if inAOnly == nil {
		inAOnly = []manifest.NodeExecutionData{}
	}
	if same == nil {
		same = []manifest.NodeExecutionData{}
	}
	if different == nil {
		different = []manifest.NodeExecutionData{}
	}
	if inBOnly == nil {
		inBOnly = []manifest.NodeExecutionData{}
	}

	return [][]manifest.NodeExecutionData{inAOnly, same, different, inBOnly}, nil
}

// jsonEqual performs a shallow equality check on two JSON maps.
func jsonEqual(a, b map[string]interface{}) bool {
	if len(a) != len(b) {
		return false
	}
	for k, va := range a {
		vb, ok := b[k]
		if !ok {
			return false
		}
		if fmt.Sprintf("%v", va) != fmt.Sprintf("%v", vb) {
			return false
		}
	}
	return true
}
