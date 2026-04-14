package engine

import (
	"fmt"

	"github.com/n8n-temporal-go/dag"
	"github.com/n8n-temporal-go/manifest"
)

// StopAndErrorResult is a sentinel error that signals the workflow should stop
// with a user-defined error message.
type StopAndErrorResult struct {
	Message string
}

func (e *StopAndErrorResult) Error() string {
	return e.Message
}

// ExecuteSplitInBatches processes items in batches with loop support.
// Output[0] = done (accumulated results when all batches processed).
// Output[1] = loop body (current batch items).
func ExecuteSplitInBatches(
	params map[string]interface{},
	inputData []manifest.NodeExecutionData,
	walker *dag.Walker,
	nodeName string,
) ([][]manifest.NodeExecutionData, error) {
	batchSize := 10
	if bs, ok := params["batchSize"].(float64); ok && int(bs) > 0 {
		batchSize = int(bs)
	}

	ls := walker.GetLoopState(nodeName)

	if ls == nil {
		// First execution: initialize loop state from input data.
		totalBatches := (len(inputData) + batchSize - 1) / batchSize
		if totalBatches == 0 {
			totalBatches = 1
		}
		ls = &dag.LoopControllerState{
			AllItems:     inputData,
			BatchSize:    batchSize,
			CurrentBatch: 0,
			TotalBatches: totalBatches,
		}
		walker.SetLoopState(nodeName, ls)
	} else {
		// Subsequent execution: advance to next batch.
		ls.CurrentBatch++
	}

	// Safety guard.
	if walker.GetExecutionCount(nodeName) > walker.MaxIterations() {
		return nil, fmt.Errorf("splitInBatches %q: exceeded max iterations (%d)", nodeName, walker.MaxIterations())
	}

	if ls.CurrentBatch >= ls.TotalBatches {
		// All batches processed — emit accumulated results on output[0], empty on output[1].
		results := ls.AccumulatedResults
		if results == nil {
			results = []manifest.NodeExecutionData{}
		}
		return [][]manifest.NodeExecutionData{results, {}}, nil
	}

	// Extract current batch.
	start := ls.CurrentBatch * ls.BatchSize
	end := start + ls.BatchSize
	if end > len(ls.AllItems) {
		end = len(ls.AllItems)
	}
	batch := ls.AllItems[start:end]

	// Emit: empty on output[0] (not done), batch on output[1] (loop body).
	return [][]manifest.NodeExecutionData{{}, batch}, nil
}

// ExecuteStopAndError produces a sentinel error that stops workflow execution.
func ExecuteStopAndError(params map[string]interface{}) ([][]manifest.NodeExecutionData, error) {
	message := "Workflow stopped by StopAndError node"
	if msg, ok := params["errorMessage"].(string); ok && msg != "" {
		message = msg
	}
	if msg, ok := params["message"].(string); ok && msg != "" {
		message = msg
	}

	return nil, &StopAndErrorResult{Message: message}
}
