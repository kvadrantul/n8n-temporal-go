package activities

import (
	"context"

	"github.com/n8n-temporal-go/manifest"
	"github.com/n8n-temporal-go/registry"
)

// NoopActivity is a fallback activity that passes input data through unchanged.
func NoopActivity(ctx context.Context, input registry.ActivityInput) (*registry.ActivityOutput, error) {
	if len(input.InputData) > 0 {
		return &registry.ActivityOutput{
			Data: [][]manifest.NodeExecutionData{input.InputData},
		}, nil
	}
	return &registry.ActivityOutput{
		Data: [][]manifest.NodeExecutionData{
			{{JSON: map[string]interface{}{}}},
		},
	}, nil
}
