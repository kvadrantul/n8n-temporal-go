package main

import (
	"context"
	"fmt"
	"log"
	"os"

	"go.temporal.io/sdk/client"

	"github.com/n8n-temporal-go/engine"
	"github.com/n8n-temporal-go/manifest"
	engineworker "github.com/n8n-temporal-go/worker"
)

func main() {
	if len(os.Args) < 2 {
		fmt.Fprintf(os.Stderr, "Usage: %s <command> [args]\n", os.Args[0])
		fmt.Fprintf(os.Stderr, "Commands:\n")
		fmt.Fprintf(os.Stderr, "  worker           Start the Temporal worker\n")
		fmt.Fprintf(os.Stderr, "  run <file.json>  Execute a workflow from JSON file\n")
		os.Exit(1)
	}

	switch os.Args[1] {
	case "worker":
		runWorker()
	case "run":
		if len(os.Args) < 3 {
			log.Fatal("Usage: run <workflow.json>")
		}
		runWorkflow(os.Args[2])
	default:
		log.Fatalf("Unknown command: %s", os.Args[1])
	}
}

func getTemporalAddress() string {
	if addr := os.Getenv("TEMPORAL_ADDRESS"); addr != "" {
		return addr
	}
	return "localhost:7233"
}

func runWorker() {
	w, c, err := engineworker.New(engineworker.Config{
		TemporalAddress: getTemporalAddress(),
	})
	if err != nil {
		log.Fatalf("Failed to create worker: %v", err)
	}
	defer c.Close()

	log.Printf("Starting n8n-temporal worker on queue %q...", engineworker.DefaultTaskQueue)
	if err := w.Run(nil); err != nil {
		log.Fatalf("Worker failed: %v", err)
	}
}

func runWorkflow(jsonFile string) {
	// Read and parse the manifest.
	data, err := os.ReadFile(jsonFile)
	if err != nil {
		log.Fatalf("Failed to read %s: %v", jsonFile, err)
	}

	wf, err := manifest.ParseWorkflow(data)
	if err != nil {
		log.Fatalf("Failed to parse manifest: %v", err)
	}

	// Connect to Temporal.
	c, err := client.Dial(client.Options{
		HostPort: getTemporalAddress(),
	})
	if err != nil {
		log.Fatalf("Failed to connect to Temporal: %v", err)
	}
	defer c.Close()

	// Start the workflow.
	opts := client.StartWorkflowOptions{
		ID:        fmt.Sprintf("n8n-%s-%s", wf.ID, wf.Name),
		TaskQueue: engineworker.DefaultTaskQueue,
	}

	we, err := c.ExecuteWorkflow(context.Background(), opts, engine.DefaultWorkflowName, *wf)
	if err != nil {
		log.Fatalf("Failed to start workflow: %v", err)
	}

	log.Printf("Started workflow %s (run ID: %s)", we.GetID(), we.GetRunID())

	// Wait for result.
	var result map[string]interface{}
	if err := we.Get(context.Background(), &result); err != nil {
		log.Fatalf("Workflow failed: %v", err)
	}

	log.Printf("Workflow completed. Status: %v", result["status"])
	if order, ok := result["executionOrder"]; ok {
		log.Printf("Execution order: %v", order)
	}
}
