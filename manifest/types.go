package manifest

// Workflow is the top-level n8n workflow manifest.
type Workflow struct {
	ID          string                    `json:"id"`
	Name        string                    `json:"name"`
	Nodes       []Node                    `json:"nodes"`
	Connections map[string]NodeConnections `json:"connections"`
	Settings    WorkflowSettings          `json:"settings"`
	Active      bool                      `json:"active"`
	PinData     map[string][]PinDataItem  `json:"pinData,omitempty"`
}

// Node represents a single n8n node.
type Node struct {
	ID               string                   `json:"id"`
	Name             string                   `json:"name"`
	Type             string                   `json:"type"`
	TypeVersion      float64                  `json:"typeVersion"`
	Position         [2]float64               `json:"position"`
	Parameters       map[string]interface{}   `json:"parameters"`
	Credentials      map[string]CredentialRef `json:"credentials,omitempty"`
	Disabled         bool                     `json:"disabled,omitempty"`
	RetryOnFail      bool                     `json:"retryOnFail,omitempty"`
	MaxTries         int                      `json:"maxTries,omitempty"`
	WaitBetweenTries int                      `json:"waitBetweenTries,omitempty"`
	OnError          string                   `json:"onError,omitempty"`
	ContinueOnFail   bool                     `json:"continueOnFail,omitempty"`
	AlwaysOutputData bool                     `json:"alwaysOutputData,omitempty"`
	ExecuteOnce      bool                     `json:"executeOnce,omitempty"`
}

// NodeConnections holds outgoing connections from a node, keyed by connection type.
// In n8n, the primary type is "main". Each element in the Main slice corresponds
// to an output index, and contains a list of connections from that output.
type NodeConnections struct {
	Main [][]Connection `json:"main"`
}

// Connection describes a single edge from one node's output to another node's input.
type Connection struct {
	Node  string `json:"node"`
	Type  string `json:"type"`
	Index int    `json:"index"`
}

// CredentialRef references a credential by type and ID.
type CredentialRef struct {
	ID   string `json:"id"`
	Name string `json:"name"`
}

// WorkflowSettings contains workflow-level configuration.
type WorkflowSettings struct {
	ExecutionOrder   string `json:"executionOrder,omitempty"`
	Timezone         string `json:"timezone,omitempty"`
	ExecutionTimeout int    `json:"executionTimeout,omitempty"`
}

// PinDataItem represents a single pinned data item for testing.
type PinDataItem struct {
	JSON map[string]interface{} `json:"json"`
}

// NodeExecutionData is the data unit flowing between nodes at runtime.
type NodeExecutionData struct {
	JSON map[string]interface{} `json:"json"`
}
