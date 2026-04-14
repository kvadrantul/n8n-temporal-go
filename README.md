# n8n-temporal-go

Go-библиотека — интерпретатор n8n JSON-сценариев, исполняющий их как Temporal Workflows. Использует паттерн "Super Workflow": один зарегистрированный Temporal Workflow принимает n8n-манифест, строит DAG из connections, обходит граф и диспатчит каждый узел как Activity (для side-effects), чистую Go-функцию (для логики If/Switch/Merge) или `workflow.Sleep` (для Wait).

## Tech Stack

- `go.temporal.io/sdk` — Temporal SDK
- `github.com/dominikbraun/graph` — граф
- `github.com/tidwall/gjson` — JSON path extraction
- `github.com/mitchellh/mapstructure` — map -> struct

## Project Structure

```
n8ntemporal/
├── go.mod                       # github.com/n8n-temporal-go
├── manifest/
│   ├── types.go                 # Go-структуры для n8n JSON
│   └── parse.go                 # Десериализация + валидация
├── dag/
│   ├── builder.go               # Connections -> dominikbraun/graph DAG
│   └── walker.go                # BFS-обход с ready-queue для веток
├── expr/
│   └── resolver.go              # Резолвер {{ $json, $node }} выражений (gjson)
├── engine/
│   ├── workflow.go              # Super Workflow — главный цикл интерпретатора
│   ├── dispatcher.go            # Классификация узлов: Logic / Wait / Activity
│   ├── state.go                 # ExecutionState: выходы узлов, статусы
│   └── logic_nodes.go           # If, Switch, Merge, NoOp — чистые Go-функции
├── registry/
│   └── registry.go              # Реестр Activity: тип узла -> Go-функция
├── activities/
│   └── noop.go                  # Fallback no-op activity для примеров
├── worker/
│   └── worker.go                # Создание воркера, регистрация workflow/activities
├── cmd/
│   └── main.go                  # Пример: запуск воркера + старт workflow из JSON
└── testdata/
    ├── simple_linear.json       # Триггер -> NoOp -> NoOp
    ├── if_branch.json           # Триггер -> If -> True/False ветки
    └── switch_branch.json       # Триггер -> Switch -> N веток
```

## Architecture

### manifest/types.go — Go-структуры

Ключевые типы, зеркалящие n8n JSON:

```go
type Workflow struct {
    ID          string                     `json:"id"`
    Name        string                     `json:"name"`
    Nodes       []Node                     `json:"nodes"`
    Connections map[string]NodeConnections  `json:"connections"`
    Settings    WorkflowSettings           `json:"settings"`
    Active      bool                       `json:"active"`
}

type Node struct {
    ID              string                          `json:"id"`
    Name            string                          `json:"name"`
    Type            string                          `json:"type"`
    TypeVersion     float64                         `json:"typeVersion"`
    Position        [2]float64                      `json:"position"`
    Parameters      map[string]interface{}           `json:"parameters"`
    Credentials     map[string]CredentialRef         `json:"credentials,omitempty"`
    Disabled        bool                            `json:"disabled,omitempty"`
    RetryOnFail     bool                            `json:"retryOnFail,omitempty"`
    MaxTries        int                             `json:"maxTries,omitempty"`
    WaitBetweenTries int                            `json:"waitBetweenTries,omitempty"`
    OnError         string                          `json:"onError,omitempty"`
    ContinueOnFail  bool                            `json:"continueOnFail,omitempty"`
}

type NodeConnections struct {
    Main [][]Connection `json:"main"`
}

type Connection struct {
    Node  string `json:"node"`
    Type  string `json:"type"`
    Index int    `json:"index"`
}
```

### manifest/parse.go — Парсинг

- `ParseWorkflow(data []byte) (*Workflow, error)` — json.Unmarshal + валидация
- Проверки: уникальность имён узлов, существование целевых узлов в connections, непустой список узлов

### dag/builder.go — Построение графа

- `BuildGraph(wf *manifest.Workflow) (graph.Graph[string, string], error)`
- Вершины — имена узлов, аттрибуты хранят полный `Node`
- Рёбра — из connections, аттрибуты: `SourceOutputIndex`, `DestInputIndex`
- `FindStartNodes(g, wf) ([]string, error)` — узлы с нулевым in-degree (триггеры)
- Используем `graph.PreventCycles()` для валидации DAG

### dag/walker.go — BFS-обход с ветвлением

**Ключевой алгоритм**: не статический topological sort, а data-driven BFS с ready-queue.

- `Walker` struct с `readyQueue`, `waitingInputs map[string]map[int][]NodeExecutionData`
- `Start() []string` — стартовые узлы
- `EnqueueSuccessors(nodeName, outputData)` — добавляет в очередь только те узлы, чьи входы получили данные
- `Next() (string, bool)` — следующий узел из очереди
- Merge-узлы ждут все входы перед выполнением

### engine/state.go — Состояние выполнения

```go
type ExecutionState struct {
    NodeOutputs    map[string][][]NodeExecutionData  // имя -> [outputIdx][items]
    NodeStatus     map[string]NodeStatus
    ExecutionOrder []string
    Errors         map[string]error
}

type NodeExecutionData struct {
    JSON map[string]interface{} `json:"json"`
}
```

- `SetNodeOutput(name, outputs)`, `GetNodeOutput(name)`, `GetInputForNode(name, inputIdx, edges)`

### expr/resolver.go — Резолвер выражений

Базовый уровень:
- Regex `\{\{(.*?)\}\}` для поиска выражений
- `$json["field"]` -> gjson из входных данных текущего узла
- `$node["Name"].json["field"]` -> gjson из state.NodeOutputs["Name"]
- Рекурсивный обход `Parameters map[string]interface{}` для резолва всех строк
- Сохранение типов: если весь параметр — одно выражение, возвращаем типизированное значение

### engine/logic_nodes.go — Логические узлы

Чистые Go-функции (без Activity, без side-effects):

**If Node** (`n8n-nodes-base.if`):
- 2 выхода: output[0] = true, output[1] = false
- Операции: equals, notEquals, gt, lt, contains, startsWith, exists и т.д.
- Combine mode: AND / OR

**Switch Node** (`n8n-nodes-base.switch`):
- N выходов: каждое правило -> свой output index
- Режим rules: условия по порядку, первое совпадение -> в соответствующий output
- Fallback output для непойманных

**Merge Node** (`n8n-nodes-base.merge`):
- Режим append: конкатенация всех входов
- Режим chooseBranch: выбор входа с данными

**NoOp** (`n8n-nodes-base.noOp`):
- Passthrough: вход = выход

### engine/dispatcher.go — Классификация узлов

```go
func ClassifyNode(nodeType string) NodeCategory
```

- `CategoryLogic`: if, switch, merge, noOp, manualTrigger, executeWorkflowTrigger
- `CategoryWait`: wait
- `CategoryActivity`: всё остальное

### registry/registry.go — Реестр активити

```go
type ActivityFunc func(ctx context.Context, input ActivityInput) (*ActivityOutput, error)

type Registry struct { ... }
func NewRegistry() *Registry
func (r *Registry) Register(nodeType string, fn ActivityFunc)
func (r *Registry) Lookup(nodeType string) (ActivityFunc, bool)
func (r *Registry) SetFallback(fn ActivityFunc)
func (r *Registry) RegisterAll(w worker.Worker)  // регистрирует в Temporal worker
```

### engine/workflow.go — Super Workflow

Главный цикл:

```go
func RunN8NWorkflow(ctx workflow.Context, wf manifest.Workflow) (*ExecutionResult, error) {
    // 1. Построить граф
    // 2. Создать walker + state
    // 3. Запустить стартовые узлы
    // 4. LOOP: walker.Next() -> node
    //    a. Собрать входные данные из state
    //    b. Зарезолвить параметры через expr.Resolver
    //    c. Dispatch:
    //       - Logic -> вызвать Go-функцию
    //       - Wait  -> workflow.Sleep()
    //       - Activity -> workflow.ExecuteActivity()
    //    d. Сохранить выходные данные в state
    //    e. walker.EnqueueSuccessors(...)
    // 5. Вернуть ExecutionResult
}
```

**Retry Policy mapping**: `RetryOnFail` -> `temporal.RetryPolicy{MaximumAttempts, InitialInterval}`

**Error handling**: `OnError` -> stopWorkflow / continueRegularOutput / continueErrorOutput

## Usage

### Start worker

```bash
go run ./cmd worker
```

### Execute workflow from JSON

```bash
go run ./cmd run testdata/simple_linear.json
```

### Register custom activities

```go
reg := registry.NewRegistry()
reg.Register("n8n-nodes-base.httpRequest", myHttpActivity)
reg.SetFallback(activities.NoopActivity)

w, c, err := worker.New(worker.Config{
    Registry: reg,
})
```

## Verification

```bash
go build ./...    # компиляция
go test ./...     # 37 unit-тестов
go vet ./...      # статический анализ
```

## Key Files

| File | Purpose |
|------|---------|
| `manifest/types.go` | Фундамент: все Go-типы для n8n JSON |
| `manifest/parse.go` | Десериализация и валидация |
| `dag/builder.go` | Построение DAG из connections |
| `dag/walker.go` | BFS-обход с ready-queue и merge-wait |
| `expr/resolver.go` | Резолвер {{ }} выражений через gjson |
| `engine/state.go` | Состояние выполнения workflow |
| `engine/logic_nodes.go` | If/Switch/Merge/NoOp — чистые функции |
| `engine/dispatcher.go` | Классификация узлов |
| `engine/workflow.go` | Super Workflow — ядро интерпретатора |
| `registry/registry.go` | Реестр активити |
| `activities/noop.go` | Fallback activity |
| `worker/worker.go` | Настройка Temporal worker |
| `cmd/main.go` | Точка входа с примером |
