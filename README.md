# n8n-temporal-go

Go-движок, который интерпретирует n8n JSON-сценарии и исполняет их как Temporal Workflows.

Использует паттерн **Super Workflow**: один зарегистрированный Temporal Workflow (`RunN8NWorkflow`) принимает произвольный n8n-манифест, строит направленный граф из connections, обходит его BFS-обходом и диспатчит каждый узел согласно его типу.

## Быстрый старт (Docker Compose)

Предварительно: Docker и Docker Compose.

```bash
# Клонируем и запускаем
git clone <repo-url> && cd n8ntemporal
docker compose up -d

# Ждём ~15 секунд пока Temporal инициализируется, затем:
docker compose exec worker /app run /data/simple_linear.json
```

**Доступные сервисы:**

| Сервис | URL | Описание |
|--------|-----|----------|
| Temporal UI | http://localhost:8080 | Просмотр выполненных workflows |
| n8n Editor | http://localhost:5678 | Визуальный редактор сценариев |
| Temporal gRPC | localhost:7233 | gRPC API (для CLI и worker) |

**Запуск тестовых сценариев:**

```bash
# Линейный: Trigger → Step1 → Step2
docker compose exec worker /app run /data/simple_linear.json

# Ветвление: Trigger → If → True/False
docker compose exec worker /app run /data/if_branch.json

# Switch: Trigger → Switch → Active/Pending/Fallback
docker compose exec worker /app run /data/switch_branch.json

# Фильтрация + Set: Trigger → Filter → Set → Result
docker compose exec worker /app run /data/filter_set_pipeline.json

# Цикл: Trigger → SplitInBatches → Process → (loop) → Results
docker compose exec worker /app run /data/split_in_batches.json
```

После запуска откройте http://localhost:8080 — в Temporal UI будет виден workflow с результатами выполнения.

## Быстрый старт (локально)

Предварительно: Go 1.25+, запущенный Temporal server (`temporal server start-dev`).

```bash
# Терминал 1: запускаем worker
go run ./cmd worker

# Терминал 2: запускаем сценарий
go run ./cmd run testdata/simple_linear.json
```

## Архитектура

### Super Workflow

Движок регистрирует единственный Temporal Workflow — `RunN8NWorkflow`. Этот workflow принимает JSON-манифест n8n-сценария и интерпретирует его:

```
┌──────────────────────────────────────────────────────────────┐
│                      RunN8NWorkflow                          │
│                                                              │
│  manifest.Parse()  →  BuildGraph()  →  Walker.Next()  →  ?  │
│                          (DAG)          (BFS)                │
│                                                              │
│  Dispatcher классифицирует узел:                             │
│  ┌──────────┬───────────┬────────────────┬──────────────┐    │
│  │  Logic   │   Wait    │  ChildWorkflow │   Activity   │    │
│  │ (Go fn)  │ (Sleep)   │  (child WF)    │  (Temporal)  │    │
│  └──────────┴───────────┴────────────────┴──────────────┘    │
└──────────────────────────────────────────────────────────────┘
```

### Поток выполнения

1. **Парсинг**: `manifest.ParseWorkflow(json)` — десериализация + валидация (уникальность имён, корректность connections)
2. **Построение графа**: `dag.BuildGraph(wf)` — создаёт `DiGraph` из connections, обнаруживает back-edges для циклов
3. **BFS-обход**: `Walker` — data-driven обход, узел попадает в очередь только когда все его входы получили данные. Мёртвые ветки пропускаются автоматически
4. **Диспетчеризация**: каждый узел классифицируется и выполняется соответственно
5. **Expression resolver**: параметры узлов с `{{ $json["field"] }}` резолвятся через gjson
6. **Результат**: `ExecutionResult` со статусом, выходными данными узлов, порядком выполнения, ошибками

### Custom DiGraph (dag/graph.go)

Собственная реализация направленного графа вместо внешних библиотек:
- Поддержка **циклов** — SplitInBatches создаёт back-edges
- Автоматическое **обнаружение back-edges**: BFS от SplitInBatches-узлов, входящие рёбра от достижимых вершин маркируются
- Adjacency lists для `outEdges` и `inEdges`

### Цикл SplitInBatches

```
1. SplitInBatches получает N items, batchSize = B
2. Инициализирует LoopControllerState, отдаёт batch[0] на output[1] (loop body)
3. Loop body выполняется, результат доходит до back-edge
4. Walker видит back-edge → аккумулирует результат, сбрасывает loop body, re-enqueue controller
5. Следующий batch → output[1] → loop body → ...
6. Все батчи обработаны → accumulated results на output[0] (done)
```

Защита от бесконечных циклов: `MaxLoopIterations` (по умолчанию 1000).

### Диспетчеризация узлов

Приоритет: Logic → Wait → ChildWorkflow → Activity (fallback).

| Категория | Механизм | Узлы |
|-----------|----------|------|
| **Logic** | Чистая Go-функция внутри workflow | If, Switch, Merge, NoOp, Filter, Set, ItemLists, CompareDatasets, SplitInBatches, StopAndError, все триггеры |
| **Wait** | `workflow.Sleep()` | Wait |
| **ChildWorkflow** | `workflow.ExecuteChildWorkflow()` | Настраивается через DispatchConfig |
| **Activity** | `workflow.ExecuteActivity()` | Все остальные (fallback) |

Неизвестные типы узлов попадают в категорию **Activity** и обрабатываются через `NoopActivity` — возвращают входные данные без изменений. Это позволяет тестировать структуру workflow без реальных интеграций.

### Expression Resolver (expr/resolver.go)

- `{{ $json["field"] }}` — значение из входных данных текущего узла (gjson)
- `{{ $json.field }}` — dot-нотация
- `{{ $node["NodeName"].json["field"] }}` — значение из выхода другого узла
- Рекурсивный обход `Parameters map[string]interface{}`
- Сохранение типов: если весь параметр — одно выражение, возвращается типизированное значение

## Поддерживаемые узлы

### Control Flow

| Узел | Тип | Описание | Выходы |
|------|-----|----------|--------|
| If | `n8n-nodes-base.if` | Условное ветвление (AND/OR, 10+ операторов) | 2: true / false |
| Switch | `n8n-nodes-base.switch` | Мульти-ветвление по правилам | N+1: правила + fallback |
| Merge | `n8n-nodes-base.merge` | Объединение веток (append / chooseBranch) | 1 |
| SplitInBatches | `n8n-nodes-base.splitInBatches` | Цикл: батчевая обработка | 2: done / loop body |
| NoOp | `n8n-nodes-base.noOp` | Passthrough | 1 |

### Data Manipulation

| Узел | Тип | Описание | Выходы |
|------|-----|----------|--------|
| Filter | `n8n-nodes-base.filter` | Фильтрация items по условиям | 2: kept / discarded |
| Set | `n8n-nodes-base.set` | Добавление / изменение / удаление полей | 1 |
| ItemLists | `n8n-nodes-base.itemLists` | sort, limit, removeDuplicates, splitOut, summarize, concatenateItems | 1 |
| CompareDatasets | `n8n-nodes-base.compareDatasets` | Сравнение двух наборов данных | 4: inAOnly / same / different / inBOnly |

### Flow Control

| Узел | Тип | Описание | Выходы |
|------|-----|----------|--------|
| StopAndError | `n8n-nodes-base.stopAndError` | Sentinel error — останавливает workflow | - |
| ExecuteWorkflow | `n8n-nodes-base.executeWorkflow` | Вызов child workflow (placeholder) | 1 |
| Wait | `n8n-nodes-base.wait` | `workflow.Sleep()` с настраиваемой длительностью | 1 |

### Триггеры

| Узел | Тип |
|------|-----|
| ManualTrigger | `n8n-nodes-base.manualTrigger` |
| ExecuteWorkflowTrigger | `n8n-nodes-base.executeWorkflowTrigger` |
| Start | `n8n-nodes-base.start` |
| ScheduleTrigger | `n8n-nodes-base.scheduleTrigger` |

Все триггеры генерируют начальный элемент `{JSON: {}}`.

## API интеграции

### RegisterEngine — встраивание в существующую платформу

```go
import (
    "github.com/n8n-temporal-go/engine"
    "github.com/n8n-temporal-go/registry"
)

// Существующий Temporal worker
w := worker.New(client, taskQueue, worker.Options{})

// Регистрируем n8n-движок рядом с вашими workflow
engine.RegisterEngine(w,
    engine.WithDispatchConfig(&engine.DispatchConfig{
        ChildWorkflowTypes: map[string]engine.ChildWorkflowConfig{
            "n8n-nodes-base.httpRequest": {
                WorkflowName: "HttpRequestWorkflow",
            },
            "custom.myIntegration": {
                WorkflowName: "MyIntegrationWF",
                TaskQueue:    "integrations",
            },
        },
    }),
    engine.WithRegistry(myRegistry),
    engine.WithMaxLoopIterations(500),
    engine.WithDefaultActivityTimeout(120 * time.Second),
)
```

### Standalone Worker

```go
import engineworker "github.com/n8n-temporal-go/worker"

w, c, err := engineworker.New(engineworker.Config{
    TemporalAddress: "temporal:7233",
    TaskQueue:       "my-queue",
    Registry:        myRegistry,
    DispatchConfig:  myDispatchConfig,
})
defer c.Close()
w.Run(nil)
```

### Custom Activity Registration

```go
reg := registry.NewRegistry()

// Регистрация реальной реализации для конкретного типа узла
reg.Register("n8n-nodes-base.httpRequest", func(ctx context.Context, input registry.ActivityInput) (*registry.ActivityOutput, error) {
    // Реальная HTTP-логика
    return &registry.ActivityOutput{Data: ...}, nil
})

// Все неизвестные типы → NoOp (мок)
reg.SetFallback(activities.NoopActivity)
```

### Functional Options

| Option | Описание | По умолчанию |
|--------|----------|-------------|
| `WithDispatchConfig(dc)` | Маршрутизация узлов в child workflows | nil (все → Activity) |
| `WithRegistry(reg)` | Реестр Activity-обработчиков | NoOp fallback |
| `WithMaxLoopIterations(n)` | Предел итераций SplitInBatches | 1000 |
| `WithDefaultActivityTimeout(d)` | Таймаут для Activity | 60s |

## Тестовые сценарии

В `testdata/` — готовые JSON-фикстуры для проверки:

### simple_linear.json
```
ManualTrigger → Step 1 (NoOp) → Step 2 (NoOp)
```
Линейное выполнение, 3 узла.

### if_branch.json
```
ManualTrigger → If (status == "active") → True Branch / False Branch
```
Условное ветвление на 2 выхода.

### switch_branch.json
```
ManualTrigger → Switch → Active Handler / Pending Handler / Fallback Handler
```
Мульти-ветвление с 3 выходами.

### filter_set_pipeline.json
```
ManualTrigger → Filter (status == "active") → Set (add processed flag) → Result
                         ↓ (discarded)
                      Discarded
```
Data-pipeline: фильтрация + модификация полей. PinData: 3 items (2 active, 1 inactive).

### split_in_batches.json
```
ManualTrigger → SplitInBatches ──(done)──→ Results
                     ↑              │
                     │         (batch)
                     │              ↓
                     └── Process Batch (NoOp)
```
Цикл с батчами: 5 items, batchSize=2, 3 итерации.

## Работа с n8n

Docker Compose включает n8n-редактор на http://localhost:5678. Workflow из этого сценария:

1. Откройте n8n в браузере
2. Создайте workflow визуально (доступны все стандартные узлы)
3. Экспортируйте JSON: `...` меню → Download
4. Скопируйте JSON в `testdata/`
5. Запустите:
   ```bash
   docker compose exec worker /app run /data/<filename>.json
   ```
6. Откройте Temporal UI (http://localhost:8080) для просмотра результата

**Важно**: движок поддерживает только перечисленные выше logic-узлы нативно. Все остальные типы (HTTP Request, базы данных, API-интеграции) будут замоканы через `NoopActivity` — вернут входные данные без изменений. Это позволяет тестировать **структуру и логику** workflow без реальных подключений.

## Переменные окружения

| Переменная | По умолчанию | Описание |
|-----------|--------------|----------|
| `TEMPORAL_ADDRESS` | `localhost:7233` | Адрес Temporal сервера (host:port) |

## Структура проекта

```
n8ntemporal/
├── Dockerfile                       # Multi-stage сборка Go worker
├── docker-compose.yml               # 4 сервиса: Temporal, UI, n8n, worker
├── go.mod                           # github.com/n8n-temporal-go
├── cmd/
│   └── main.go                      # CLI: worker / run <file.json>
├── manifest/
│   ├── types.go                     # Go-структуры для n8n JSON
│   ├── parse.go                     # Десериализация + валидация
│   └── parse_test.go
├── dag/
│   ├── graph.go                     # Custom DiGraph (поддержка циклов)
│   ├── graph_test.go
│   ├── builder.go                   # Connections → DiGraph, back-edge detection
│   ├── builder_test.go
│   └── walker.go                    # BFS-обход с ready-queue, loop support
├── expr/
│   ├── resolver.go                  # Резолвер {{ $json, $node }} выражений
│   └── resolver_test.go
├── engine/
│   ├── workflow.go                  # Super Workflow — главный цикл интерпретатора
│   ├── options.go                   # EngineConfig, DispatchConfig, EngineOption
│   ├── register.go                  # RegisterEngine() — API интеграции
│   ├── dispatcher.go                # Классификация: Logic / Wait / ChildWorkflow / Activity
│   ├── state.go                     # ExecutionState: выходы узлов, статусы
│   ├── logic_nodes.go               # If, Switch, Merge, NoOp, Trigger
│   ├── logic_nodes_data.go          # Filter, Set, ItemLists, CompareDatasets
│   ├── logic_nodes_flow.go          # SplitInBatches, StopAndError
│   ├── engine_test.go
│   └── engine_v2_test.go
├── registry/
│   ├── registry.go                  # Реестр Activity: тип узла → Go-функция
│   └── registry_test.go
├── activities/
│   └── noop.go                      # Fallback no-op activity
├── worker/
│   └── worker.go                    # Standalone worker (делегирует в RegisterEngine)
└── testdata/
    ├── simple_linear.json           # Линейный: 3 узла
    ├── if_branch.json               # Ветвление: If → true/false
    ├── switch_branch.json           # Switch: 3 выхода + fallback
    ├── filter_set_pipeline.json     # Filter → Set pipeline
    └── split_in_batches.json        # SplitInBatches цикл
```

## Разработка и тестирование

```bash
go build ./...    # Компиляция
go test ./...     # 63+ unit-тестов
go vet ./...      # Статический анализ
```

## Ключевые файлы

| Файл | Назначение |
|------|-----------|
| `engine/workflow.go` | Super Workflow — ядро интерпретатора |
| `engine/register.go` | `RegisterEngine()` — API интеграции |
| `engine/options.go` | EngineConfig, DispatchConfig, functional options |
| `engine/dispatcher.go` | Классификация узлов (4 категории) |
| `engine/logic_nodes.go` | If / Switch / Merge / NoOp — чистые функции |
| `engine/logic_nodes_data.go` | Filter / Set / ItemLists / CompareDatasets |
| `engine/logic_nodes_flow.go` | SplitInBatches / StopAndError |
| `dag/graph.go` | Custom DiGraph с поддержкой циклов |
| `dag/builder.go` | Построение графа, back-edge detection |
| `dag/walker.go` | BFS-обход, loop-aware traversal |
| `expr/resolver.go` | Резолвер `{{ }}` выражений через gjson |
| `manifest/types.go` | Go-структуры для n8n JSON |
| `registry/registry.go` | Реестр Activity |
| `worker/worker.go` | Standalone Temporal worker |

## Tech Stack

- **Go 1.25** — язык реализации
- **`go.temporal.io/sdk`** — Temporal SDK
- **`github.com/tidwall/gjson`** — JSON path extraction для expression resolver
