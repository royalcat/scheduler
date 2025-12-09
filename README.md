# Scheduler

A lightweight, efficient Go scheduler that uses a **minimum number of goroutines** to handle any amount of scheduled tasks. Built with simplicity and performance in mind.

## Features

- **Minimal Goroutine Usage**: Uses only 2 goroutines regardless of the number of scheduled tasks
- **Generic Support**: Works with any comparable data type
- **Sorted Queue**: Maintains tasks in a binary-sorted queue for O(log n) insertions
- **Duplicate Prevention**: Automatically prevents scheduling duplicate tasks
- **Pause/Resume**: Built-in support for pausing and resuming task execution
- **OpenTelemetry Integration**: Native tracing and metrics support
- **Configurable**: Customizable buffer sizes and logging

## Installation

```bash
go get github.com/royalcat/scheduler
```

## Quick Start

```go
package main

import (
    "context"
    "fmt"
    "time"

    "github.com/royalcat/scheduler"
)

func main() {
    // Create a scheduler with a task handler function
    s := scheduler.NewScheduler(func(ctx context.Context, data string) {
        fmt.Printf("Executing task: %s\n", data)
    })

    // Start the scheduler
    s.Run()
    defer s.Shutdown()

    // Schedule tasks
    s.AddTask(scheduler.Entry[string]{
        ScheduledOn: time.Now().Add(5 * time.Second),
        Data:        "task-1",
    })

    s.AddTask(scheduler.Entry[string]{
        ScheduledOn: time.Now().Add(2 * time.Second),
        Data:        "task-2",
    })

    // Wait for tasks to complete
    time.Sleep(10 * time.Second)
}
```

## How It Works

The scheduler maintains a sorted queue of tasks, ordered from furthest to nearest execution time. It uses only two goroutines:

1. **Scheduler Goroutine**: Monitors the queue and manages a single timer that waits for the next task
2. **Worker Goroutine**: Executes tasks as they become ready

When a new task is added:
- If the task's scheduled time has already passed, it's executed immediately
- If it's a duplicate of an existing task, it's ignored
- Otherwise, it's inserted into the sorted queue, and the timer is reset if necessary

## Observability

The scheduler integrates with OpenTelemetry for tracing and metrics.

### Tracing

Each task execution creates a span named `scheduler.task.exec`.

### Metrics

| Metric Name | Type | Description |
|-------------|------|-------------|
| `scheduler.queue.length` | Gauge | Current number of tasks in the queue |
| `scheduler.queue.cap` | Gauge | Current capacity of the queue slice |

## Performance

- **O(log n)** task insertion using binary search
- **O(1)** next task retrieval
- **Constant goroutine count** (2 goroutines) regardless of task count
- **Minimal allocations** during normal operation

## License

See LICENSE file for details.
