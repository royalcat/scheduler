// Package scheduler provides a lightweight, efficient task scheduler that uses
// a minimum number of goroutines to handle any amount of scheduled tasks.
//
// The scheduler maintains a sorted queue of tasks and uses only two goroutines:
// one for managing the schedule and timer, and one for executing tasks.
// This design ensures efficient resource usage regardless of how many tasks are scheduled.
//
// Basic usage:
//
//	s := scheduler.NewScheduler(func(ctx context.Context, data string) {
//	    fmt.Printf("Executing task: %s\n", data)
//	})
//	s.Run()
//	defer s.Shutdown()
//
//	s.AddTask(scheduler.Entry[string]{
//	    ScheduledOn: time.Now().Add(5 * time.Second),
//	    Data:        "my-task",
//	})
package scheduler

import (
	"context"
	"log/slog"
	"slices"
	"sync"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/metric"
)

// Entry represents a scheduled task entry containing the scheduled execution time
// and the associated data that will be passed to the handler function.
type Entry[Data any] struct {
	// ScheduledOn specifies when the task should be executed.
	// If this time is in the past when AddTask is called, the task executes immediately.
	ScheduledOn time.Time

	// Data is the payload passed to the handler function when the task executes.
	Data Data
}

var (
	tracer = otel.Tracer("github.com/royalcat/scheduler")
	meter  = otel.Meter("github.com/royalcat/scheduler")
)

// Scheduler manages scheduled task execution using a minimal number of goroutines.
// It maintains an internal sorted queue and executes tasks at their scheduled times.
//
// The Data type parameter must be comparable to enable duplicate task detection.
// Duplicate tasks (same ScheduledOn time and Data) are automatically ignored.
//
// The scheduler is safe for concurrent use from multiple goroutines.
type Scheduler[Data comparable] struct {
	// sorted from last to complete to earliest to complete, timer should wait for time in last element
	queue    []Entry[Data]
	newTasks chan Entry[Data]
	stop     chan struct{}

	f         func(ctx context.Context, data Data)
	execQueue chan Data
	pause     sync.Mutex

	log *slog.Logger
}

// NewScheduler creates a new Scheduler instance with the given handler function and options.
//
// The handler function f is called for each task when its scheduled time arrives.
// It receives a context (with OpenTelemetry tracing span) and the task's data.
// The handler is executed synchronously; long-running handlers will block subsequent tasks.
//
// Available options:
//   - WithLogger: Sets a custom *slog.Logger for the scheduler
//   - WithBufferSize: Sets the internal channel buffer size (default: 100)
//
// Example:
//
//	s := scheduler.NewScheduler(func(ctx context.Context, taskID string) {
//	    log.Printf("Processing task: %s", taskID)
//	}, scheduler.WithBufferSize(500))
func NewScheduler[Data comparable](f func(ctx context.Context, data Data), opts ...Option) *Scheduler[Data] {
	options := defaultOptions()
	for _, opt := range opts {
		if opt == nil {
			continue
		}
		opt.apply(options)
	}

	s := &Scheduler[Data]{
		queue:     make([]Entry[Data], 0, 1),
		f:         f,
		execQueue: make(chan Data, options.bufferSize),
		newTasks:  make(chan Entry[Data], options.bufferSize),
		stop:      make(chan struct{}),
		log:       options.logger,
	}
	return s
}

// AddTask schedules a new task for execution.
//
// Behavior:
//   - If the task's ScheduledOn time is in the past, the task is executed immediately
//   - Duplicate tasks (same ScheduledOn and Data) are silently ignored
//   - If the internal buffer is full, a warning is logged but the call will block
//     until space is available
//
// This method is safe for concurrent use from multiple goroutines.
//
// Example:
//
//	s.AddTask(scheduler.Entry[string]{
//	    ScheduledOn: time.Now().Add(1 * time.Hour),
//	    Data:        "hourly-task",
//	})
func (b *Scheduler[Data]) AddTask(task Entry[Data]) {
	if len(b.newTasks) == cap(b.newTasks) {
		b.log.Warn("new task queue is full, try increasing buffer size or speed up scheduled function", "length", len(b.newTasks))
	}

	b.newTasks <- task
}

// ShowSchedule returns a copy of all currently scheduled tasks.
//
// The returned slice is sorted from furthest to nearest execution time
// (i.e., the last element is the next task to be executed).
//
// This method returns a copy to prevent race conditions; modifications
// to the returned slice do not affect the scheduler's internal state.
//
// Example:
//
//	tasks := s.ShowSchedule()
//	for _, task := range tasks {
//	    fmt.Printf("Task %v scheduled for %s\n", task.Data, task.ScheduledOn)
//	}
func (b *Scheduler[Data]) ShowSchedule() []Entry[Data] {
	schedule := make([]Entry[Data], len(b.queue))
	copy(schedule, b.queue)
	return schedule
}

// Pause suspends task execution.
//
// Tasks will continue to be scheduled and queued, but no new tasks will begin
// execution until UnPause is called. If a task is currently executing when
// Pause is called, the pause takes effect after that task completes.
//
// Call UnPause to resume execution.
//
// Example:
//
//	s.Pause()
//	// ... perform maintenance ...
//	s.UnPause()
func (b *Scheduler[Data]) Pause() {
	b.pause.Lock()
}

// UnPause resumes task execution after a Pause.
//
// Warning: Calling UnPause without a corresponding Pause will cause a panic
// (attempting to unlock an unlocked mutex).
func (b *Scheduler[Data]) UnPause() {
	b.pause.Unlock()
}

// Run starts the scheduler's goroutines and begins processing tasks.
//
// This method spawns two goroutines:
//   - A scheduler goroutine that manages the queue and timer
//   - A worker goroutine that executes tasks
//
// Run is non-blocking and returns immediately. Call Shutdown to stop
// the scheduler gracefully.
//
// OpenTelemetry metrics are registered when Run is called:
//   - scheduler.queue.length: Current number of tasks in the queue
//   - scheduler.queue.cap: Current capacity of the queue slice
//
// Example:
//
//	s := scheduler.NewScheduler(handler)
//	s.Run()
//	defer s.Shutdown()
func (b *Scheduler[Data]) Run() {
	log := b.log.With("function", "Run")

	_, err := meter.Int64ObservableGauge("scheduler.queue.length",
		metric.WithDescription("entries currently in schedule"),
		metric.WithUnit("{Count}"),
		metric.WithInt64Callback(func(_ context.Context, io metric.Int64Observer) error {
			io.Observe(int64(len(b.queue)))
			return nil
		}),
	)
	if err != nil {
		log.Error("failed to initialize metric", "name", "scheduler.queue.length", "error", err)
	}

	_, err = meter.Int64ObservableGauge("scheduler.queue.cap",
		metric.WithDescription("entries currently in schedule"),
		metric.WithUnit("{Count}"),
		metric.WithInt64Callback(func(_ context.Context, io metric.Int64Observer) error {
			io.Observe(int64(cap(b.queue)))
			return nil
		}),
	)
	if err != nil {
		log.Error("failed to initialize metric", "name", "scheduler.queue.cap", "error", err)
	}

	// scheduler
	go func() {
		var nextTaskTimer *time.Timer
		if len(b.queue) > 0 {
			nextTaskTimer = time.NewTimer(time.Until(b.queue[len(b.queue)-1].ScheduledOn))
		} else { // disabling the timer if no tasks in queue
			nextTaskTimer = time.NewTimer(1)
			<-nextTaskTimer.C
		}

		for {
			select {
			case now := <-nextTaskTimer.C:
				b.runNextTask(now, nextTaskTimer)
			case newTask := <-b.newTasks:
				b.newTask(newTask, nextTaskTimer)
			case <-b.stop:
				return
			}
		}
	}()

	// worker
	go func() {
		for {
			select {
			case data := <-b.execQueue:
				b.execTask(data)
			case <-b.stop:
				return
			}
		}
	}()
}

func (b *Scheduler[Data]) execTask(data Data) {
	ctx, span := tracer.Start(context.Background(), "scheduler.task.exec")
	defer span.End()
	b.pause.Lock()
	defer b.pause.Unlock()

	b.f(ctx, data)

}

func (b *Scheduler[Data]) runNextTask(_ time.Time, nextTaskTimer *time.Timer) {
	task := b.queue[len(b.queue)-1]
	b.execQueue <- task.Data
	b.queue = b.queue[:len(b.queue)-1]
	if len(b.queue) > 0 {
		nextTaskTimer.Reset(time.Until(b.queue[len(b.queue)-1].ScheduledOn))
	}
}

func (b *Scheduler[Data]) newTask(newTask Entry[Data], timer *time.Timer) {
	if newTask.ScheduledOn.Before(time.Now()) { // таска уже должна была быть выполнена, запускаем сразу
		b.execQueue <- newTask.Data
		return
	}

	if !slices.Contains(b.queue, newTask) { // таски не дублируется, добавляем в очередь и презапускам таймер (если она ближайшая)
		var nearestTask bool
		b.queue, nearestTask = insertSorted(b.queue, newTask)
		if nearestTask {
			toNextTask := time.Until(b.queue[len(b.queue)-1].ScheduledOn)
			timer.Stop()
			timer.Reset(toNextTask)
		}
		return
	}
}

func insertSorted[Data any](queue []Entry[Data], newTask Entry[Data]) ([]Entry[Data], bool) {
	i, _ := slices.BinarySearchFunc(queue, newTask, func(bt1, bt2 Entry[Data]) int {
		return -1 * bt1.ScheduledOn.Compare(bt2.ScheduledOn)
	})

	if i >= len(queue) {
		return append(queue, newTask), true
	}

	return slices.Insert(queue, i, newTask), false
}

// Shutdown gracefully stops the scheduler.
//
// This method signals both the scheduler and worker goroutines to exit.
// Pending tasks in the queue will NOT be executed after shutdown.
// Tasks currently in execution will complete before the goroutines exit.
//
// After Shutdown is called, the scheduler should not be reused.
func (s *Scheduler[Data]) Shutdown() {
	close(s.stop)
}
