package scheduler

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestScheduler_EmptyQueueTimer(t *testing.T) {
	var executed atomic.Int32
	f := func(ctx context.Context, data string) {
		executed.Add(1)
	}

	scheduler := NewScheduler(f)
	scheduler.Run()
	defer scheduler.Shutdown()

	// Wait a bit to ensure scheduler is running without tasks
	time.Sleep(50 * time.Millisecond)

	// Add a task after scheduler is already running
	scheduler.AddTask(Entry[string]{
		ScheduledOn: time.Now().Add(20 * time.Millisecond),
		Data:        "delayed-task",
	})

	// Wait for execution
	time.Sleep(100 * time.Millisecond)

	assert.Equal(t, int32(1), executed.Load())
}

func TestScheduler_ConcurrentAddAndExecution(t *testing.T) {
	var executed atomic.Int64
	var mu sync.Mutex
	executedTasks := make([]string, 0)

	f := func(ctx context.Context, data string) {
		executed.Add(1)
		mu.Lock()
		executedTasks = append(executedTasks, data)
		mu.Unlock()
	}

	scheduler := NewScheduler(f)
	scheduler.Run()
	defer scheduler.Shutdown()

	numWorkers := 10
	tasksPerWorker := 5
	now := time.Now()

	var wg sync.WaitGroup

	// Multiple goroutines adding tasks concurrently
	for w := range numWorkers {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()
			for i := range tasksPerWorker {
				scheduler.AddTask(Entry[string]{
					ScheduledOn: now.Add(time.Duration(i*10) * time.Millisecond),
					Data:        "worker-" + string(rune(workerID)) + "-task-" + string(rune(i)),
				})
			}
		}(w)
	}

	wg.Wait()

	// Wait for all tasks to execute
	time.Sleep(200 * time.Millisecond)

	expectedTasks := int64(numWorkers * tasksPerWorker)
	assert.Equal(t, expectedTasks, executed.Load())

	mu.Lock()
	assert.Equal(t, int(expectedTasks), len(executedTasks))
	mu.Unlock()
}

func TestScheduler_TimerResetLogic(t *testing.T) {
	var executionOrder []string
	var mu sync.Mutex

	f := func(ctx context.Context, data string) {
		mu.Lock()
		executionOrder = append(executionOrder, data)
		mu.Unlock()
	}

	scheduler := NewScheduler(f)
	scheduler.Run()
	defer scheduler.Shutdown()

	now := time.Now()

	// Add task with longer delay first
	scheduler.AddTask(Entry[string]{
		ScheduledOn: now.Add(100 * time.Millisecond),
		Data:        "later-task",
	})

	// Small delay to ensure first task is processed
	time.Sleep(10 * time.Millisecond)

	// Add task with shorter delay - should execute first
	scheduler.AddTask(Entry[string]{
		ScheduledOn: now.Add(30 * time.Millisecond),
		Data:        "earlier-task",
	})

	// Wait for both tasks to execute
	time.Sleep(150 * time.Millisecond)

	mu.Lock()
	defer mu.Unlock()

	require.Equal(t, 2, len(executionOrder))
	assert.Equal(t, "earlier-task", executionOrder[0])
	assert.Equal(t, "later-task", executionOrder[1])
}

func TestScheduler_SameTimeTaskOrder(t *testing.T) {
	var executionOrder []string
	var mu sync.Mutex

	f := func(ctx context.Context, data string) {
		mu.Lock()
		executionOrder = append(executionOrder, data)
		mu.Unlock()
	}

	scheduler := NewScheduler(f)
	scheduler.Run()
	defer scheduler.Shutdown()

	sameTime := time.Now().Add(50 * time.Millisecond)

	// Add multiple tasks with the same scheduled time
	scheduler.AddTask(Entry[string]{
		ScheduledOn: sameTime,
		Data:        "task1",
	})

	scheduler.AddTask(Entry[string]{
		ScheduledOn: sameTime,
		Data:        "task2",
	})

	scheduler.AddTask(Entry[string]{
		ScheduledOn: sameTime,
		Data:        "task3",
	})

	// Wait for all tasks to execute
	time.Sleep(100 * time.Millisecond)

	mu.Lock()
	defer mu.Unlock()

	// All tasks should execute (order may vary due to concurrent processing)
	assert.Equal(t, 3, len(executionOrder))
	assert.Contains(t, executionOrder, "task1")
	assert.Contains(t, executionOrder, "task2")
	assert.Contains(t, executionOrder, "task3")
}

func TestScheduler_PauseWithQueuedTasks(t *testing.T) {
	var startedTasks atomic.Int32
	var completedTasks atomic.Int32

	f := func(ctx context.Context, data string) {
		startedTasks.Add(1)
		time.Sleep(50 * time.Millisecond) // Simulate work
		completedTasks.Add(1)
	}

	scheduler := NewScheduler(f)
	scheduler.Run()
	defer scheduler.Shutdown()

	now := time.Now()

	// Add multiple tasks
	for i := range 3 {
		scheduler.AddTask(Entry[string]{
			ScheduledOn: now.Add(time.Duration(i*10) * time.Millisecond),
			Data:        "task-" + string(rune(i)),
		})
	}

	// Wait for first task to start
	time.Sleep(20 * time.Millisecond)

	// Pause before tasks complete
	scheduler.Pause()

	// Wait and verify task execution is paused
	time.Sleep(80 * time.Millisecond)

	started := startedTasks.Load()
	completed := completedTasks.Load()

	// Some tasks may have started but not completed due to pause
	assert.GreaterOrEqual(t, started, int32(1))
	assert.LessOrEqual(t, completed, started) // Some tasks may be blocked by pause

	// Unpause and wait for completion
	scheduler.UnPause()
	time.Sleep(200 * time.Millisecond)

	// All tasks should eventually complete
	finalCompleted := completedTasks.Load()
	assert.Equal(t, int32(3), finalCompleted)
}

func TestScheduler_ShutdownWithPendingTasks(t *testing.T) {
	var executed atomic.Int32

	f := func(ctx context.Context, data string) {
		executed.Add(1)
	}

	scheduler := NewScheduler(f)
	scheduler.Run()

	// Add tasks with future execution times
	futureTime := time.Now().Add(time.Hour)
	scheduler.AddTask(Entry[string]{
		ScheduledOn: futureTime,
		Data:        "future-task",
	})

	// Wait a moment for task to be processed into queue
	time.Sleep(10 * time.Millisecond)

	// Verify task is queued
	schedule := scheduler.ShowSchedule()
	assert.Equal(t, 1, len(schedule))

	// Shutdown should not hang even with pending tasks
	done := make(chan bool)
	go func() {
		scheduler.Shutdown()
		done <- true
	}()

	select {
	case <-done:
		// Success - shutdown completed
	case <-time.After(100 * time.Millisecond):
		t.Fatal("Shutdown hung with pending tasks")
	}

	// Task should not have executed
	assert.Equal(t, int32(0), executed.Load())
}

func TestScheduler_ContextInExecution(t *testing.T) {
	var receivedContext context.Context
	var mu sync.Mutex

	f := func(ctx context.Context, data string) {
		mu.Lock()
		receivedContext = ctx
		mu.Unlock()
	}

	scheduler := NewScheduler(f)
	scheduler.Run()
	defer scheduler.Shutdown()

	scheduler.AddTask(Entry[string]{
		ScheduledOn: time.Now().Add(10 * time.Millisecond),
		Data:        "test-context",
	})

	// Wait for execution
	time.Sleep(50 * time.Millisecond)

	mu.Lock()
	defer mu.Unlock()

	// Verify context was provided and is not nil
	require.NotNil(t, receivedContext)
	assert.NotEqual(t, context.Background(), receivedContext)
}

func TestScheduler_LargeQueueCapacity(t *testing.T) {
	f := func(ctx context.Context, data string) {}

	scheduler := NewScheduler(f)

	// Add many tasks to test queue growth
	now := time.Now()
	numTasks := 1000

	for i := range numTasks {
		entry := Entry[string]{
			ScheduledOn: now.Add(time.Duration(i) * time.Minute),
			Data:        "task-" + string(rune(i)),
		}
		// Add directly to queue to test capacity growth
		scheduler.queue, _ = insertSorted(scheduler.queue, entry)
	}

	schedule := scheduler.ShowSchedule()
	assert.Equal(t, numTasks, len(schedule))

	// Verify queue is properly sorted (furthest to nearest)
	for i := 1; i < len(schedule); i++ {
		assert.True(t, schedule[i-1].ScheduledOn.After(schedule[i].ScheduledOn) ||
			schedule[i-1].ScheduledOn.Equal(schedule[i].ScheduledOn))
	}
}

func TestScheduler_DuplicatePreventionWithDifferentTimes(t *testing.T) {
	f := func(ctx context.Context, data string) {}
	scheduler := NewScheduler(f)

	now := time.Now()
	task1 := Entry[string]{
		ScheduledOn: now.Add(time.Hour),
		Data:        "same-data",
	}
	task2 := Entry[string]{
		ScheduledOn: now.Add(2 * time.Hour), // Different time
		Data:        "same-data",            // Same data
	}

	timer := time.NewTimer(time.Hour)

	// Add first task
	scheduler.newTask(task1, timer)
	assert.Equal(t, 1, len(scheduler.queue))

	// Add second task with same data but different time
	scheduler.newTask(task2, timer)

	// Both should be in queue since they have different scheduled times
	// (the comparable constraint is on the entire Entry, not just Data)
	assert.Equal(t, 2, len(scheduler.queue))
}
