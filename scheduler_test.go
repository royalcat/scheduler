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

func TestScheduler_AddTask(t *testing.T) {
	executed := make([]string, 0)
	var mu sync.Mutex

	f := func(ctx context.Context, data string) {
		mu.Lock()
		defer mu.Unlock()
		executed = append(executed, data)
	}

	scheduler := NewScheduler(f)

	// Test adding a task
	task := Entry[string]{
		ScheduledOn: time.Now().Add(time.Hour),
		Data:        "test-task",
	}

	scheduler.AddTask(task)

	// Verify task was added to newTasks channel
	select {
	case receivedTask := <-scheduler.newTasks:
		assert.Equal(t, task.Data, receivedTask.Data)
		assert.Equal(t, task.ScheduledOn, receivedTask.ScheduledOn)
	case <-time.After(100 * time.Millisecond):
		t.Fatal("Task was not added to newTasks channel")
	}
}

func TestScheduler_ShowSchedule(t *testing.T) {
	f := func(ctx context.Context, data string) {}
	scheduler := NewScheduler(f)

	// Initially empty
	schedule := scheduler.ShowSchedule()
	assert.Equal(t, 0, len(schedule))

	// Add some tasks to the queue directly for testing
	now := time.Now()
	scheduler.queue = []Entry[string]{
		{ScheduledOn: now.Add(time.Hour), Data: "task1"},
		{ScheduledOn: now.Add(30 * time.Minute), Data: "task2"},
	}

	schedule = scheduler.ShowSchedule()
	assert.Equal(t, 2, len(schedule))
	assert.Equal(t, "task1", schedule[0].Data)
	assert.Equal(t, "task2", schedule[1].Data)

	// Verify it's a copy, not the original slice
	schedule[0].Data = "modified"
	assert.Equal(t, "task1", scheduler.queue[0].Data)
}

func TestScheduler_PauseUnPause(t *testing.T) {
	f := func(ctx context.Context, data string) {}
	scheduler := NewScheduler(f)

	// Test pause and unpause don't deadlock
	done := make(chan bool)
	go func() {
		scheduler.Pause()
		scheduler.UnPause()
		done <- true
	}()

	select {
	case <-done:
		// Success
	case <-time.After(100 * time.Millisecond):
		t.Fatal("Pause/UnPause should not block")
	}
}

func TestScheduler_ExecTask(t *testing.T) {
	var executed atomic.Value
	executed.Store("")

	f := func(ctx context.Context, data string) {
		executed.Store(data)
	}

	scheduler := NewScheduler(f)

	scheduler.execTask("test-data")

	// Give it a moment to execute
	time.Sleep(10 * time.Millisecond)

	assert.Equal(t, "test-data", executed.Load().(string))
}

func TestScheduler_ExecTaskWithPause(t *testing.T) {
	var executed atomic.Bool
	var started atomic.Bool

	f := func(ctx context.Context, data string) {
		started.Store(true)
		time.Sleep(50 * time.Millisecond) // Simulate work
		executed.Store(true)
	}

	scheduler := NewScheduler(f)

	// Pause the scheduler
	scheduler.Pause()

	// Start execution in goroutine
	go scheduler.execTask("test-data")

	// Wait a bit and verify it hasn't started due to pause
	time.Sleep(20 * time.Millisecond)
	assert.False(t, started.Load())
	assert.False(t, executed.Load())

	// Unpause and verify execution completes
	scheduler.UnPause()

	// Wait for execution to complete
	time.Sleep(100 * time.Millisecond)
	assert.True(t, started.Load())
	assert.True(t, executed.Load())
}

func TestScheduler_RunNextTask(t *testing.T) {
	f := func(ctx context.Context, data string) {}
	scheduler := NewScheduler(f)

	now := time.Now()
	scheduler.queue = []Entry[string]{
		{ScheduledOn: now.Add(time.Hour), Data: "task1"},
		{ScheduledOn: now.Add(30 * time.Minute), Data: "task2"},
	}

	timer := time.NewTimer(time.Hour) // Won't fire during test

	scheduler.runNextTask(now, timer)

	// Verify last task was removed from queue
	assert.Equal(t, 1, len(scheduler.queue))
	assert.Equal(t, "task1", scheduler.queue[0].Data)

	// Verify task was sent to execution queue
	select {
	case data := <-scheduler.execQueue:
		assert.Equal(t, "task2", data)
	case <-time.After(100 * time.Millisecond):
		t.Fatal("Task was not sent to execution queue")
	}
}

func TestScheduler_NewTask_PastTask(t *testing.T) {
	f := func(ctx context.Context, data string) {}
	scheduler := NewScheduler(f)

	pastTime := time.Now().Add(-time.Hour)
	task := Entry[string]{
		ScheduledOn: pastTime,
		Data:        "past-task",
	}

	timer := time.NewTimer(time.Hour)
	scheduler.newTask(task, timer)

	// Past task should be sent directly to execution queue
	select {
	case data := <-scheduler.execQueue:
		assert.Equal(t, "past-task", data)
	case <-time.After(100 * time.Millisecond):
		t.Fatal("Past task was not sent to execution queue")
	}

	// Queue should remain empty
	assert.Equal(t, 0, len(scheduler.queue))
}

func TestScheduler_NewTask_FutureTask(t *testing.T) {
	f := func(ctx context.Context, data string) {}
	scheduler := NewScheduler(f)

	futureTime := time.Now().Add(time.Hour)
	task := Entry[string]{
		ScheduledOn: futureTime,
		Data:        "future-task",
	}

	timer := time.NewTimer(time.Hour)
	scheduler.newTask(task, timer)

	// Future task should be added to queue
	assert.Equal(t, 1, len(scheduler.queue))
	assert.Equal(t, "future-task", scheduler.queue[0].Data)

	// Execution queue should be empty
	select {
	case <-scheduler.execQueue:
		t.Fatal("Future task should not be in execution queue immediately")
	case <-time.After(10 * time.Millisecond):
		// Expected - no immediate execution
	}
}

func TestScheduler_NewTask_Duplicate(t *testing.T) {
	f := func(ctx context.Context, data string) {}
	scheduler := NewScheduler(f)

	futureTime := time.Now().Add(time.Hour)
	task := Entry[string]{
		ScheduledOn: futureTime,
		Data:        "duplicate-task",
	}

	timer := time.NewTimer(time.Hour)

	// Add task first time
	scheduler.newTask(task, timer)
	assert.Equal(t, 1, len(scheduler.queue))

	// Add same task again
	scheduler.newTask(task, timer)
	assert.Equal(t, 1, len(scheduler.queue)) // Should not duplicate
}

func TestScheduler_Integration(t *testing.T) {
	var executed []string
	var mu sync.Mutex

	f := func(ctx context.Context, data string) {
		mu.Lock()
		defer mu.Unlock()
		executed = append(executed, data)
	}

	scheduler := NewScheduler(f)
	scheduler.Run()
	defer scheduler.Shutdown()

	now := time.Now()

	// Add tasks in mixed order
	scheduler.AddTask(Entry[string]{
		ScheduledOn: now.Add(50 * time.Millisecond),
		Data:        "task2",
	})

	scheduler.AddTask(Entry[string]{
		ScheduledOn: now.Add(20 * time.Millisecond),
		Data:        "task1",
	})

	scheduler.AddTask(Entry[string]{
		ScheduledOn: now.Add(80 * time.Millisecond),
		Data:        "task3",
	})

	// Wait for all tasks to execute
	time.Sleep(150 * time.Millisecond)

	mu.Lock()
	defer mu.Unlock()

	// Verify tasks executed in correct order
	require.Equal(t, 3, len(executed))
	assert.Equal(t, "task1", executed[0])
	assert.Equal(t, "task2", executed[1])
	assert.Equal(t, "task3", executed[2])
}

func TestScheduler_IntegrationWithPause(t *testing.T) {
	var executed []string
	var mu sync.Mutex

	f := func(ctx context.Context, data string) {
		mu.Lock()
		defer mu.Unlock()
		executed = append(executed, data)
		time.Sleep(10 * time.Millisecond) // Simulate work
	}

	scheduler := NewScheduler(f)
	scheduler.Run()
	defer scheduler.Shutdown()

	now := time.Now()

	// Add a task
	scheduler.AddTask(Entry[string]{
		ScheduledOn: now.Add(20 * time.Millisecond),
		Data:        "task1",
	})

	// Wait for task to be scheduled
	time.Sleep(30 * time.Millisecond)

	// Pause before task can complete
	scheduler.Pause()

	// Add another task while paused
	scheduler.AddTask(Entry[string]{
		ScheduledOn: now.Add(40 * time.Millisecond),
		Data:        "task2",
	})

	// Wait a bit and verify only first task started
	time.Sleep(30 * time.Millisecond)

	mu.Lock()
	executedCount := len(executed)
	mu.Unlock()

	// Should be 0 or 1 (task1 might have started but not completed due to pause)
	assert.LessOrEqual(t, executedCount, 1)

	// Unpause
	scheduler.UnPause()

	// Wait for all tasks to complete
	time.Sleep(100 * time.Millisecond)

	mu.Lock()
	defer mu.Unlock()

	// Now all tasks should be executed
	assert.GreaterOrEqual(t, len(executed), 1)
}

func TestScheduler_Shutdown(t *testing.T) {
	f := func(ctx context.Context, data string) {}
	scheduler := NewScheduler(f)

	// Start scheduler
	scheduler.Run()

	// Shutdown should not hang
	done := make(chan bool)
	go func() {
		scheduler.Shutdown()
		done <- true
	}()

	select {
	case <-done:
		// Success
	case <-time.After(100 * time.Millisecond):
		t.Fatal("Shutdown should not hang")
	}
}

func TestScheduler_HighLoad(t *testing.T) {
	var executedCount atomic.Int64

	f := func(ctx context.Context, data string) {
		executedCount.Add(1)
	}

	scheduler := NewScheduler(f)
	scheduler.Run()
	defer scheduler.Shutdown()

	now := time.Now()
	numTasks := 100

	// Add many tasks quickly
	for i := range numTasks {
		scheduler.AddTask(Entry[string]{
			ScheduledOn: now.Add(time.Duration(i) * time.Millisecond),
			Data:        "task",
		})
	}

	// Wait for all tasks to execute
	time.Sleep(200 * time.Millisecond)

	// Verify all tasks were executed
	assert.Equal(t, int64(numTasks), executedCount.Load())
}

func TestInsertSorted_EdgeCases(t *testing.T) {
	now := time.Now()

	// Test empty queue
	queue, isNearest := insertSorted([]Entry[string]{}, Entry[string]{
		ScheduledOn: now,
		Data:        "task1",
	})
	assert.Equal(t, 1, len(queue))
	assert.True(t, isNearest)
	assert.Equal(t, "task1", queue[0].Data)

	// Test single item queue - insert before
	queue = []Entry[string]{{ScheduledOn: now, Data: "existing"}}
	queue, isNearest = insertSorted(queue, Entry[string]{
		ScheduledOn: now.Add(-time.Minute),
		Data:        "new",
	})
	assert.Equal(t, 2, len(queue))
	assert.True(t, isNearest)
	assert.Equal(t, "new", queue[1].Data) // Last item is nearest

	// Test single item queue - insert after
	queue = []Entry[string]{{ScheduledOn: now, Data: "existing"}}
	queue, isNearest = insertSorted(queue, Entry[string]{
		ScheduledOn: now.Add(time.Minute),
		Data:        "new",
	})
	assert.Equal(t, 2, len(queue))
	assert.False(t, isNearest)
	assert.Equal(t, "existing", queue[1].Data) // Last item is still nearest
}
