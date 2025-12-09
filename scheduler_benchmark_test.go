package scheduler

import (
	"context"
	"sync/atomic"
	"testing"
	"time"
)

func BenchmarkScheduler_AddTask(b *testing.B) {
	var executed atomic.Int64
	f := func(ctx context.Context, data string) {
		executed.Add(1)
	}

	scheduler := NewScheduler(f)
	scheduler.Run()
	defer scheduler.Shutdown()

	now := time.Now()

	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		i := 0
		for pb.Next() {
			scheduler.AddTask(Entry[string]{
				ScheduledOn: now.Add(time.Duration(i) * time.Millisecond),
				Data:        "benchmark-task",
			})
			i++
		}
	})
}

func BenchmarkScheduler_InsertSorted(b *testing.B) {
	now := time.Now()
	queue := make([]Entry[string], 0, 1000)

	// Pre-populate queue with some entries
	for i := range 100 {
		queue = append(queue, Entry[string]{
			ScheduledOn: now.Add(time.Duration(i*10) * time.Millisecond),
			Data:        "existing-task",
		})
	}

	for i := 0; b.Loop(); i++ {
		newTask := Entry[string]{
			ScheduledOn: now.Add(time.Duration(i%1000) * time.Millisecond),
			Data:        "new-task",
		}
		queue, _ = insertSorted(queue, newTask)
	}
}

func BenchmarkScheduler_ExecutionThroughput(b *testing.B) {
	var executed atomic.Int64
	f := func(ctx context.Context, data string) {
		executed.Add(1)
	}

	scheduler := NewScheduler(f)
	scheduler.Run()
	defer scheduler.Shutdown()

	now := time.Now()

	for i := 0; b.Loop(); i++ {
		scheduler.AddTask(Entry[string]{
			ScheduledOn: now.Add(time.Duration(i%100) * time.Millisecond),
			Data:        "throughput-task",
		})
	}

	// Wait for all tasks to be processed
	for executed.Load() < int64(b.N) {
		time.Sleep(time.Millisecond)
	}
}

func BenchmarkScheduler_ConcurrentAddTask(b *testing.B) {
	var executed atomic.Int64
	f := func(ctx context.Context, data string) {
		executed.Add(1)
	}

	scheduler := NewScheduler(f)
	scheduler.Run()
	defer scheduler.Shutdown()

	now := time.Now()

	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		i := 0
		for pb.Next() {
			scheduler.AddTask(Entry[string]{
				ScheduledOn: now.Add(time.Duration(i) * time.Microsecond),
				Data:        "concurrent-task",
			})
			i++
		}
	})
}

func BenchmarkScheduler_ShowSchedule(b *testing.B) {
	f := func(ctx context.Context, data string) {}
	scheduler := NewScheduler(f)

	now := time.Now()
	// Pre-populate with many entries
	for i := range 1000 {
		scheduler.queue = append(scheduler.queue, Entry[string]{
			ScheduledOn: now.Add(time.Duration(i) * time.Millisecond),
			Data:        "scheduled-task",
		})
	}

	for b.Loop() {
		_ = scheduler.ShowSchedule()
	}
}

func BenchmarkScheduler_PauseUnpause(b *testing.B) {
	f := func(ctx context.Context, data string) {
		time.Sleep(time.Microsecond) // Minimal work
	}

	scheduler := NewScheduler(f)

	for b.Loop() {
		scheduler.Pause()
		scheduler.UnPause()
	}
}

func BenchmarkScheduler_QueueSizeScaling(b *testing.B) {
	sizes := []int{10, 100, 1000, 10000}

	for _, size := range sizes {
		b.Run("QueueSize"+string(rune(size)), func(b *testing.B) {
			var executed atomic.Int64
			f := func(ctx context.Context, data string) {
				executed.Add(1)
			}

			scheduler := NewScheduler(f)
			scheduler.Run()
			defer scheduler.Shutdown()

			now := time.Now()

			// Pre-populate queue
			for i := range size {
				scheduler.AddTask(Entry[string]{
					ScheduledOn: now.Add(time.Duration(i) * time.Hour), // Far future
					Data:        "background-task",
				})
			}

			// Wait for queue to stabilize
			time.Sleep(10 * time.Millisecond)

			b.ResetTimer()
			for i := 0; b.Loop(); i++ {
				scheduler.AddTask(Entry[string]{
					ScheduledOn: now.Add(time.Duration(i) * time.Millisecond),
					Data:        "benchmark-task",
				})
			}
		})
	}
}

func BenchmarkScheduler_MemoryAllocation(b *testing.B) {
	f := func(ctx context.Context, data string) {}
	scheduler := NewScheduler(f)

	now := time.Now()

	b.ReportAllocs()
	for i := 0; b.Loop(); i++ {
		task := Entry[string]{
			ScheduledOn: now.Add(time.Duration(i) * time.Millisecond),
			Data:        "memory-task",
		}
		scheduler.AddTask(task)
	}
}
