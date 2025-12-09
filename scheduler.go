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

type Entry[Data any] struct {
	ScheduledOn time.Time
	Data        Data
}

var (
	tracer = otel.Tracer("github.com/royalcat/scheduler")
	meter  = otel.Meter("github.com/royalcat/scheduler")
)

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

func (b *Scheduler[Data]) AddTask(task Entry[Data]) {
	if len(b.newTasks) == cap(b.newTasks) {
		b.log.Warn("new task queue is full, try increasing buffer size or speed up scheduled function", "length", len(b.newTasks))
	}

	b.newTasks <- task
}

func (b *Scheduler[Data]) ShowSchedule() []Entry[Data] {
	schedule := make([]Entry[Data], len(b.queue))
	copy(schedule, b.queue)
	return schedule
}

func (b *Scheduler[Data]) Pause() {
	b.pause.Lock()
}

func (b *Scheduler[Data]) UnPause() {
	b.pause.Unlock()
}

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

func (s *Scheduler[Data]) Shutdown() {
	close(s.stop)
}
