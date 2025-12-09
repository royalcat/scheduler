package scheduler

import (
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

func TestInsertSorted(t *testing.T) {
	require := require.New(t)

	start := time.Time{}.Add(10)
	startUuid := uuid.New()

	{
		nextUuid := uuid.New()
		queue := []Entry[uuid.UUID]{
			{
				ScheduledOn: start,
				Data:        startUuid,
			},
		}
		queue, last := insertSorted(queue, Entry[uuid.UUID]{
			ScheduledOn: start.Add(-1),
			Data:        nextUuid,
		})
		require.Len(queue, 2)
		require.True(last)
		require.Equal(nextUuid, queue[len(queue)-1].Data)
	}
	{
		lastUuid := uuid.New()
		queue := []Entry[uuid.UUID]{
			{
				ScheduledOn: start,
				Data:        startUuid,
			},
			{
				ScheduledOn: start.Add(-5),
				Data:        lastUuid,
			},
		}
		queue, last := insertSorted(queue, Entry[uuid.UUID]{
			ScheduledOn: start.Add(-1),
			Data:        uuid.New(),
		})
		require.Len(queue, 3)
		require.False(last)
		require.Equal(lastUuid, queue[len(queue)-1].Data)
	}
	{
		lastUuid := uuid.New()
		queue := []Entry[uuid.UUID]{
			{
				ScheduledOn: start,
				Data:        startUuid,
			},
		}
		queue, last := insertSorted(queue, Entry[uuid.UUID]{
			ScheduledOn: start,
			Data:        lastUuid,
		})
		require.Len(queue, 2)
		require.False(last)
		require.Equal(startUuid, queue[len(queue)-1].Data)
	}
}
