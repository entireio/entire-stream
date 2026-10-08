package streamobserver

import (
	"testing"
	"time"
)

func TestQuietSessionsHaveNoReadTimer(t *testing.T) {
	t.Parallel()
	for _, partial := range []bool{false, true} {
		now := time.Unix(1, 0)
		w := &watched{}
		sessions := map[string]*watched{"s": w}
		w.wake(now)
		// Even an indefinitely incomplete record must not leave a polling loop.
		reads := 0
		for !nextReadTime(sessions).IsZero() {
			reads++
			if reads > 5 {
				t.Fatal("idle session kept polling")
			}
			now = w.nextRead
			w.afterRead(now, readResult{partial: partial})
		}
		if reads != 4 {
			t.Fatalf("settling reads=%d want 4", reads)
		}
		later := now.Add(48 * time.Hour)
		w.wake(later)
		if !w.nextRead.Equal(later.Add(readDelay)) {
			t.Fatal("new event did not wake a dormant session")
		}
	}
}

func TestBurstDoesNotStarveReadAndBusyWakeIsNotLost(t *testing.T) {
	t.Parallel()
	now := time.Unix(1, 0)
	w := &watched{}
	w.wake(now)
	first := w.nextRead
	for range 100 {
		now = now.Add(time.Millisecond)
		w.wake(now)
	}
	if !w.nextRead.Equal(first) {
		t.Fatal("burst postponed pending read")
	}
	// A read takes longer than the retry window. A notification received during
	// that read remains queued and wake runs afterwards on the same event loop.
	now = now.Add(10 * time.Second)
	w.afterRead(now, readResult{})
	if !w.nextRead.IsZero() {
		t.Fatal("unexpected idle timer")
	}
	w.wake(now)
	if w.nextRead.IsZero() {
		t.Fatal("busy notification lost")
	}
}

func TestBacklogDrainsWithoutAnotherEvent(t *testing.T) {
	t.Parallel()
	now := time.Unix(1, 0)
	w := &watched{}
	w.wake(now)
	now = now.Add(time.Minute)
	w.afterRead(now, readResult{more: true, advanced: true})
	if w.nextRead.IsZero() {
		t.Fatal("dropped backlog")
	}
	w.afterRead(now.Add(2*time.Second), readResult{})
	if !w.nextRead.IsZero() {
		t.Fatal("completed backlog left permanent timer")
	}
	w.ended = true
	w.wake(now.Add(time.Hour))
	if !w.nextRead.IsZero() {
		t.Fatal("closed session was woken")
	}
}
