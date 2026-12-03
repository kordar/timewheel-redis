package timewheelredis_test

import (
	"context"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/kordar/timewheel"
	timewheelredis "github.com/kordar/timewheel-redis"
	"github.com/redis/go-redis/v9"
)

func newTestStore(t *testing.T, prefix string) (*timewheelredis.Store, *redis.Client) {
	t.Helper()
	mr := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	s, err := timewheelredis.New(rdb, timewheelredis.WithPrefix(prefix))
	if err != nil {
		t.Fatal(err)
	}
	return s, rdb
}

func TestNewRequiresClient(t *testing.T) {
	if _, err := timewheelredis.New(nil); err == nil {
		t.Fatal("expected error")
	}
}

func TestSaveLoadRoundTrip(t *testing.T) {
	s, _ := newTestStore(t, "timewheel:test:")
	ctx := context.Background()

	want := &timewheel.Task{
		Key:       "orders:1001",
		Value:     map[string]any{"order": 1001, "op": "close"},
		Type:      timewheel.TaskPeriodic,
		Deadline:  time.Now().Add(time.Minute).UTC().Truncate(time.Millisecond),
		Interval:  30 * time.Second,
		Count:     5,
		Fired:     2,
		CreatedAt: time.Now().UTC().Truncate(time.Second),
		UpdatedAt: time.Now().UTC().Truncate(time.Second),
	}
	if err := s.Save(ctx, want); err != nil {
		t.Fatal(err)
	}
	tasks, err := s.Load(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(tasks) != 1 {
		t.Fatalf("expected 1 task, got %d", len(tasks))
	}
	got := tasks[0]
	if got.Key != want.Key || got.Type != want.Type ||
		got.Deadline.UnixNano() != want.Deadline.UnixNano() ||
		got.Interval != want.Interval || got.Count != want.Count || got.Fired != want.Fired {
		t.Fatalf("roundtrip mismatch:\nwant %+v\ngot  %+v", want, got)
	}
}

func TestRemove(t *testing.T) {
	s, _ := newTestStore(t, "timewheel:test:")
	ctx := context.Background()

	if err := s.Save(ctx, &timewheel.Task{Key: "k", Value: 1, Type: timewheel.TaskOnce, Deadline: time.Now().Add(time.Minute)}); err != nil {
		t.Fatal(err)
	}
	if err := s.Remove(ctx, "k"); err != nil {
		t.Fatal(err)
	}
	if err := s.Remove(ctx, "missing"); err != nil {
		t.Fatal(err)
	}
	tasks, err := s.Load(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(tasks) != 0 {
		t.Fatalf("expected 0 tasks, got %d", len(tasks))
	}
}

func TestPrefixIsolation(t *testing.T) {
	mr := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	ctx := context.Background()

	a, err := timewheelredis.New(rdb, timewheelredis.WithPrefix("timewheel:orders:"))
	if err != nil {
		t.Fatal(err)
	}
	b, err := timewheelredis.New(rdb, timewheelredis.WithPrefix("timewheel:alerts:"))
	if err != nil {
		t.Fatal(err)
	}

	deadline := time.Now().Add(time.Minute)
	if err := a.Save(ctx, &timewheel.Task{Key: "k1", Type: timewheel.TaskOnce, Deadline: deadline}); err != nil {
		t.Fatal(err)
	}
	if err := b.Save(ctx, &timewheel.Task{Key: "k2", Type: timewheel.TaskOnce, Deadline: deadline}); err != nil {
		t.Fatal(err)
	}

	tasksA, err := a.Load(ctx)
	if err != nil {
		t.Fatal(err)
	}
	tasksB, err := b.Load(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(tasksA) != 1 || tasksA[0].Key != "k1" {
		t.Fatalf("expected only k1 in prefix orders, got %+v", tasksA)
	}
	if len(tasksB) != 1 || tasksB[0].Key != "k2" {
		t.Fatalf("expected only k2 in prefix alerts, got %+v", tasksB)
	}
}

func TestWheelIntegration(t *testing.T) {
	s, _ := newTestStore(t, "timewheel:test:")
	ctx := context.Background()

	fn := make(chan string, 16)
	tw := timewheel.New(
		timewheel.WithInterval(10*time.Millisecond),
		timewheel.WithSlots(60),
		timewheel.WithCallback(func(key string, _ any) { fn <- key }),
		timewheel.WithStore(s),
	)
	if err := tw.SetEvery("ping", 1, 30*time.Millisecond, 2); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 2; i++ {
		select {
		case <-fn:
		case <-time.After(time.Second):
			t.Fatal("expected fire")
		}
	}
	tw.Stop()
	tasks, err := s.Load(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(tasks) != 0 {
		t.Fatalf("expected empty store after finish, got %+v", tasks)
	}
}
