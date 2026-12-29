package store_test

import (
	"context"
	"path/filepath"
	"sync"
	"testing"

	"github.com/sivakumar455/lightedm/internal/model"
	"github.com/sivakumar455/lightedm/internal/store"
)

func TestServerLockExclusive(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "lightedm.db")

	lock1, ok := store.TryAcquireServerLock(dbPath)
	if !ok || lock1 == nil {
		t.Fatal("expected first lock acquisition to succeed")
	}

	lock2, ok := store.TryAcquireServerLock(dbPath)
	if ok || lock2 != nil {
		if lock2 != nil {
			lock2.Release()
		}
		lock1.Release()
		t.Fatal("expected second lock acquisition to fail while first is held")
	}

	lock1.Release()

	lock3, ok := store.TryAcquireServerLock(dbPath)
	if !ok || lock3 == nil {
		t.Fatal("expected lock acquisition to succeed after release")
	}
	lock3.Release()
}

func TestConcurrentOpenSQLiteWAL(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "concurrent.db")

	const workers = 5
	var wg sync.WaitGroup
	errs := make(chan error, workers)

	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			st, err := store.OpenSQLite(dbPath)
			if err != nil {
				errs <- err
				return
			}
			defer func() { _ = st.Close() }()
			err = st.CreateTopic(context.Background(), model.Topic{
				Name:       "t-shared",
				Partitions: 1,
				Mode:       model.TopicModeLog,
				MaxRetries: 3,
			})
			if err != nil && err != model.ErrTopicExists {
				errs <- err
			}
		}(i)
	}

	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatalf("concurrent OpenSQLite error: %v", err)
	}
}
