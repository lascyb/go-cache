package test

import (
	"errors"
	"log/slog"
	"os"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lascyb/go-cache"
)

func init() {
	slog.SetDefault(slog.New(slog.NewJSONHandler(os.Stdout, nil)))
}

type User struct {
	ID   int
	Name string
	Age  int
}

var (
	cacheData            = cache.NewCache[*User](10*time.Second, 1*time.Second)
	benchmarkLoadLatency = 5 * time.Millisecond
	errBenchmarkMock     = errors.New("mock load error")
)

func newBenchmarkUser() *User {
	return &User{
		ID:   1,
		Name: "bench",
		Age:  18,
	}
}

func reportBenchmarkLog(name string, b *testing.B, loadCount int64, errCount int64, hasErrCount bool) {
	if hasErrCount {
		slog.Info(name+" done",
			"real_loads", loadCount,
			"error_hits", errCount,
			"load_latency", benchmarkLoadLatency,
			"iterations", b.N,
		)
		return
	}
	slog.Info(name+" done",
		"real_loads", loadCount,
		"load_latency", benchmarkLoadLatency,
		"iterations", b.N,
	)
}

func runErrorBenchmark(b *testing.B, benchCache *cache.Store[*User], key string, loadCount *int64, errCount *int64) {
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			user, err := benchCache.GetOrLoad(key, func() (*User, error) {
				atomic.AddInt64(loadCount, 1)
				time.Sleep(benchmarkLoadLatency)
				return nil, errBenchmarkMock
			})
			if user != nil {
				b.Fatal("expected nil user when loader returns error")
			}
			if err == nil {
				b.Fatal("expected error from GetOrLoad")
			}
			atomic.AddInt64(errCount, 1)
		}
	})
}

func TestSet(t *testing.T) {
	load, err := cacheData.GetOrLoad("key", func() (*User, error) {
		return &User{
			ID:   1,
			Name: "test",
			Age:  10,
		}, nil
	})
	if err != nil {
		t.Fatalf("GetOrLoad failed: %v", err)
	}
	if load == nil {
		t.Fatal("expected non-nil user")
	}
	if load.ID != 1 || load.Name != "test" || load.Age != 10 {
		t.Fatalf("unexpected user data: %+v", load)
	}
}

func BenchmarkGetOrLoadParallel(b *testing.B) {
	var loadCount int64
	benchCache := cache.NewCache[*User](200*time.Millisecond, 100*time.Millisecond)

	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			user, err := benchCache.GetOrLoad("benchmark_user", func() (*User, error) {
				atomic.AddInt64(&loadCount, 1)
				time.Sleep(benchmarkLoadLatency)
				return newBenchmarkUser(), nil
			})
			if err != nil {
				b.Fatalf("GetOrLoad failed: %v", err)
			}
			if user == nil {
				b.Fatal("expected non-nil user")
			}
		}
	})

	b.ReportMetric(float64(atomic.LoadInt64(&loadCount)), "real_loads")
	reportBenchmarkLog("BenchmarkGetOrLoadParallel", b, atomic.LoadInt64(&loadCount), 0, false)
}

func BenchmarkGetOrLoadParallelWithErrorTTL(b *testing.B) {
	var loadCount int64
	var errCount int64
	benchCache := cache.NewCache[*User](200*time.Millisecond, 100*time.Millisecond)
	runErrorBenchmark(b, benchCache, "benchmark_user_error", &loadCount, &errCount)

	b.ReportMetric(float64(atomic.LoadInt64(&loadCount)), "real_loads")
	b.ReportMetric(float64(atomic.LoadInt64(&errCount)), "error_hits")
	reportBenchmarkLog("BenchmarkGetOrLoadParallelWithErrorTTL", b, atomic.LoadInt64(&loadCount), atomic.LoadInt64(&errCount), true)
}

func BenchmarkGetOrLoadParallelWithoutErrorTTL(b *testing.B) {
	var loadCount int64
	var errCount int64
	benchCache := cache.NewCache[*User](200*time.Millisecond, 0)
	runErrorBenchmark(b, benchCache, "benchmark_user_error_no_ttl", &loadCount, &errCount)

	b.ReportMetric(float64(atomic.LoadInt64(&loadCount)), "real_loads")
	b.ReportMetric(float64(atomic.LoadInt64(&errCount)), "error_hits")
	reportBenchmarkLog("BenchmarkGetOrLoadParallelWithoutErrorTTL", b, atomic.LoadInt64(&loadCount), atomic.LoadInt64(&errCount), true)
}

func BenchmarkBatchCacheData(b *testing.B) {
	const batchSize = 100_000
	const workerCount = 200
	benchCache := cache.NewCache[*User](30*time.Second, 5*time.Second)
	keys := make([]string, batchSize)
	var loadCount int64

	for i := 0; i < batchSize; i++ {
		keys[i] = "batch_user_" + strconv.Itoa(i%10000)
	}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		var successCount int64
		var wg sync.WaitGroup
		for worker := 0; worker < workerCount; worker++ {
			start := worker * batchSize / workerCount
			end := (worker + 1) * batchSize / workerCount
			wg.Add(1)
			go func(begin, finish int) {
				defer wg.Done()
				for idx := begin; idx < finish; idx++ {
					key := keys[idx]
					user, err := benchCache.GetOrLoad(key, func() (*User, error) {
						atomic.AddInt64(&loadCount, 1)
						return &User{
							ID:   idx,
							Name: "user_" + strconv.Itoa(idx),
							Age:  18 + idx%40,
						}, nil
					})
					if err != nil {
						b.Errorf("GetOrLoad failed: %v", err)
						return
					}
					if user != nil {
						atomic.AddInt64(&successCount, 1)
					}
				}
			}(start, end)
		}
		wg.Wait()
		if b.Failed() {
			b.FailNow()
		}
		if successCount != batchSize {
			b.Fatalf("expected %d successes, got %d", batchSize, successCount)
		}
	}

	b.ReportMetric(float64(batchSize), "batch_size")
	b.ReportMetric(float64(workerCount), "workers")
	b.ReportMetric(float64(atomic.LoadInt64(&loadCount)), "real_loads")
	slog.Info("BenchmarkBatchCacheData done",
		"batch_size", batchSize,
		"workers", workerCount,
		"real_loads", atomic.LoadInt64(&loadCount),
		"iterations", b.N,
	)
}
