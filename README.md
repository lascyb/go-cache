# go-cache

一个基于 Go 泛型实现的内存缓存库，支持：

- 单一类型安全缓存（`Store[T]`）
- 按 key 的并发合并加载（`singleflight`）
- 成功结果过期（`TTL`）
- 错误结果短暂缓存（`ErrorTTL`）
- 后台定时清理过期数据（可 `Close()` 停止）

## 安装

```bash
go get github.com/lascyb/go-cache
```

## 快速开始

```go
package main

import (
	"fmt"
	"time"

	cache "github.com/lascyb/go-cache"
)

type User struct {
	ID   int
	Name string
}

func main() {
	// TTL: 成功缓存 10s，ErrorTTL: 错误缓存 1s
	store := cache.NewCache[*User](10*time.Second, 1*time.Second)
	defer store.Close()

	user, err := store.GetOrLoad("user:1", func() (*User, error) {
		// 模拟数据源加载
		return &User{ID: 1, Name: "Tom"}, nil
	})
	if err != nil {
		panic(err)
	}

	fmt.Println(user.Name)
}
```

## API 说明

### `NewCache[T](TTL, ErrorTTL time.Duration) *Store[T]`

- 创建泛型缓存实例。
- 初始化后会自动启动后台过期清理协程。

### `Set(key string, value T)`

- 直接写入缓存，使用 `TTL` 作为过期时间。

### `Get(key string) (T, bool, error)`

- 返回 `(value, hit, err)`：
  - `hit=false`：未命中或已过期
  - `hit=true && err!=nil`：命中错误缓存
  - `hit=true && err=nil`：命中正常缓存

### `GetOrLoad(key string, load func() (T, error)) (T, error)`

- 优先从缓存读取，未命中时调用 `load`。
- 同一时刻相同 key 的加载由 `singleflight` 合并。
- `load` 失败时按 `ErrorTTL` 缓存错误（`ErrorTTL<=0` 则不缓存错误）。

### `Close()`

- 停止后台清理协程，建议在实例不再使用时调用。

## 过期清理策略

- 清理间隔取 `TTL` 与 `ErrorTTL` 的中间值（平均值）。
- 最小清理间隔固定为 `5s`。
- 当 `TTL<=0` 且 `ErrorTTL<=0` 时，不启动定时清理。
- 清理实现采用“读锁扫描 + 写锁删除”的两段式流程，降低锁竞争。

## 基准测试

仓库内已提供压测示例（`test/set_test.go`）：

- `BenchmarkGetOrLoadParallel`
- `BenchmarkGetOrLoadParallelWithErrorTTL`
- `BenchmarkGetOrLoadParallelWithoutErrorTTL`
- `BenchmarkBatchCacheData`

运行方式：

```bash
go test -bench . -benchmem ./...
```

只跑批量并发示例：

```bash
go test -bench BatchCacheData -benchmem ./...
```