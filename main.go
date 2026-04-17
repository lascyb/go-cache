package cache

import (
	"errors"
	"sync"
	"time"

	"golang.org/x/sync/singleflight"
)

var errCachedFailure = errors.New("cached load failure")

type Item[T any] struct {
	Value    T
	Err      error
	ExpireAt time.Time
}

type Store[T any] struct {
	TTL      time.Duration
	ErrorTTL time.Duration
	data     map[string]Item[T]
	mu       sync.RWMutex
	group    singleflight.Group
	stopCh   chan struct{}
	stopOnce sync.Once
}

func NewCache[T any](TTL, ErrorTTL time.Duration) *Store[T] {
	instance := &Store[T]{
		TTL:      TTL,
		ErrorTTL: ErrorTTL,
		data:     make(map[string]Item[T]),
		stopCh:   make(chan struct{}),
	}
	instance.startCleanup()
	return instance
}

func (c *Store[T]) Set(key string, value T) {
	c.setItem(key, Item[T]{
		Value:    value,
		ExpireAt: time.Now().Add(c.TTL),
	})
}

func (c *Store[T]) Get(key string) (T, bool, error) {
	var zero T

	c.mu.RLock()
	item, ok := c.data[key]
	c.mu.RUnlock()
	if !ok {
		return zero, false, nil
	}

	if !item.ExpireAt.IsZero() && time.Now().After(item.ExpireAt) {
		c.mu.Lock()
		delete(c.data, key)
		c.mu.Unlock()
		return zero, false, nil
	}

	if item.Err != nil {
		return zero, true, item.Err
	}

	return item.Value, true, nil
}

func (c *Store[T]) GetOrLoad(key string, load func() (T, error)) (T, error) {
	if value, ok, err := c.Get(key); ok {
		return value, err
	}

	raw, err, _ := c.group.Do(key, func() (interface{}, error) {
		value, loadErr := load()
		if loadErr != nil {
			if c.ErrorTTL > 0 {
				c.setItem(key, Item[T]{
					Err:      loadErr,
					ExpireAt: time.Now().Add(c.ErrorTTL),
				})
			}
			return nil, loadErr
		}

		c.setItem(key, Item[T]{
			Value:    value,
			ExpireAt: time.Now().Add(c.TTL),
		})
		return value, nil
	})

	if err != nil {
		var zero T
		return zero, err
	}

	value, ok := raw.(T)
	if !ok {
		var zero T
		return zero, errCachedFailure
	}

	return value, nil
}

func (c *Store[T]) setItem(key string, item Item[T]) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.data[key] = item
}

func (c *Store[T]) Close() {
	c.stopOnce.Do(func() {
		close(c.stopCh)
	})
}

func (c *Store[T]) startCleanup() {
	interval := c.cleanupInterval()
	if interval <= 0 {
		return
	}
	ticker := time.NewTicker(interval)
	go func() {
		defer ticker.Stop()
		for {
			select {
			case <-ticker.C:
				c.cleanupExpired()
			case <-c.stopCh:
				return
			}
		}
	}()
}

func (c *Store[T]) cleanupInterval() time.Duration {
	minInterval := 5 * time.Second
	if c.TTL <= 0 && c.ErrorTTL <= 0 {
		return 0
	}
	if c.TTL <= 0 {
		if c.ErrorTTL < minInterval {
			return minInterval
		}
		return c.ErrorTTL
	}
	if c.ErrorTTL <= 0 {
		if c.TTL < minInterval {
			return minInterval
		}
		return c.TTL
	}

	interval := (c.TTL + c.ErrorTTL) / 2
	if interval < minInterval {
		return minInterval
	}
	return interval
}

func (c *Store[T]) cleanupExpired() {
	now := time.Now()
	c.mu.RLock()
	if len(c.data) == 0 {
		c.mu.RUnlock()
		return
	}
	expiredKeys := make([]string, 0)
	for key, item := range c.data {
		if !item.ExpireAt.IsZero() && now.After(item.ExpireAt) {
			expiredKeys = append(expiredKeys, key)
		}
	}
	c.mu.RUnlock()

	if len(expiredKeys) == 0 {
		return
	}

	c.mu.Lock()
	defer c.mu.Unlock()
	for _, key := range expiredKeys {
		item, ok := c.data[key]
		if !ok {
			continue
		}
		if !item.ExpireAt.IsZero() && now.After(item.ExpireAt) {
			delete(c.data, key)
		}
	}
}

//
//var defaultCache = NewCache[any](time.Minute, 10*time.Second)
//
//func Set(key string, value any) error {
//	defaultCache.Set(key, value)
//	return nil
//}
