// Package timewheelredis 提供基于 Redis 的 timewheel 持久化实现。
//
// 通过 key 前缀划分命名空间实现数据隔离：不同实例/业务使用不同前缀
// （如 "timewheel:orders:"、"timewheel:alerts:"），互不干扰；Load 时
// 仅 SCAN 本前缀下的任务。
package timewheelredis

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/kordar/timewheel"
	"github.com/redis/go-redis/v9"
)

const defaultPrefix = "timewheel:"

// Store 将任务以 JSON 形式存储在 Redis string 中。
// key 形如 {prefix}{taskKey}，任务触发后由时间轮删除。
type Store struct {
	rdb    redis.UniversalClient
	prefix string
}

var _ timewheel.Store = (*Store)(nil)

// Option 配置 Redis Store。
type Option func(*Store)

// WithPrefix 设置 key 前缀（默认 "timewheel:"）。
// 建议按业务/实例命名空间划分，如 "timewheel:orders:"，
// 从而实现 Redis 中任务数据的天然隔离。
func WithPrefix(prefix string) Option {
	return func(s *Store) {
		if prefix != "" {
			s.prefix = prefix
		}
	}
}

// New 创建 Redis Store。
func New(rdb redis.UniversalClient, opts ...Option) (*Store, error) {
	if rdb == nil {
		return nil, errors.New("timewheel-redis: redis client required")
	}
	s := &Store{rdb: rdb, prefix: defaultPrefix}
	for _, opt := range opts {
		opt(s)
	}
	return s, nil
}

func (s *Store) key(k string) string {
	return s.prefix + k
}

// Save 以 upsert 语义保存任务（SET 覆盖写）。
func (s *Store) Save(ctx context.Context, task *timewheel.Task) error {
	if task == nil {
		return errors.New("timewheel-redis: nil task")
	}
	b, err := json.Marshal(task)
	if err != nil {
		return fmt.Errorf("timewheel-redis: marshal task %q: %w", task.Key, err)
	}
	return s.rdb.Set(ctx, s.key(task.Key), b, 0).Err()
}

// Remove 删除任务。
func (s *Store) Remove(ctx context.Context, key string) error {
	return s.rdb.Del(ctx, s.key(key)).Err()
}

// Load 通过 SCAN 遍历本前缀下的全部任务。
func (s *Store) Load(ctx context.Context) ([]*timewheel.Task, error) {
	var tasks []*timewheel.Task
	var cursor uint64
	for {
		keys, next, err := s.rdb.Scan(ctx, cursor, s.prefix+"*", 100).Result()
		if err != nil {
			return nil, fmt.Errorf("timewheel-redis: scan %q: %w", s.prefix, err)
		}
		if len(keys) > 0 {
			vals, err := s.rdb.MGet(ctx, keys...).Result()
			if err != nil {
				return nil, fmt.Errorf("timewheel-redis: mget: %w", err)
			}
			for i, v := range vals {
				if v == nil {
					continue
				}
				data, ok := v.(string)
				if !ok {
					continue
				}
				var task timewheel.Task
				if err := json.Unmarshal([]byte(data), &task); err != nil {
					return nil, fmt.Errorf("timewheel-redis: unmarshal task (key %q): %w", keys[i], err)
				}
				tasks = append(tasks, &task)
			}
		}
		cursor = next
		if cursor == 0 {
			return tasks, nil
		}
	}
}
