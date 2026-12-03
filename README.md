# timewheel-redis

基于 Redis 的 [timewheel](https://github.com/kordar/timewheel) 持久化实现。通过 key 前缀划分命名空间，实现多实例/多业务数据隔离。

## 安装

```bash
go get github.com/kordar/timewheel-redis
```

## 用法

```go
import (
    "github.com/kordar/timewheel"
    timewheelredis "github.com/kordar/timewheel-redis"
    "github.com/redis/go-redis/v9"
)

rdb := redis.NewClient(&redis.Options{Addr: "127.0.0.1:6379"})
store, err := timewheelredis.New(rdb, timewheelredis.WithPrefix("timewheel:orders:"))
if err != nil {
    panic(err)
}

tw := timewheel.New(
    timewheel.WithInterval(time.Second),
    timewheel.WithCallback(onFire),
    timewheel.WithStore(store),
)
defer tw.Stop()
```

数据形态：`SET timewheel:orders:{taskKey} <task JSON>`，任务结束后自动删除。

## 配置项

| Option | 默认 | 说明 |
|--------|------|------|
| `WithPrefix` | `timewheel:` | Redis key 前缀，建议按实例划分 |
