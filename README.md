# chandy-lamport-snapshot

进程内模拟若干节点与它们之间的单向先进先出通道，用 Chandy–Lamport
标记消息随时切出一致的全局快照：**各节点快照余额 + 各通道在途转账金额
序列 = 初始总额**。支持多个快照同时进行、手动与协程两种递送驱动、
CLSNAP v1/v2 文本文件（CRC32-IEEE 校验）、快照 Restore、Abort 与
可注入时钟的超时作废。只依赖 Go 1.27 标准库。

- 设计取舍与关键交错论证：[`DESIGN.md`](./DESIGN.md)
- 验收脚本的字节级 oracle 测试：[`tests/acceptance_test.go`](./tests/acceptance_test.go)
- 可运行演示：`go run ./cmd/clsnapdemo`（打印 `ed7e69b6` / `4f27f106`）

## 快速开始

```go
import snapshot "chandy-lamport-snapshot"

c := snapshot.NewCluster()
_ = c.AddNode("A", 100)
_ = c.AddNode("B", 100)
_ = c.AddChannel("A", "B") // 自环、同向重复通道报错；反向 B->A 是另一条通道

_ = c.Send("A", "B", 10, "any-memo") // 发送时立即从 A 扣款，消息入队
kind, err := c.Deliver("A", "B")     // 递队首：KindTransfer / KindMarker

id, err := c.StartSnapshot("A")      // "A#1"：发起者序号从 1 起
// ... 继续 Deliver，或 c.DrainLexicographic() 按 (from,to) 字典序排空 ...
snap, err := c.Result(id)            // 完成后返回 *Snapshot
snap.Total()                         // 所有记录余额 + 在途金额 = 初始总额
```

协程驱动（每个节点一个循环，`sync.Cond` 唤醒，不用 sleep 排序）：

```go
ctx, cancel := context.WithCancel(context.Background())
defer cancel()
_ = c.Start(ctx)
defer c.Stop()
// 8 个协程 c.Send(...) 的同时从 A/B/C 各发起两个快照，
// 用 c.WaitSnapshot(ctx, id) 等待，每个结果 Total()==300。
```

## API 一览

| API | 说明 |
|---|---|
| `NewCluster(opts ...Option) *Cluster` | 选项：`WithClock`、`WithSnapshotTimeout`（默认 60s，负数关闭）、`WithLogOutput`、`WithLogger`、`WithAtomicFS` |
| `(*Cluster).AddNode(name string, initial int64) error` | 重名报 `ErrDuplicateNode` |
| `(*Cluster).AddChannel(from, to string) error` | 自环 `ErrSelfLoop`；同向重复 `ErrDuplicateChannel`；端点未知 `ErrUnknownNode` |
| `(*Cluster).Send(from,to string, amount int64, memo string) error` | 立即扣款并入队；余额不足 `ErrInsufficientFunds` 且状态不变；金额必须为正 |
| `(*Cluster).Deliver(from,to string) (DeliveryKind, error)` | 递指定通道队首，返回 `KindTransfer`/`KindMarker`；空通道 `ErrEmptyChannel` |
| `(*Cluster).DrainLexicographic() (int, error)` | 每次递字典序最靠前非空通道队首，直到全空，返回递送消息数 |
| `(*Cluster).Start(ctx) error` / `Stop()` | 每节点一个递送协程；`Start` 重复调用返回 `ErrAlreadyRunning` |
| `(*Cluster).StartSnapshot(initiator string) (string, error)` | 返回 `A#1` 形式编号；不可达返回 `*UnreachableError`（`errors.Is ErrUnreachable`）并列出节点，不留状态、不占序号 |
| `(*Cluster).Result(id) (*Snapshot, error)` | 完成返回深拷贝；进行中 `ErrSnapshotPending`；作废 `ErrAborted` |
| `(*Cluster).WaitSnapshot(ctx, id) (*Snapshot, error)` | 阻塞到终态 |
| `(*Cluster).Abort(id) error` | 立即释放该编号全部记录状态与日志位置；已完成返回 `ErrAlreadyDone` 且结果保留；重复作废返回 `ErrAborted` |
| `(*Cluster).ActiveSnapshotCount()` / `NodeActiveSnapshotCount(node)` / `ActiveSnapshotIDs()` | 活跃快照观察 |
| `(*Cluster).Balance(name)` / `NodeNames()` / `ChannelKeys()` / `QueueLength` / `DeliveryLogLen` | 状态观察 |
| `(*Cluster).WriteSnapshot(id, path, version) error` / `SnapshotFileBytes(id, version)` | 原子临时文件+rename 写 CLSNAP 文件；version 1/2 |
| `snapshot.WriteSnapshotFile(path, snap, version)` | 包级写任意 `*Snapshot` |
| `snapshot.ReadSnapshotFile(path)` / `snapshot.ParseSnapshot(data)` | 读 v1/v2 并校验 CRC |
| `snapshot.Restore(snap, opts...) *Cluster` | 按快照余额与通道内容建新集群 |
| `snapshot.NewFakeClock(t)` / `FakeClock.Advance(d)` | 确定性超时测试 |

`Snapshot` 暴露 `ID`、`Nodes []NodeSnapshot{Name,Balance}`（按名排序）、
`Channels []ChannelSnapshot{From,To,Amounts}`（按 from,to 排序，含全部通道），
以及 `BalanceOf`、`AmountsOf`、`Total`。备注不进入快照、日志、文件或错误文本。

## 文件格式

```
CLSNAP 2
id A#1
node A 85
node B 91
node C 95
chan A B 0
chan A C 0
chan B A 1 20
chan B C 1 6
chan C A 0
chan C B 1 3
crc ed7e69b6
```

- 版本 2 通道行：`chan <from> <to> <个数> <金额...>`；版本 1：
  `chan <from> <to> <总额>`（读取时每条非空 v1 通道还原为一条等于总额的消息）。
- 末行 `crc <8 位小写 hex>` 为前面所有字节的 CRC32-IEEE。
- 版本高于读取器（当前支持到 2）返回带文件版本号的 `ErrUnsupportedVersion`，
  不解析内容；缺 crc 行/行数不全/格式非法返回 `ErrMalformedSnapshot`；
  校验不符返回 `ErrCRCMismatch`。

验收 A#1 的 v2 文件 CRC 为 `ed7e69b6`，v1 为 `4f27f106`，测试逐字节锁定。

## 测试

```bash
gofmt -l .
go build ./...
go vet ./...
go test -count=1 ./...
go test -race -count=3 ./...
```

`tests/` 下包含题目全部数值 oracle（A#1、并发 C#1、CRC 字节、Restore
105/94/101）、Abort/超时/迟到标记/序号、文件错误分级与写失败注入、
备注保密，以及 8 转账协程 + 6 并发快照的竞态测试。
