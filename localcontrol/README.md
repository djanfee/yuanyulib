# Local Control

本目录可以独立复制到公共 Go 模块。运行时仅依赖 Go 标准库和 github.com/shopspring/decimal。宿主提供 Procedures 接口、管理数据库连接并处理错误日志。SDK 不读取配置文件，不创建日志文件，不启动 HTTP 服务。

## 调用

每个进程创建一个 Engine 并复用。不同用户可以并发，同一用户须按查询、抽牌、结算的顺序串行调用。

```go
engine, err := localcontrol.New(db, 100000)
if err != nil { return err }

req := localcontrol.RtpRequest{
    Gid: 1061, Mid: "101", Uid: "user_1", Currency: "usd",
    BetQuantity: 10000,
}
rtp, err := engine.Calculate(req)
if err != nil { return err }

// 示例为实际投注 1，派彩 0。通用场景由宿主按游戏精度计算 DeltaD。
result, err := engine.Settle(localcontrol.Settlement{
    Gid: req.Gid, Mid: req.Mid, Uid: req.Uid, Currency: req.Currency,
    RoundID: "round-1", Chip: 1, Income: -1, DeltaD: 1 - rtp.KillRate,
})
if err != nil { return err }
_ = result.D
```

BetQuantity 为含购买、加注倍数的实际总投注，10000 表示 1。结算金额使用换算后的单位。Income 为派彩减实际总投注。D 按游戏、商户和币种共享，历史另按用户隔离，月度统计跟随本次累计值。

首次加载调用存储过程 1、2、3、29，分别获取基础配置、调整配置、用户配置和黑名单。错误不缓存。停止所有请求后调用 engine.Reset()，清空整个实例的配置、历史、D 和去重记录。进程重启也会清空状态。

去重窗口为整个实例最近成功写入的唯一注单数。传 0 默认保留 100000 条，超过窗口的旧单会被再次计入。窗口内同一玩家重复提交相同 RoundID 和金额返回 Duplicate=true，金额冲突返回 ErrConflict。

## 本项目接入

MemoryControl.Enable 缺省或为 false 时使用正式 RPC，开启后直接调用进程内 SDK。MemoryControl.DedupSize 控制去重窗口。每个游戏进程独立维护状态。millionbet 不会清空历史，重新启动跑数工具会沿用已有数据。若要从零开始，请先重启游戏服务。
