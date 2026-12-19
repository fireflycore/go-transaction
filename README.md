# go-transaction

Firefly 分布式事务基础库，提供顺序 Saga/TCC 的通用协调器端口、统一参与方注册、本地阶段仲裁和领域结果。应用接入层实现网络与编解码接口，业务处理器保留领域动作、预留和补偿规则。

本库不依赖 Proto 仓库、Protobuf/gRPC 运行时或具体协调服务。它不创建网络连接，也不实现全局协调器。本地物理事务由 `gormx/tx` 唯一管理，业务效果、阶段结果与必要 Outbox 共享同一根事务。业务用例可通过 `tx.Transaction` 复用参与方传入的事务上下文，参与方执行器仍需同一个 `*tx.Manager` 提供根事务和保存点。

## 接口与结构

- 根包：`Coordinator`（提交、查询、取消、分页）、`Participant`（执行与查证）、`PayloadCodec`（业务类型标识与确定性编解码）、普通 Go 请求/结果、领域错误和不可变注册表。
- `client/`：通过 `client.New(coordinator)` 注入端口，提供 `SubmitSaga`、`SubmitTCC`、`Get`、`GetByRequestId`、`Cancel`、`List`、`Wait`。一次提交先复制载荷快照，再沿相同 request ID、截止时间和字节重试。
- `participant/`：`NewExecutor(registry)` 构造本地执行器，实现 `Participant`，通过 `PGStore`、`InRootTx` 与 `InSavePoint` 仲裁幂等、空清理、阶段互斥和拒绝回滚。执行器返回已提交领域结果，不注册 RPC。
- `entity/`：参与方本地仲裁实体 `Branch` 及统一 `Models()` 注册入口；复合主键、查询索引、阶段状态和 Confirm/Cancel 互斥约束由实体标签声明。

## 业务接入

应用数据层将参与方实体与业务实体合并后，一次注册到 gormx：

```go
import transactionEntity "github.com/fireflycore/go-transaction/entity"

tables := append(businessModels, transactionEntity.Models()...)
postgresConfig.WithTables(tables)
postgresConfig.WithAutoMigrate(false)
db, err := gormx.NewPostgres(postgresConfig)
```

首次建表或调整结构时，由应用在受控初始化流程中开启 `WithAutoMigrate(true)`；普通启动关闭自动建表。`WithTables` 设置完整集合，与其他库共同使用时先合并全部实体。库本身不执行 SQL 迁移，不维护迁移版本表，也不提供表结构校验 API；数据库约束在参与方写入时生效。

应用可在 `internal/transaction` 中实现 `Coordinator` 和 `PayloadCodec`，在组合根注入。选择具体协调服务时，该接入层消费服务协议并完成网络请求与本库类型的双向转换；服务地址、Consul、身份、Trace、gRPC 错误转换和生命周期也归该层。

```go
// coordinator 由应用的 internal/transaction 实现 transaction.Coordinator。
cli, err := client.New(coordinator)

// reserveCodec 由应用实现 transaction.PayloadCodec。
input, err := transaction.PackPayload(command, reserveCodec, "v1", 0)
record, deduplicated, err := cli.SubmitSaga(ctx, transaction.SubmitRequest{
    Scope:       scope,
    RequestId:   requestId,
    FlowName:    "order.checkout",
    FlowVersion: "v1",
    DeadlineAt:  fixedDeadline,
    Branches: []transaction.BranchInput{{
        BranchId:           "reserve-stock",
        ParticipantService: "inventory",
        ParticipantName:    "stock.reserve",
        ParticipantVersion: "v1",
        ForwardInput:       input,
    }},
})
```

注册本地参与方后，将执行器交给应用自己的网络适配器：

```go
reg, err := transaction.RegisterTransactions(
    transaction.RegisterSagaParticipant(transaction.SagaParticipantSpec{
        Name:         "stock.reserve",
        Version:      "v1",
        TxManager:    txManager,
        ExecuteInput: transaction.PayloadSpec{Codec: reserveCodec, SchemaVersion: "v1"},
        Execute:      stockPort.Reserve,
        Compensate:   stockPort.Release,
    }),
)
executor, err := participant.NewExecutor(reg)
// 应用的生成 RPC Server 解码请求后调用 executor.ExecuteBranch / GetBranch。
```

`PayloadCodec.TypeId()` 必须稳定，`Encode` 必须确定性编码，`Decode` 应严格校验对应业务结构；可使用 Protobuf、JSON 或其他业务选定格式。使用 Protobuf Any 契约时，业务 Codec 负责已注册类型的确定性编码，TypeId 对应完整 type URL。载荷使用 `TypeId`、`SchemaVersion`、`Value`、`SizeBytes`、`SHA256Digest`，输入与可选输出均为快照；输出由业务通过 `PackPayload` 显式编码。处理器接收已解码的 `any`，无需认识 RPC 或仲裁表。

接入层将外部错误归一化为本库领域错误：暂态故障用 `ErrRetryableFailure`，远端超时未明用 `ErrTimeoutUncertain`，提交未明用 `ErrCommitUncertain`；确定错误保持相应身份。只有前三类允许自动提交重试。取消上下文只停止等待，已受理不等于业务成功。注册表中同名多版本必须共享连接池，`Lookup` 返回阶段映射副本。

## 测试

测试配置和证书由测试方放在本库目录中，准备方法见 [test.md](test.md)。

```bash
go test -race -count=1 ./...
go vet ./...
go build ./...
go test -tags=integration -race -count=1 -v ./participant
```

集成测试默认读取 `conf/test.json`；缺少配置时只跳过对应基础设施用例。配置或执行错误仍正常失败。
