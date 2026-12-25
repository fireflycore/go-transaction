# 更新记录

## v0.0.7

- 使用 gormx v1.1.4，升级至 GORM v1.31.2、PostgreSQL 驱动 v1.6.3 和 pgx v5.14.0。
- 参与方事务接口、Saga 和 TCC 执行协议保持不变。

## v0.0.6

- 升级至 `gormx v1.1.3`。参与方仍使用同一 `*tx.Manager` 持有根事务与保存点。
- 统一参与方存储的事务参数命名，补充业务用例复用参与方事务上下文的说明。Saga 和 TCC 的执行协议保持不变。

## v0.0.5

- 将 `gormx` 升级至 `v1.1.2`，事务接口与行为保持不变。
- 从 `gormx v1.0.10` 升级的应用请在数据层使用 `WithLoggerIgnoreFiles` 注册过滤文件。SQL 子 Span 和连接池指标改由应用分别通过 `WithSQLSpan` 和 `RegisterPoolMetrics` 启用。

## v0.0.4

- 将 `gormx` 升级至 `v1.0.10`，同步其对 `go-utils v0.3.10` 的依赖。事务接口与行为保持不变。

## v0.0.3

- 将 gormx 依赖从 `v1.0.8` 升级至 `v1.0.9`，同步模块校验和。
- 应用可通过 gormx 配置 SQL 日志级别及来源文件过滤；默认保持 Info，过滤普通成功 SQL 时保留慢 SQL 和错误诊断。

## v0.0.2

- 参与方仲裁表改由 `entity.Branch` 声明，通过 `entity.Models()` 注册到 gormx；移除 SQL 迁移包及迁移版本记录，初始化由应用统一管理，不保留表结构校验 API。
- 统一公共字段及 Codec/客户端接口的 `ID` 命名为 `Id`，例如 `TransactionId`、`TypeId()` 和 `GetByRequestId`；调用方和 Codec 实现需同步使用新名称。
- 同步测试中的调用名称和接入示例。

## v0.0.1

- 首次提供 Saga/TCC 的声明注册、协调客户端端口和本地参与方执行器。
- 通过 `Coordinator`、`Participant`、`PayloadCodec` 和普通 Go 模型接入业务，不直接依赖生态 Proto、Protobuf/gRPC 或业务服务框架。
- 参与方使用 PostgreSQL 持久仲裁，支持幂等、空补偿/空取消、迟到正向保护与确定性拒绝回滚；本地事务统一委托 gormx。
- 提供独立迁移、单元测试及可选 PostgreSQL 集成测试；配置方法见 `test.md`。
