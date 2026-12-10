# 更新记录

## v0.0.1

- 首次提供 Saga/TCC 的声明注册、协调客户端端口和本地参与方执行器。
- 通过 `Coordinator`、`Participant`、`PayloadCodec` 和普通 Go 模型接入业务，不直接依赖生态 Proto、Protobuf/gRPC 或业务服务框架。
- 参与方使用 PostgreSQL 持久仲裁，支持幂等、空补偿/空取消、迟到正向保护与确定性拒绝回滚；本地事务统一委托 gormx。
- 提供独立迁移、单元测试及可选 PostgreSQL 集成测试；配置方法见 `test.md`。
