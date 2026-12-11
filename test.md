# 测试

在本库根目录运行单元测试，不需要数据库或协调服务：

```bash
go test -race -count=1 ./...
```

## PostgreSQL 集成测试

复制示例，填写自己的数据库连接信息：

```bash
cp conf/test.example.json conf/test.json
```

需要 TLS 时，把证书放入库内并在配置中填写路径，例如：

```text
go-transaction/
  conf/
    test.json
    certs/postgres/
      ca.pem
      client.pem
      client-key.pem
```

配置格式见 [conf/test.example.json](conf/test.example.json)。证书路径相对 `test.json` 所在目录；目录和文件名可以自行调整。不使用 TLS 的测试环境删除 `postgres.tls` 字段。

```bash
go test -tags=integration -race -count=1 -v ./participant
```

用例在独立 schema 中按 `entity.Models()` 执行 GORM AutoMigrate，验证实体主键与阶段约束、重复初始化保留数据、本地参与方保存点回滚、阶段记录，以及正向执行/清理并发。只需要 PostgreSQL，账号需有创建/删除测试 schema、建表和读写权限；结束时只清理本轮的 `it_tx_part_*` schema。

也可使用其他配置位置：

```bash
TEST_CONFIG=config/test.json go test -tags=integration -race -count=1 -v ./participant
```

`TEST_CONFIG` 的相对路径以库根目录为准，证书路径仍相对配置文件。默认配置不存在或缺少必需连接字段时，对应用例显示 `SKIP`；配置格式、证书、连接或断言错误仍会失败。真实配置和证书目录已加入 `.gitignore`。
