# 数据校验规则引擎

接收各数据源提交的校验任务，按规则集分配可过期的校验租约，核对校验报告与异常记录。

运行 `make setup` 安装依赖，`make run` 启动服务。OpenAPI 规范位于 `/openapi.json`，交互式接口文档位于 `/docs`。运行 `make test` 检查服务契约。

```sh
curl http://127.0.0.1:8000/api/health
curl -X POST http://127.0.0.1:8000/api/dispatch/jobs -H 'Content-Type: application/json' -d '{"reference":"RADIO-017","message":"发送排期"}'
curl -X POST http://127.0.0.1:8000/api/dispatch/claim -H 'Content-Type: application/json' -d '{"worker":"node-01"}'
curl http://127.0.0.1:8000/api/dispatch/jobs
```

用领取响应中的 `id` 与 `token` 向 `POST /api/dispatch/jobs/{id}/ack` 发送完成回执。租约有效期为 60 秒。重复投递相同编号及内容会返回原记录，编号冲突或租约失效返回 HTTP 409。数据保存在 `backend/runtime/`。`POST /api/intake/{模块}` 按各模块的字段契约登记资料。

## 完成回执核销

投递可以携带原失败项定位（`anomaly_id`，或 `report_id`/`report_ref` + `row_no` + `field_name`）。完成回执是核销的唯一依据：

```sh
# 登记整改投递，指向报告 17 第 3 行（失败项 42）
curl -X POST http://127.0.0.1:8000/api/dispatch/jobs -H 'Content-Type: application/json' \
  -d '{"reference":"D15","message":"整改完成","anomaly_id":42}'
# 领取并发送完成回执
curl -X POST http://127.0.0.1:8000/api/dispatch/jobs/15/ack -H 'Content-Type: application/json' -d '{"token":"..."}'
# 值班员用同一完成回执查询原办件的真实办理结果与核销依据
curl http://127.0.0.1:8000/api/dispatch/jobs/15/reconciliation
# 报告复核：逐条失败项核对是否已被完成回执实际核销
curl http://127.0.0.1:8000/api/dispatch/reports/17/review
# 质控人撤销核销：失败项重新进入待办，投递完成事实保留
curl -X POST http://127.0.0.1:8000/api/dispatch/jobs/15/reconciliation/revoke \
  -H 'Content-Type: application/json' -d '{"reason":"复核发现未真正整改","operator":"qc-01"}'
```

核销记录与完成回执保存在同一个投递库中，并关联原报告、行号、字段名与失败项 id。原失败项只核销一次；已完成回执可以重投（重复 `ack` 或重新投递同一 `reference`），但不会产生第二次核销，撤销后旧回执也不能再关闭该失败项。业务库暂时不可写时，核销记录保留为“待核销”，重启或下一次查询时自动补办（也可调用 `POST /api/dispatch/reconcile/pending`）。异常明细也可通过 `POST /api/anomaly/{id}/actions` 的 `核销异常` / `撤销核销` 动作使用同一套记录。
