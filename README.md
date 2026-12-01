# 流转 · 投递中心

接收投递请求，分配可过期的执行租约并核对完成回执。

运行 `make setup` 安装依赖，`make run` 启动服务。OpenAPI 规范位于 `/openapi.json`，交互式接口文档位于 `/docs`。运行 `make test` 检查服务契约。

```sh
curl http://127.0.0.1:8000/api/health
curl -X POST http://127.0.0.1:8000/api/dispatch/jobs -H 'Content-Type: application/json' -d '{"reference":"RADIO-017","message":"发送排期"}'
curl -X POST http://127.0.0.1:8000/api/dispatch/claim -H 'Content-Type: application/json' -d '{"worker":"node-01"}'
curl http://127.0.0.1:8000/api/dispatch/jobs
```

用领取响应中的 `id` 与 `token` 向 `POST /api/dispatch/jobs/{id}/ack` 发送完成回执。租约有效期为 60 秒。重复投递相同编号及内容会返回原记录，编号冲突或租约失效返回 HTTP 409。数据保存在 `backend/runtime/`。`POST /api/intake/{模块}` 按各模块的字段契约登记资料。

## 代领授权与换班租约

值班节点可替同消费组的原节点临时领取投递，但必须先由系统签发「代领授权凭证」。授权只覆盖指定消费组与指定值班节点，到期或撤销后立即失效，不能被当作普通成员的长期权限。

```sh
# 签发到指定时刻（epoch 秒或 ISO 8601）为止的代领授权，拿到 credential
curl -X POST http://127.0.0.1:8000/api/dispatch/grants -H 'Content-Type: application/json' \
  -d '{"consumer_group":"G-A","worker":"N12","original_worker":"N1","expires_at":"2026-12-01T12:00:00Z"}'
# 投递可在登记时指定消费组
curl -X POST http://127.0.0.1:8000/api/dispatch/jobs -H 'Content-Type: application/json' \
  -d '{"reference":"RADIO-N12","message":"末班投递","consumer_group":"G-A"}'
# 值班节点出示凭证领取；idempotency_key 相同的重试原样返回同一份租约
curl -X POST http://127.0.0.1:8000/api/dispatch/claim -H 'Content-Type: application/json' \
  -d '{"worker":"N12","credential":"<凭证>","consumer_group":"G-A","idempotency_key":"shift-1"}'
```

规则与回查接口：

- `POST /api/dispatch/grants` 签发授权（201），`GET /api/dispatch/grants`、`GET /api/dispatch/grants/{凭证}` 查询状态（有效/已过期/已撤销），`POST /api/dispatch/grants/{凭证}/revoke` 撤销。
- 领取时核对凭证：凭证不存在、已撤销、已到期、不属于出示节点，或授权消费组与投递消费组不一致，均返回 HTTP 403。
- 一条投递同一时刻只有一份能用于回执的有效租约：重复领取（含迟到回应）返回 HTTP 409，不会发出第二份；相同 `idempotency_key` 的重试返回原租约。
- 代领签发的租约把 `lease_owner` 记为原节点（普通领取则记为领取人），全部租约写入可回查的审计链 `GET /api/dispatch/jobs/{id}/leases`（不回显 token）。
- 换班后的原节点用 `GET /api/dispatch/responsibilities?worker=<节点>` 查看自己仍需负责的有效租约，判断是否要重新办理。
- 完成回执仍只接受当前有效租约的 token；旧租约到期后可重新领取，旧记录保留为「已过期」。

