# Kubernetes Readiness Gate 本地演练（FastAPI）

模拟 Kubernetes 中「容器就绪 + 共享依赖 readiness gate」的判定过程，全部在一个
FastAPI 进程内完成，依赖端点可预置**可调延迟和状态码**，用于本地演练超时、失败、
同名替换、并发归并等场景。

## 它模拟了什么

- 容器应用启动后，还要等共享依赖（Redis/DB/下游 HTTP 服务…）能响应，Pod 才能接业务流量。
- 每个 Pod 有自己的 **UID**、容器就绪状态、依赖清单和**本轮等待时限**。
- 一轮探测中**所有依赖都在各自时限内通过**，readiness gate 才打开（`OPEN`）。
- 旧 UID 或旧轮次的结果**不能改写当前条件**（同名替换后旧轮仅归档）。
- 业务请求只发给「容器就绪 **且** gate OPEN」的 Pod，返回实际接单的 UID。

## 两个关键并发语义

1. **singleflight（同端点归并）**：多个 Pod 同时探测同一端点（method+URL）时只实发
   一次 HTTP 请求，所有等待者共享结果。每个等待者**各自计时**；先超时者只取消自己的
   等待，共享的实发任务和其他等待者不受影响（`asyncio.shield` 保护）。
2. **实发并发闸门**：实际发出的探测包数受信号量限制（默认 2，由
   `MAX_PROBE_CONCURRENCY` 配置）。请求**实际结束**（收到响应或报错）后才释放名额，
   排队中的请求拿不到名额不会发包，发包记录里可查 `wait_before_send_ms` 排队时长。

## 启动

### Docker Compose（推荐）

```bash
docker compose up --build
# 控制台   http://localhost:8000/
# Swagger  http://localhost:8000/docs
```

### 本地直接运行

```bash
python -m venv .venv
.venv/bin/pip install -r requirements.txt
APP_BASE_URL=http://127.0.0.1:8000 MAX_PROBE_CONCURRENCY=2 \
  .venv/bin/uvicorn app.main:app --host 0.0.0.0 --port 8000
```

> `APP_BASE_URL` 是探测流量访问本服务 mock 端点时使用的基址；容器内用回环地址。

## API 一览（均在 /docs 可交互调用）

| 方法 | 路径 | 作用 |
| --- | --- | --- |
| POST | `/mock/deps/{name}/config` | 预置依赖延迟(ms)与状态码 |
| GET  | `/mock/deps/{name}` | 模拟依赖端点 |
| POST | `/pods` | 登记 Pod（UID 自动生成或外部指定、依赖、时限、容器就绪） |
| GET  | `/pods`、`/pods/{name}` | 查询 Pod 现状 |
| PUT  | `/pods/{name}/container-ready` | 更新容器就绪状态 |
| POST | `/pods/{name}/replace` | 同名替换：新 UID、归档旧 UID、gate 复位 PENDING |
| POST | `/pods/{name}/declarations` | **多管理器声明**：按 Pod 名称 + 当前 UID 提交某管理器的完整清单 |
| POST | `/pods/{name}/probe` | 触发一轮探测，返回该轮完整结果 |
| POST | `/pods/{name}/business` | 试发业务请求；双就绪才接单，返回 `serving_uid` |
| GET  | `/rounds?pod=` | 每轮探测的不可变档案（含 `applied` 是否对当前 UID 生效） |
| GET  | `/probe-records` | 实际发包记录（归并等待者、排队/实发耗时、HTTP 状态） |
| GET  | `/business-records?pod=` | 业务接单/拒收记录 |
| POST | `/admin/reset` | 清空全部内存状态 |

## 多管理器依赖声明（平台组 / 应用组共管同一 Pod）

平台组与应用组可以各自向 `POST /pods/{name}/declarations` 提交**自己管理器的
完整依赖清单**，服务端按名称合并成该 Pod 的生效依赖清单，并返回每项归属。
请求体：

```json
{
  "manager": "platform",
  "uid": "<Pod 当前 UID>",
  "dependencies": [{"name": "redis", "timeout_seconds": 1.0}, {"name": "db"}]
}
```

语义（与实现一一对应）：

- **按 UID 定位**：提交必须带 Pod 当前 UID；过期 UID 返回 `409 STALE_UID`。
- **只处理无重名的 Pod**：Pod 登记清单若含重名，登记直接 422；同一份声明内
  依赖名重复返回 `422 DUPLICATE_DEPENDENCY`。单 Pod 的依赖合并也要求依赖名唯一。
- **提交 = 该管理器的完整清单**：每次整体替换该管理器此前的声明。
- **按名称合并**：Pod 登记时写入的既有依赖项归 `manual` 管理器；同名依赖只出现
  一次，`owners` 列出所有共同管理者。
- **同名同配置可共同管理**：只要归一化配置（url/method/expect_status/timeout）
  相同，两个管理器可同时持有。
- **同名不同配置整份拒绝**：返回 `409 DEPENDENCY_CONFLICT`，附 `conflicts`
  （含冲突项、期望配置、现有配置、现有管理器）；该次提交**不写入任何项**，
  原配置与归属保持不变。
- **撤回只撤自己的归属**：某一方从清单移除某项，仅去掉它的 `owners` 条目；
  仍有其他管理器持有时依赖保留，最后一方撤回才删除该项。
- **生效配置变化 -> gate 立即 PENDING**：不等待在途探测结束；若本轮有在途探测，
  它按**启动时冻结的清单**留档（`dep_snapshot` / `declaration_signature`），
  结束时不回写 gate（`applied=false`, `gate_applied=false`）。之后哪怕改回原
  清单也不改写那轮档案（用单调 `declaration_epoch` 判定期间是否变过）。
- **只改归属 -> 不打扰**：配置未变时 `signature_changed=false`，gate 保持原值，
  在途轮次继续有效并能正常回写 gate。

返回体含 `gate`、`gate_reset`、`signature_changed` 与 `effective`
（每项 `name` / `config` / `owners`）。`GET /pods/{name}` 同样返回
`effective`（带 owners）与各管理器的 `managers` 原始清单。

```bash
UID=$(curl -s localhost:8000/pods/web | jq -r .uid)
# 平台组声明 redis
curl -XPOST localhost:8000/pods/web/declarations -H 'Content-Type: application/json' \
  -d "{\"manager\":\"platform\",\"uid\":\"$UID\",\"dependencies\":[{\"name\":\"redis\"}]}"
# 应用组以同配置共管 redis，并新增 db
curl -XPOST localhost:8000/pods/web/declarations -H 'Content-Type: application/json' \
  -d "{\"manager\":\"application\",\"uid\":\"$UID\",\"dependencies\":[{\"name\":\"redis\"},{\"name\":\"db\"}]}"
```

## 演练步骤（短时限先超时 → 同名替换 → 接单）

```bash
# 1. 依赖延迟 1s
curl -XPOST localhost:8000/mock/deps/redis/config \
  -H 'Content-Type: application/json' -d '{"delay_ms":1000,"status":200}'

# 2. 登记 Pod，等待时限只有 0.3s，容器已就绪
curl -XPOST localhost:8000/pods -H 'Content-Type: application/json' -d '{
  "name":"web","dependencies":[{"name":"redis"}],
  "timeout_seconds":0.3,"container_ready":true}'

# 3. 探测 → TIMEOUT，gate=CLOSED（0.3s 即返回，不会傻等 1s）
curl -XPOST localhost:8000/pods/web/probe

# 4. 业务请求 → 503 拒收（gate 未打开）
curl -XPOST localhost:8000/pods/web/business

# 5. 同名替换（新 UID、时限放宽到 2s）
curl -XPOST localhost:8000/pods/web/replace -H 'Content-Type: application/json' -d '{
  "name":"web","dependencies":[{"name":"redis"}],
  "timeout_seconds":2.0,"container_ready":true}'

# 6. 再探 → OK，gate=OPEN；业务请求接单并返回新 UID
curl -XPOST localhost:8000/pods/web/probe
curl -XPOST localhost:8000/pods/web/business

# 7. 查每轮结果与实际发包记录
curl localhost:8000/rounds
curl localhost:8000/probe-records

# 8. 双管理器声明同一 Pod（见「多管理器依赖声明」一节）
UID=$(curl -s localhost:8000/pods/web | jq -r .uid)
curl -XPOST localhost:8000/pods/web/declarations -H 'Content-Type: application/json' \
  -d "{\"manager\":\"application\",\"uid\":\"$UID\",\"dependencies\":[{\"name\":\"redis\"}]}"
```

## 测试

```bash
.venv/bin/pip install pytest
.venv/bin/pytest -s tests/test_e2e.py
```

测试以子进程方式启动真实 uvicorn，通过 HTTP 端到端验证：

- `tests/test_e2e.py`：短时限先超时与恢复、singleflight 归并+独立计时、
  并发闸门分批、同名替换旧轮失效、非预期状态码与业务 gate 拒收/接单、轮次档案完整性。
- `tests/test_declarations.py`：共同管理、同名同配置合并、只撤归属与最后方撤回删除、
  同名不同配置整份拒绝、UID 过期/清单内重名、配置变更即 PENDING、在途探测按快照
  留档且不回写 gate（含改配置后又改回原清单）、只改归属保持 gate 与在途轮次有效。

## 目录结构

```
app/
  models.py    # Pod / Round / ProbeRecord 等内存模型、声明合并与请求体
  store.py     # 进程内集中注册表 + 声明合并/冲突判定（reconcile_declarations）
  engine.py    # ProbeEngine：singleflight + 并发信号量 + 独立计时
  main.py      # FastAPI 路由（mock 依赖、Pod、声明、探测、业务、档案）
  static/index.html  # 演练控制台
tests/test_e2e.py / tests/test_declarations.py
docker-compose.yml / Dockerfile / requirements.txt
```

## 已知边界（余项）

- 状态仅保存在单进程内存，重启即清空；未做多副本持久化/分布式锁。声明合并与
  gate 复位在同一进程锁内原子完成，但多副本之间不共享。
- 零依赖 Pod 探测时按「空集合全部通过」处理，gate 直接 `OPEN`。
- singleflight 的归并键是 `method + URL`，不区分请求头/请求体。
- 探测超时是每依赖独立计时（`timeout_seconds` 可在依赖项上单独覆盖），
  不是整轮统一截止时间。
- 声明合并是「全量替换单个管理器的清单」；系统不记录提交历史版本，只保留
  当前各管理器清单与合并结果（轮次档案另存启动快照）。
- 「最后一方撤回才删除」以**当前持有方**为准：若某项仍被 `manual`（Pod 登记
  遗留）持有，则需 `manual` 也撤回才会删除。这是「登记时的依赖归 manual」的
  直接结果，符合预期但需知悉。
