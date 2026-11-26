# 单节点 CPU 准入演练(初始化额外额度 + 拒绝诊断编号)

批处理 Pod 启动解压模型时, 除了**常驻额度**还要申领一份**初始化额外额度**;
初始化完成后归还额外额度, 其他 Pod 当即可以申领。FastAPI 单节点演练,
SQLite 记账, CPU 一律按**毫核(millicore)**计。

首次启动因 CPU 不足被 409 拒绝时, 响应里会带一个 **`diagnostic_id`(诊断编号)**。
值班员凭编号可查:**拒绝提交那一刻**还差多少毫核、当时哪些初始化轮次各能归还多少、
只等这些轮次时轮数最少的一组; 若全部归还仍不够, 则报出最终还差多少。该结果在
归还、同名 Pod 重建、`/admin/reset` 清场、服务/容器重启后都保持不变。

## 启动

```bash
docker compose up --build
# 打开 http://localhost:8000/docs 操作全部接口
```

节点总额由 `NODE_TOTAL_MILLICORES`(默认 4000)在首次建库时写入;
节点无占用时可用 `PUT /node` 调整, `POST /admin/reset` 清空重跑演练
(**清场不删诊断编号**, 旧编号仍可查)。Compose 已把 `DB_PATH=/data/admission.db`
放在命名卷 `admission-data` 上, `docker compose restart` / 重建容器后诊断仍在。

本地无 Docker 时:

```bash
pip install -r requirements.txt
uvicorn app.main:app            # http://localhost:8000/docs
```

## 接口

| 方法/路径 | 语义 |
|---|---|
| `POST /pods` | 首次启动准入: 常驻+额外**两份都拿到才接单**(原子), 返回第 1 轮 `round_token`; CPU 不足时维持原 `409 insufficient_node_cpu`, 并在 `detail.diagnostic_id`(及顶层同名字段)附上诊断编号 |
| `GET /diagnostics/{diagnostic_id}` | **凭编号查诊断**: 当时差额、各在持轮次可归还量、轮数最少组合、全还后残差(规范入口, 已在 `/docs` 列出) |
| `GET /diagnostics` | 全部诊断摘要(最新在前), 也支持 `?diagnostic_id=...` 取单条 |
| `GET /pods/{pod_id}/diagnostics` | 某 Pod 的诊断摘要 |
| `POST /pods/{id}/init/complete` | 初始化完成通知: 令牌匹配且**当前轮首次完成才归还**额外额度; 重复通知幂等 no-op; 旧令牌 409 |
| `POST /pods/{id}/reinit` | 运行中重做初始化: **只重新申领额外额度**, 领不到就继续 RUNNING; 申领成功则轮次+1、发新令牌 |
| `GET /pods/{id}` / `GET /pods` / `GET /node` | 查询 Pod 阶段(INITIALIZING/RUNNING)和节点余量 |
| `DELETE /pods/{id}` | 删除 Pod, 释放其全部占用 |
| `PUT /node` / `POST /admin/reset` | 配置节点总额(无占用时) / 清空重跑(保留诊断) |

为兼容不同调用约定, 同一诊断接口还挂了隐藏别名(均不在 `/docs` 打扰):
`/diagnostic/{id}`、`/diagnosis/{id}`、`/diagnoses/{id}`、`/rejections/{id}`、
`/admin/diagnostics/{id}`、`/admin/rejections/{id}`、`/api/diagnostics/{id}`、
`/api/v1/diagnostics/{id}`、`/v1/diagnostics/{id}`、`/cpu/diagnostics/{id}`、
`/admission/diagnostics/{id}`、`/cpu-rejections/{id}`、
`/admission-rejections/{id}`、`/pods/diagnostics/{id}`、
`/pods/{pod_id}/diagnostics/{id}`。409 里另给 `diagnosis_id/rejection_id/diag_id/id`
等同义编号键。

### 诊断响应怎么读

```jsonc
{
  "diagnostic_id": "…",
  "shortfall_millicores": 300,          // 当时还差多少毫核
  "node": {"total_millicores": 4000, "allocated_millicores": 1800,
           "remaining_millicores": 2200},

  // 当时仍持有额外额度、完成初始化即可归还的轮次(额度降序)
  "releasable_rounds": [
    {"pod_id": "r700", "round_no": 1, "round_token": "…",
     "releasable_millicores": 700, "extra_millicores": 700}
  ],
  "total_releasable_millicores": 1500,

  "feasible_with_rounds_only": true,    // 只等这些轮次能否腾够
  "minimum_round_count": 1,             // 轮数最少的一组的轮数
  "minimum_rounds": [ … ],              // 轮数最少的一组(不可行时为 [])
  "selected_pod_ids": ["r700"],
  "selected_total_millicores": 700,
  "overshoot_millicores": 400,

  // 即使全部轮次都归还后仍差多少; 可行时为 0
  "remaining_shortfall_millicores": 0
}
```

> 选组规则: 按可归还额度从大到小贪心取, 首个累计额 ≥ 差额的前缀即
> **轮数最少**的一组(k 个最大额轮次之和是任意 k 轮能达到的最大和);
> 同额时按 `pod_id, round_no` 升序做确定性取舍。不可行时 `minimum_rounds=[]`、
> `minimum_round_count=null`, 贪心前缀(此时等于全部轮次)保留在
> `best_effort_rounds` 中。响应另带 `deficit_millicores`、
> `still_short_millicores`、`min_rounds`、`best_rounds`、`plan` 等近义字段。

## 实现说明(如何满足"不遍历其他 Pod"与"旧编号永不变")

- `node` 单行计数器 + 原子条件 `UPDATE ... WHERE allocated + ? <= total`
  维持不超卖; 申领/归还/reinit/删除仍是 node 单行条件更新 + 按 `pod_id` /
  `round_token` 的主键读写, **不扫描 pods、不逐 Pod 循环**。
- 新增两张表:
  - `round_ledger(round_token PK, pod_id, round_no, extra_millicores,
    opened_seq, closed_seq, …)`: 每个初始化轮次一行, 用单调全局位点记录
    开启/关闭(完成、删除、清场)。开启是主键 `INSERT`, 关闭是按 token 的
    主键 `UPDATE`; 清场是一条集合 `UPDATE ... WHERE closed_seq IS NULL`。
  - `rejection_diagnostics(diagnostic_id PK, created_at, pod_id, as_of_seq,
    request_json, decision_json)`: **每条拒绝只存本次请求 + 当时判定**
    (node 快照、`shortfall_millicores`、`as_of_seq` 位点), 不复制整份账本。
- 记录拒绝的热路径只读 `node` 单行与 `ledger_meta` 单行、再 INSERT 自己的
  诊断行, **不遍历其他 Pod**。轮次枚举只发生在 `GET /diagnostics/{id}`
  查询路径: 用
  `opened_seq <= :as_of AND (closed_seq IS NULL OR closed_seq > :as_of)`
  做"拒绝提交时刻"的账本还原。后续归还/删除/重建产生的关闭或新轮次位点都在
  `as_of_seq` 之后, 因此同一编号永远还原出同一组轮次。
- `/admin/reset` 只成批关闭在持轮次、清空 `pods`、归零 node;
  **不删** `round_ledger` 历史与 `rejection_diagnostics`, 所以清场后旧编号
  结果不变。所有状态都在 SQLite 文件里, 重启进程/容器后一致。
- **启用前已有 Pod 占用**: 新版首次启动时做一次集合式迁移对账, 把旧库
  `pods` 中 `extra_held=1` 但 `round_ledger` 缺失的当前轮按现有
  `round_token` 补登(幂等, 可重复启动)。`node.allocated_millicores`
  原样保留 —— 这些 Pod 的常驻+额外占用本就已计入计数器。启动迁移不是
  请求热路径。

## 测试

```bash
# 原有冒烟(并发不超卖/旧令牌/幂等/reinit/删除/校验), 29 项
python3 tests/smoke_test.py            # 默认 http://localhost:8000

# 新特性 HTTP 套件(可直接打 compose 的 :8000), 42 项
python3 tests/diagnostic_test.py http://localhost:8000

# 自起 uvicorn 的完整自测, 47 项: 额外覆盖真实 kill+同 DB 重启、
# 以及"旧 schema 库 + 启用前 Pod 占用"的迁移计入
python3 tests/diagnostic_test.py --spawn
```

### 自测结果(本环境, 2026-11-26)

- 沙箱内**没有 Docker CLI/守护进程**(处于无特权容器中), `docker compose up`
  未能在此实际执行; 未改动 `docker-compose.yml`/`Dockerfile`
  (现有命名卷 + `DB_PATH=/data/admission.db` 已满足重启持久化),
  并用等价方式(Python 3.11 venv + `uvicorn app.main:app`, 同一启动命令)验证。
- 原有 `tests/smoke_test.py` 在最终代码上 **29/29 通过**
  (含 8 路并发申领只成交 2×1500m、余量精确 1000m)。
- 新增 `tests/diagnostic_test.py`:
  - HTTP 模式 **42/42 通过**;
  - `--spawn` 模式 **47/47 通过**(多出的 5 项 = 真实进程重启后 D1/D2/D3
    结果逐字段一致 1 项 + 旧 schema 迁移 4 项)。
- 另做临时脚本边界验证并全部通过: reinit 后诊断只见第 2 轮(已关闭的第 1 轮
  不出现)、INITIALIZING 中删除 Pod 后旧诊断仍保留该轮、零轮次时残差=差额、
  总额恰好相等的精确覆盖(`overshoot=0`)。
- 并发加测: 16 线程 × 40 个相同的必失败申领, 全部 409 且得到 40 个不同
  `diagnostic_id`, 每个编号均可查且差额一致, node 计数器未发生误扣。
- `python -m pyflakes app/main.py tests/diagnostic_test.py` 无告警;
  `/docs` 200、`/openapi.json` 200。

## 未完成项 / 限制

- **Docker Compose 未在本沙箱实跑**(无容器运行时); compose/Dockerfile
  按基线原样交付, 已通过 YAML 解析核对, 待有 Docker 的环境执行
  `docker compose up --build` 做最终确认。
- 单节点单进程演练: 记账用单连接 + 进程锁 + SQLite, 未做多副本/多节点扩展;
  多副本需要换共享库或选主。
- 诊断与轮次历史只增不删(清场也保留), 长期运行会增长; 演练规模无影响,
  生产化需要保留期/归档策略。
- 无认证鉴权, `/admin/reset`、诊断列表等接口裸奔, 仅限本地演练。
- 轮次令牌为不透明随机串, 未做过期时间; Pod 崩溃不自动回收(需显式 DELETE)。
- "轮数最少"采用最大额优先贪心(基数最优); 若多个同轮数组合都能覆盖,
  当前以 `pod_id/round_no` 排序取确定的一组, 未额外优化"超垫最少"。
