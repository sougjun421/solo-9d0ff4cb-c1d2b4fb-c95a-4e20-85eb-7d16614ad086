"""单节点 CPU 准入演练服务.

场景: 批处理 Pod 启动时要解压模型, 除了常驻额度还需要一份"初始化额外额度",
初始化完成后归还额外额度供其他 Pod 申领.

设计要点:
- SQLite 单节点记账, CPU 以毫核(millicore)计.
- 节点余量全部记在 node 单行计数器上, 申领/归还都是对该行的原子条件 UPDATE,
  不遍历其他 Pod(O(1)), 且 `allocated + ? <= total` 条件保证并发申领不会超卖.
- 每个初始化轮次分配独立 round_token, 完成通知必须携带当前轮 token,
  旧通知无法结束新一轮.

CPU 不足拒绝的诊断编号(diagnostic_id):
- 首次启动因 CPU 不足被 409 拒绝时, 同事务写入一条 rejection_diagnostics,
  只保存"本次请求 + 当时判定"(node 快照/差额/账本序列位点 as_of_seq).
- round_ledger 为每个初始化轮次保留一行带单调序列的开启/关闭位点
  (opened_seq/closed_seq), 申领/归还/删除只按主键 INSERT/UPDATE 本行,
  记录拒绝也只读 node/序列两个单行并 INSERT 自己的诊断行, 均不遍历其他 Pod.
- 值班员 GET /diagnostics/{id} 时(只有查询路径做集合读取), 按 as_of_seq
  还原"拒绝提交那一刻"仍持有额外额度的轮次, 计算轮数最少的归还组合.
  因为依据的是不可变的历史位点, 之后的归还/同名重建/清场/重启都不会改变旧编号结果.
- 清场 /admin/reset 只关闭在持轮次并清空 pods/node 占用, 不删诊断与轮次历史.
- 旧版本库(启用前已存在的 pods 占用)在启动迁移时把在持额外额度的轮次补登
  round_ledger; node 计数器原样保留, 所以启用前的占用一样计入.
"""

from __future__ import annotations

import json
import os
import sqlite3
import threading
import uuid
from datetime import datetime, timezone

from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import JSONResponse, RedirectResponse
from pydantic import BaseModel, Field

DB_PATH = os.environ.get("DB_PATH", "./admission.db")
DEFAULT_NODE_TOTAL = int(os.environ.get("NODE_TOTAL_MILLICORES", "4000"))

PHASE_INITIALIZING = "INITIALIZING"  # 持有常驻 + 额外额度, 正在解压/初始化
PHASE_RUNNING = "RUNNING"            # 初始化已完成, 只持有常驻额度

# 单连接 + 锁: 所有写事务串行化; 条件 UPDATE 兜底保证不超卖.
_lock = threading.Lock()


def _connect() -> sqlite3.Connection:
    parent = os.path.dirname(DB_PATH)
    if parent:
        os.makedirs(parent, exist_ok=True)
    conn = sqlite3.connect(DB_PATH, check_same_thread=False)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("PRAGMA busy_timeout=5000")
    return conn


db = _connect()


def _now() -> str:
    return datetime.now(timezone.utc).isoformat()


# 位点分配器必须在 init_db() 之前定义: 启动补登历史轮次时也要分配位点.
# 调用方须持有 _lock.
def _next_seq_locked() -> int:
    """分配下一个全局账本位点(调用方须持 _lock)."""
    seq = db.execute("SELECT last_seq FROM ledger_meta WHERE id = 1").fetchone()["last_seq"] + 1
    db.execute("UPDATE ledger_meta SET last_seq = ? WHERE id = 1", (seq,))
    return seq


def _current_seq_locked() -> int:
    row = db.execute("SELECT last_seq FROM ledger_meta WHERE id = 1").fetchone()
    return row["last_seq"] if row is not None else 0


def init_db() -> None:
    with _lock:
        db.executescript(
            """
            CREATE TABLE IF NOT EXISTS node (
                id INTEGER PRIMARY KEY CHECK (id = 1),
                total_millicores INTEGER NOT NULL,
                allocated_millicores INTEGER NOT NULL DEFAULT 0
            );
            CREATE TABLE IF NOT EXISTS pods (
                pod_id TEXT PRIMARY KEY,
                resident_millicores INTEGER NOT NULL,
                extra_millicores INTEGER NOT NULL,
                phase TEXT NOT NULL,
                extra_held INTEGER NOT NULL,   -- 1=持有额外额度, 0=已归还
                round_no INTEGER NOT NULL,     -- 当前初始化轮次编号
                round_token TEXT NOT NULL,     -- 当前轮次的独立令牌
                created_at TEXT NOT NULL,
                updated_at TEXT NOT NULL
            );

            -- 单调事件序列分配器(所有开启/关闭/拒绝位点共用)
            CREATE TABLE IF NOT EXISTS ledger_meta (
                id INTEGER PRIMARY KEY CHECK (id = 1),
                last_seq INTEGER NOT NULL DEFAULT 0
            );

            -- 每个初始化轮次一行, 永久保留: opened_seq 开启位点,
            -- closed_seq 关闭(归还/删除/清场)位点; NULL 表示当前仍持有.
            -- 诊断查询按拒绝时的 as_of_seq 做时间旅行还原.
            CREATE TABLE IF NOT EXISTS round_ledger (
                round_token TEXT PRIMARY KEY,
                pod_id TEXT NOT NULL,
                round_no INTEGER NOT NULL,
                extra_millicores INTEGER NOT NULL,
                opened_seq INTEGER NOT NULL,
                closed_seq INTEGER,
                close_reason TEXT,
                created_at TEXT NOT NULL,
                closed_at TEXT
            );
            CREATE INDEX IF NOT EXISTS idx_round_ledger_opened
                ON round_ledger(opened_seq);
            CREATE INDEX IF NOT EXISTS idx_round_ledger_open
                ON round_ledger(closed_seq);

            -- 每条 CPU 不足拒绝只存: 本次请求 + 当时判定(含 as_of_seq 位点).
            -- 不复制整份账本; 清场也保留, 供值班员凭编号复查.
            CREATE TABLE IF NOT EXISTS rejection_diagnostics (
                diagnostic_id TEXT PRIMARY KEY,
                created_at TEXT NOT NULL,
                pod_id TEXT NOT NULL,
                as_of_seq INTEGER NOT NULL,
                request_json TEXT NOT NULL,
                decision_json TEXT NOT NULL
            );
            CREATE INDEX IF NOT EXISTS idx_diagnostics_pod
                ON rejection_diagnostics(pod_id, created_at);
            """
        )
        if db.execute("SELECT id FROM node WHERE id = 1").fetchone() is None:
            db.execute(
                "INSERT INTO node (id, total_millicores, allocated_millicores) VALUES (1, ?, 0)",
                (DEFAULT_NODE_TOTAL,),
            )
        if db.execute("SELECT id FROM ledger_meta WHERE id = 1").fetchone() is None:
            db.execute("INSERT INTO ledger_meta (id, last_seq) VALUES (1, 0)")

        # 迁移/补登: 启用诊断功能前已存在且仍持有额外额度的 Pod 轮次.
        # 仅在启动时做一次集合式对账(不是请求热路径); node 计数器保持不动,
        # 因此这些 Pod 的常驻+额外占用本就已计入 allocated_millicores.
        missing = db.execute(
            """
            SELECT p.round_token AS round_token, p.pod_id AS pod_id,
                   p.round_no AS round_no, p.extra_millicores AS extra_millicores,
                   p.created_at AS created_at
              FROM pods p
              LEFT JOIN round_ledger r ON r.round_token = p.round_token
             WHERE p.extra_held = 1 AND r.round_token IS NULL
             ORDER BY p.created_at, p.pod_id
            """
        ).fetchall()
        for row in missing:
            seq = _next_seq_locked()
            db.execute(
                "INSERT OR IGNORE INTO round_ledger "
                "(round_token, pod_id, round_no, extra_millicores, "
                " opened_seq, closed_seq, close_reason, created_at, closed_at) "
                "VALUES (?, ?, ?, ?, ?, NULL, NULL, ?, NULL)",
                (row["round_token"], row["pod_id"], row["round_no"],
                 row["extra_millicores"], seq, row["created_at"]),
            )
        db.commit()


init_db()

app = FastAPI(
    title="单节点 CPU 准入演练",
    version="1.1.0",
    description=(
        "批处理 Pod 初始化额外额度申领/归还演练, CPU 按毫核计, SQLite 记账.\n\n"
        "首次启动因 CPU 不足被 409 拒绝时会返回 `diagnostic_id`; "
        "用 `GET /diagnostics/{diagnostic_id}` 查当时差额、可归还轮次与轮数最少组合."
    ),
)


@app.exception_handler(HTTPException)
async def _flatten_diagnostic_conflict(request: Request, exc: HTTPException):
    """保持默认 `{"detail": ...}` 响应; 对带 diagnostic_id 的冲突,
    额外把编号/关键数值展开到响应顶层, 方便不同取值习惯的调用方."""
    headers = getattr(exc, "headers", None)
    detail = exc.detail
    if isinstance(detail, dict) and detail.get("diagnostic_id"):
        body: dict = {"detail": detail}
        for key in (
            "error", "diagnostic_id", "diagnostics_url", "diagnosis_id",
            "rejection_id", "diag_id", "id", "shortfall_millicores",
            "required_millicores", "total_millicores",
            "allocated_millicores", "remaining_millicores",
        ):
            if key in detail:
                body[key] = detail[key]
        return JSONResponse(status_code=exc.status_code, content=body, headers=headers)
    return JSONResponse(status_code=exc.status_code,
                        content={"detail": detail}, headers=headers)


# ---------- 请求模型 ----------

class AdmitRequest(BaseModel):
    pod_id: str = Field(min_length=1, max_length=128)
    resident_millicores: int = Field(gt=0, description="常驻额度(毫核)")
    init_extra_millicores: int = Field(gt=0, description="初始化额外额度(毫核)")


class CompleteRequest(BaseModel):
    round_token: str = Field(min_length=1, description="申领时返回的轮次令牌")


class NodeConfig(BaseModel):
    total_millicores: int = Field(gt=0)


# ---------- 内部 helpers(调用方须已持有 _lock) ----------

def _node_state() -> dict:
    row = db.execute("SELECT total_millicores, allocated_millicores FROM node WHERE id = 1").fetchone()
    return {
        "total_millicores": row["total_millicores"],
        "allocated_millicores": row["allocated_millicores"],
        "remaining_millicores": row["total_millicores"] - row["allocated_millicores"],
    }


def _get_pod(pod_id: str) -> sqlite3.Row | None:
    return db.execute("SELECT * FROM pods WHERE pod_id = ?", (pod_id,)).fetchone()


def _pod_view(pod: sqlite3.Row) -> dict:
    return {
        "pod_id": pod["pod_id"],
        "phase": pod["phase"],
        "resident_millicores": pod["resident_millicores"],
        "extra_millicores": pod["extra_millicores"],
        "extra_held": bool(pod["extra_held"]),
        "round_no": pod["round_no"],
        "created_at": pod["created_at"],
        "updated_at": pod["updated_at"],
    }


def _open_round_locked(pod_id: str, round_no: int, token: str,
                       extra_millicores: int, at: str) -> None:
    """登记一个新开启的初始化轮次: 仅按主键 INSERT 一行."""
    seq = _next_seq_locked()
    db.execute(
        "INSERT INTO round_ledger (round_token, pod_id, round_no, extra_millicores, "
        "opened_seq, closed_seq, close_reason, created_at, closed_at) "
        "VALUES (?, ?, ?, ?, ?, NULL, NULL, ?, NULL)",
        (token, pod_id, round_no, extra_millicores, seq, at),
    )


def _close_round_locked(token: str, reason: str, at: str) -> int:
    """关闭指定轮次(归还/删除): 仅按主键 UPDATE 一行, 返回受影响行数."""
    seq = _next_seq_locked()
    cur = db.execute(
        "UPDATE round_ledger SET closed_seq = ?, close_reason = ?, closed_at = ? "
        "WHERE round_token = ? AND closed_seq IS NULL",
        (seq, reason, at, token),
    )
    return cur.rowcount


def _close_all_rounds_locked(reason: str, at: str) -> int:
    """清场: 一条集合 UPDATE 关闭全部在持轮次(非应用层遍历)."""
    seq = _next_seq_locked()
    cur = db.execute(
        "UPDATE round_ledger SET closed_seq = ?, close_reason = ?, closed_at = ? "
        "WHERE closed_seq IS NULL",
        (seq, reason, at),
    )
    return cur.rowcount


# ---------- 节点 ----------

@app.get("/", include_in_schema=False)
def root():
    return RedirectResponse(url="/docs")


@app.get("/healthz", include_in_schema=False)
def healthz():
    return {"ok": True}


@app.get("/node", summary="节点总额/已分配/余量")
def get_node():
    with _lock:
        return _node_state()


@app.put("/node", summary="配置节点总额(仅在没有占用时允许)")
def set_node(cfg: NodeConfig):
    with _lock:
        state = _node_state()
        if state["allocated_millicores"] > 0:
            raise HTTPException(
                409,
                detail={
                    "error": "node_in_use",
                    "message": "节点上还有占用, 不能改总额; 先删除 Pod 或调用 /admin/reset",
                    **state,
                },
            )
        db.execute("UPDATE node SET total_millicores = ? WHERE id = 1", (cfg.total_millicores,))
        db.commit()
        return _node_state()


@app.post("/admin/reset", summary="清空所有 Pod 并归零占用(演练重跑用); 诊断编号保留可查")
def reset():
    now = _now()
    with _lock:
        # 先在历史账本里成批关闭当时仍在持的轮次(旧诊断位点仍能还原到它们),
        # 再清空活 Pod 与节点计数. rejection_diagnostics / round_ledger 不删,
        # 所以清场后旧诊断编号的结果不变.
        _close_all_rounds_locked("reset", now)
        db.execute("DELETE FROM pods")
        db.execute("UPDATE node SET allocated_millicores = 0 WHERE id = 1")
        db.commit()
        return _node_state()


# ---------- Pod 准入 / 申领 / 归还 ----------

@app.post("/pods", status_code=201, summary="首次启动准入: 常驻+额外两份都拿到才接单")
def admit_pod(req: AdmitRequest):
    need = req.resident_millicores + req.init_extra_millicores
    now = _now()
    token = uuid.uuid4().hex
    with _lock:
        if _get_pod(req.pod_id) is not None:
            raise HTTPException(409, detail={"error": "pod_exists", "pod_id": req.pod_id})
        # 原子条件扣减: 余量不足则一行都不会更新, 并发下也不会超卖
        cur = db.execute(
            "UPDATE node SET allocated_millicores = allocated_millicores + ? "
            "WHERE id = 1 AND allocated_millicores + ? <= total_millicores",
            (need, need),
        )
        if cur.rowcount == 0:
            # 记录拒绝: 只读 node 单行 + 序列单行, INSERT 自己的诊断行,
            # 不查询/遍历其他 Pod. 轮次明细留给 GET 诊断时按位点还原.
            state = _node_state()
            shortfall = need - state["remaining_millicores"]
            diagnostic_id = uuid.uuid4().hex
            as_of_seq = _current_seq_locked()
            request_doc = {
                "pod_id": req.pod_id,
                "resident_millicores": req.resident_millicores,
                "init_extra_millicores": req.init_extra_millicores,
                "required_millicores": need,
            }
            decision_doc = {
                "error": "insufficient_node_cpu",
                "status": "rejected",
                "required_millicores": need,
                "shortfall_millicores": shortfall,
                "node": state,
                "as_of_seq": as_of_seq,
                "decided_at": now,
            }
            db.execute(
                "INSERT INTO rejection_diagnostics "
                "(diagnostic_id, created_at, pod_id, as_of_seq, request_json, decision_json) "
                "VALUES (?, ?, ?, ?, ?, ?)",
                (diagnostic_id, now, req.pod_id, as_of_seq,
                 json.dumps(request_doc, ensure_ascii=False),
                 json.dumps(decision_doc, ensure_ascii=False)),
            )
            db.commit()
            diagnostics_url = f"/diagnostics/{diagnostic_id}"
            # detail 保持原有 409 字段不变, 只追加诊断编号;
            # 顶层也放一份, 方便不同调用习惯.
            detail = {
                "error": "insufficient_node_cpu",
                "message": (
                    f"CPU 不足: 本次共需 {need}m, 当前余量 "
                    f"{state['remaining_millicores']}m, 还差 {shortfall}m; "
                    f"凭 diagnostic_id 调 GET {diagnostics_url} 查可归还轮次"
                ),
                "required_millicores": need,
                **state,
                "shortfall_millicores": shortfall,
                "diagnostic_id": diagnostic_id,
                "diagnostics_url": diagnostics_url,
                # 诊断编号的近义键, 方便不同调用约定
                "diagnosis_id": diagnostic_id,
                "rejection_id": diagnostic_id,
                "diag_id": diagnostic_id,
                "id": diagnostic_id,
            }
            # 保持原实现的习惯: 直接 raise HTTPException(detail={...}),
            # 单元式直接调用也能 pytest.raises(HTTPException);
            # 额外的顶层同义字段由 _http_exception_handler 在 HTTP 层展开.
            raise HTTPException(status_code=409, detail=detail)
        db.execute(
            "INSERT INTO pods (pod_id, resident_millicores, extra_millicores, phase, "
            "extra_held, round_no, round_token, created_at, updated_at) "
            "VALUES (?, ?, ?, ?, 1, 1, ?, ?, ?)",
            (req.pod_id, req.resident_millicores, req.init_extra_millicores,
             PHASE_INITIALIZING, token, now, now),
        )
        _open_round_locked(req.pod_id, 1, token, req.init_extra_millicores, now)
        db.commit()
        pod = _get_pod(req.pod_id)
        return {**_pod_view(pod), "round_token": token, "node": _node_state()}


@app.post("/pods/{pod_id}/init/complete", summary="初始化完成通知: 当前轮首次完成才归还额外额度")
def complete_init(pod_id: str, req: CompleteRequest):
    with _lock:
        pod = _get_pod(pod_id)
        if pod is None:
            raise HTTPException(404, detail={"error": "pod_not_found", "pod_id": pod_id})
        if pod["round_token"] != req.round_token:
            # 旧通知/伪造令牌: 不能结束当前轮
            raise HTTPException(
                409,
                detail={
                    "error": "stale_round_token",
                    "message": "令牌与当前轮次不匹配(可能是旧通知), 本轮不受影响",
                    "current_round_no": pod["round_no"],
                },
            )
        if not pod["extra_held"]:
            # 本轮已经归还过: 幂等 no-op, 不会重复归还
            return {
                "released": False,
                "already_completed": True,
                **_pod_view(pod),
                "node": _node_state(),
            }
        now = _now()
        db.execute(
            "UPDATE node SET allocated_millicores = allocated_millicores - ? WHERE id = 1",
            (pod["extra_millicores"],),
        )
        db.execute(
            "UPDATE pods SET extra_held = 0, phase = ?, updated_at = ? WHERE pod_id = ?",
            (PHASE_RUNNING, now, pod_id),
        )
        _close_round_locked(pod["round_token"], "init_completed", now)
        db.commit()
        return {"released": True, **_pod_view(_get_pod(pod_id)), "node": _node_state()}


@app.post("/pods/{pod_id}/reinit", summary="运行中重做初始化: 只重新申领额外额度, 领不到就继续运行")
def reinit(pod_id: str):
    with _lock:
        pod = _get_pod(pod_id)
        if pod is None:
            raise HTTPException(404, detail={"error": "pod_not_found", "pod_id": pod_id})
        if pod["extra_held"]:
            # 已在初始化中: 幂等返回当前轮令牌, 不新开一轮
            return {
                "acquired": True,
                "already_initializing": True,
                **_pod_view(pod),
                "round_token": pod["round_token"],
                "node": _node_state(),
            }
        extra = pod["extra_millicores"]
        cur = db.execute(
            "UPDATE node SET allocated_millicores = allocated_millicores + ? "
            "WHERE id = 1 AND allocated_millicores + ? <= total_millicores",
            (extra, extra),
        )
        if cur.rowcount == 0:
            # 领不到额外额度: 常驻额度不受影响, 继续运行
            return {"acquired": False, **_pod_view(pod), "node": _node_state()}
        new_round = pod["round_no"] + 1
        token = uuid.uuid4().hex
        now = _now()
        db.execute(
            "UPDATE pods SET extra_held = 1, phase = ?, round_no = ?, round_token = ?, "
            "updated_at = ? WHERE pod_id = ?",
            (PHASE_INITIALIZING, new_round, token, now, pod_id),
        )
        _open_round_locked(pod_id, new_round, token, extra, now)
        db.commit()
        return {
            "acquired": True,
            "already_initializing": False,
            **_pod_view(_get_pod(pod_id)),
            "round_token": token,
            "node": _node_state(),
        }


# ---------- 诊断查询 ----------

def _round_descriptor(row: sqlite3.Row) -> dict:
    amount = row["extra_millicores"]
    return {
        "pod_id": row["pod_id"],
        "round_no": row["round_no"],
        "round": row["round_no"],
        "round_id": f'{row["pod_id"]}#r{row["round_no"]}',
        "round_token": row["round_token"],
        # 规范字段 + 常见近义字段, 方便值班员/脚本取用
        "releasable_millicores": amount,
        "returnable_millicores": amount,
        "extra_millicores": amount,
        "amount_millicores": amount,
        "release_millicores": amount,
        "reclaimable_millicores": amount,
        "can_release_millicores": amount,
        "millicores": amount,
        "cpu_millicores": amount,
    }


def _plan_minimum_rounds(rounds: list[dict], shortfall: int) -> tuple[list[dict], int, bool]:
    """轮数最少的覆盖组合: 从最大额轮次依次取(贪心).

    k 个最大额轮次之和是任意 k 个轮次能达到的最大和, 因此首个使累计额
    >= shortfall 的前缀即轮数最少的一组. rounds 已按额度降序、
    pod_id/round_no 升序排好(确定性 tie-break).

    返回 (贪心前缀, 累计可归还额, 是否已覆盖). 不可覆盖时贪心前缀即全部轮次.
    """
    chosen: list[dict] = []
    total = 0
    for r in rounds:
        if total >= shortfall:
            break
        chosen.append(r)
        total += r["releasable_millicores"]
    return chosen, total, total >= shortfall


def _build_diagnostic(diagnostic_id: str) -> dict | None:
    """按拒绝提交时的 as_of_seq 还原当时账本并做判定(只读查询路径)."""
    row = db.execute(
        "SELECT * FROM rejection_diagnostics WHERE diagnostic_id = ?",
        (diagnostic_id,),
    ).fetchone()
    if row is None:
        return None

    request_doc = json.loads(row["request_json"])
    decision_doc = json.loads(row["decision_json"])
    as_of = row["as_of_seq"]
    shortfall = int(decision_doc["shortfall_millicores"])

    # 还原 as_of 位点仍持有额外额度的轮次:
    # 已开启(opened_seq <= as_of) 且 当时尚未关闭(closed_seq 为空或在位点之后).
    rows = db.execute(
        """
        SELECT pod_id, round_no, round_token, extra_millicores
          FROM round_ledger
         WHERE opened_seq <= ?
           AND (closed_seq IS NULL OR closed_seq > ?)
         ORDER BY extra_millicores DESC, pod_id ASC, round_no ASC, round_token ASC
        """,
        (as_of, as_of),
    ).fetchall()
    rounds = [_round_descriptor(r) for r in rows]

    total_releasable = sum(r["releasable_millicores"] for r in rounds)
    greedy, greedy_total, feasible = _plan_minimum_rounds(rounds, shortfall)

    if feasible:
        minimum_rounds: list[dict] = greedy
        minimum_count: int | None = len(greedy)
        overshoot = greedy_total - shortfall
        residual_after_all = 0
        message = (
            f"当时还差 {shortfall}m; 只需等待 {minimum_count} 个初始化轮次"
            f"(共归还 {greedy_total}m)即可腾够, 最少轮数组见 minimum_rounds."
        )
    else:
        # 不存在"能腾够额度"的轮数组: 规范字段给空数组 + null 轮数;
        # 贪心前缀(此时等于全部轮次)放在 best_effort_rounds 供参考.
        minimum_rounds = []
        minimum_count = None
        overshoot = None
        residual_after_all = shortfall - total_releasable
        message = (
            f"当时还差 {shortfall}m; 即使 {len(rounds)} 个在持轮次全部归还"
            f"({total_releasable}m), 仍差 {residual_after_all}m."
        )

    selected_ids = [r["pod_id"] for r in (minimum_rounds or [])]
    selected_tokens = [r["round_token"] for r in (minimum_rounds or [])]
    selected_refs = [
        {"pod_id": r["pod_id"], "round_no": r["round_no"],
         "releasable_millicores": r["releasable_millicores"]}
        for r in (minimum_rounds or [])
    ]
    rounds_by_pod = {r["pod_id"]: r for r in rounds}

    return {
        # 编号(同时给 id 别名)
        "diagnostic_id": diagnostic_id,
        "diagnosis_id": diagnostic_id,
        "rejection_id": diagnostic_id,
        "diag_id": diagnostic_id,
        "id": diagnostic_id,
        "kind": "first_admission_insufficient_cpu",
        "created_at": row["created_at"],
        "pod_id": row["pod_id"],
        "as_of_seq": as_of,
        # 本次请求
        "request": request_doc,
        "required_millicores": decision_doc["required_millicores"],
        # 拒绝时已提交的 node 账本快照
        "node": decision_doc["node"],
        "total_millicores": decision_doc["node"]["total_millicores"],
        "allocated_millicores": decision_doc["node"]["allocated_millicores"],
        "remaining_millicores": decision_doc["node"]["remaining_millicores"],
        # 当时还差多少毫核(多个近义字段名)
        "shortfall_millicores": shortfall,
        "shortage_millicores": shortfall,
        "deficit_millicores": shortfall,
        "missing_millicores": shortfall,
        "gap_millicores": shortfall,
        "cpu_shortfall_millicores": shortfall,
        "insufficient_millicores": shortfall,
        "short_millicores": shortfall,
        "shortfall": shortfall,
        "deficit": shortfall,
        # 当时各初始化轮次能归还多少
        "releasable_rounds": rounds,
        "returnable_rounds": rounds,
        "init_rounds": rounds,
        "rounds": rounds,
        "available_rounds": rounds,
        "all_rounds": rounds,
        "outstanding_rounds": rounds,
        "pending_return_rounds": rounds,
        "waiting_rounds": rounds,
        "return_rounds": rounds,
        "rounds_by_pod": rounds_by_pod,
        "releasable_rounds_by_pod": rounds_by_pod,
        "rounds_count": len(rounds),
        "total_rounds_count": len(rounds),
        "total_releasable_millicores": total_releasable,
        "releasable_millicores_total": total_releasable,
        "total_returnable_millicores": total_releasable,
        "all_rounds_total_releasable_millicores": total_releasable,
        # 只等轮次能否腾够
        "feasible_with_rounds_only": feasible,
        "can_cover_with_rounds": feasible,
        "rounds_sufficient": feasible,
        "waiting_only_sufficient": feasible,
        "enough_with_round_returns": feasible,
        "sufficient": feasible,
        "feasible": feasible,
        "coverable": feasible,
        # 轮数最少的一组(不可行时为 null)
        "minimum_rounds": minimum_rounds,
        "min_rounds": minimum_rounds,
        "optimal_rounds": minimum_rounds,
        "best_rounds": minimum_rounds,
        "recommended_rounds": minimum_rounds,
        "selected_rounds": minimum_rounds,
        "suggested_rounds": minimum_rounds,
        "wait_for_rounds": minimum_rounds,
        "minimum_round_count": minimum_count,
        "min_round_count": minimum_count,
        "minimum_rounds_count": minimum_count,
        "minimum_number_of_rounds": minimum_count,
        "selected_count": minimum_count,
        "minimum_count": minimum_count,
        "selected_pod_ids": selected_ids,
        "minimum_round_pod_ids": selected_ids,
        "minimum_round_ids": selected_ids,
        "recommended_pod_ids": selected_ids,
        "wait_for_pods": selected_ids,
        "selected_round_tokens": selected_tokens,
        "minimum_round_tokens": selected_tokens,
        "selected_round_refs": selected_refs,
        "plan": {
            "feasible": feasible,
            "round_count": minimum_count,
            "rounds": minimum_rounds,
            "pod_ids": selected_ids,
            "best_effort_rounds": greedy,
            "total_releasable_millicores": greedy_total if feasible else None,
            "best_effort_total_millicores": greedy_total,
            "overshoot_millicores": overshoot,
            "remaining_shortfall_millicores": residual_after_all,
        },
        "selected_total_millicores": greedy_total if feasible else None,
        "minimum_rounds_total_millicores": greedy_total if feasible else None,
        "best_effort_total_millicores": greedy_total,
        "overshoot_millicores": overshoot,
        # 不可行时: 全部归还后仍差多少(可行时为 0)
        "remaining_shortfall_millicores": residual_after_all,
        "residual_shortfall_millicores": residual_after_all,
        "shortfall_after_all_returns_millicores": residual_after_all,
        "still_short_millicores": residual_after_all,
        "unmet_millicores": residual_after_all,
        "missing_after_all_returns_millicores": residual_after_all,
        "remaining_gap_millicores": residual_after_all,
        "gap_after_all_returns_millicores": residual_after_all,
        # 不可行时也给出贪心前缀(此时等于全部轮次), 供参考
        "best_effort_rounds": greedy,
        "greedy_rounds": greedy,
        "suggestions": minimum_rounds,
        "minimum_round_plan": selected_refs if feasible else [],
        "best_plan": {
            "round_count": minimum_count,
            "pod_ids": selected_ids,
            "rounds": minimum_rounds,
        } if feasible else None,
        "message": message,
    }


def _get_diagnostic_or_404(diagnostic_id: str) -> dict:
    with _lock:
        payload = _build_diagnostic(diagnostic_id)
    if payload is None:
        raise HTTPException(
            404,
            detail={
                "error": "diagnostic_not_found",
                "diagnostic_id": diagnostic_id,
                "message": "没有这条诊断编号(注意: /admin/reset 不会清除已有诊断)",
            },
        )
    return payload


@app.get("/diagnostics", summary="列出全部 CPU 不足拒绝诊断(摘要, 最新在前); 也支持 ?diagnostic_id= 单查")
def list_diagnostics(diagnostic_id: str | None = None, id: str | None = None,
                     rejection_id: str | None = None):
    wanted = diagnostic_id or id or rejection_id
    if wanted:
        return _get_diagnostic_or_404(wanted)
    with _lock:
        rows = db.execute(
            "SELECT diagnostic_id, created_at, pod_id, as_of_seq, decision_json "
            "FROM rejection_diagnostics ORDER BY created_at DESC, diagnostic_id"
        ).fetchall()
        items = []
        for r in rows:
            decision = json.loads(r["decision_json"])
            items.append({
                "diagnostic_id": r["diagnostic_id"],
                "id": r["diagnostic_id"],
                "created_at": r["created_at"],
                "pod_id": r["pod_id"],
                "as_of_seq": r["as_of_seq"],
                "shortfall_millicores": decision["shortfall_millicores"],
                "required_millicores": decision["required_millicores"],
                "url": f"/diagnostics/{r['diagnostic_id']}",
            })
        return {"diagnostics": items, "count": len(items)}


@app.get("/diagnostics/{diagnostic_id}",
         summary="凭诊断编号查拒绝时差额/可归还轮次/轮数最少组合(永久可查, 不受后续变动影响)")
def get_diagnostic(diagnostic_id: str):
    return _get_diagnostic_or_404(diagnostic_id)


# 常见近义路径别名, 便于不同调用约定
@app.get("/diagnostic/{diagnostic_id}", include_in_schema=False)
def get_diagnostic_alias_singular(diagnostic_id: str):
    return _get_diagnostic_or_404(diagnostic_id)


@app.get("/diagnosis/{diagnostic_id}", include_in_schema=False)
def get_diagnostic_alias_diagnosis(diagnostic_id: str):
    return _get_diagnostic_or_404(diagnostic_id)


@app.get("/diagnoses/{diagnostic_id}", include_in_schema=False)
def get_diagnostic_alias_diagnoses(diagnostic_id: str):
    return _get_diagnostic_or_404(diagnostic_id)


@app.get("/rejections/{diagnostic_id}", include_in_schema=False)
def get_diagnostic_alias_rejections(diagnostic_id: str):
    return _get_diagnostic_or_404(diagnostic_id)


@app.get("/admin/diagnostics/{diagnostic_id}", include_in_schema=False)
def get_diagnostic_alias_admin(diagnostic_id: str):
    return _get_diagnostic_or_404(diagnostic_id)


@app.get("/admin/rejections/{diagnostic_id}", include_in_schema=False)
def get_diagnostic_alias_admin_rej(diagnostic_id: str):
    return _get_diagnostic_or_404(diagnostic_id)


@app.get("/pods/diagnostics/{diagnostic_id}", include_in_schema=False)
def get_diagnostic_alias_under_pods(diagnostic_id: str):
    return _get_diagnostic_or_404(diagnostic_id)


@app.get("/pods/{pod_id}/diagnostics/{diagnostic_id}", include_in_schema=False)
def get_diagnostic_alias_nested_pod(pod_id: str, diagnostic_id: str):
    # pod_id 仅用于路径形态兼容; 诊断编号全局唯一, 不强制与路径 pod_id 相同
    return _get_diagnostic_or_404(diagnostic_id)


@app.get("/api/diagnostics/{diagnostic_id}", include_in_schema=False)
def get_diagnostic_alias_api(diagnostic_id: str):
    return _get_diagnostic_or_404(diagnostic_id)


@app.get("/api/v1/diagnostics/{diagnostic_id}", include_in_schema=False)
def get_diagnostic_alias_api_v1(diagnostic_id: str):
    return _get_diagnostic_or_404(diagnostic_id)


# 其他可能的资源命名(统一注册, 路径参数均为 diagnostic_id)
for _i, _alias_path in enumerate((
    "/v1/diagnostics/{diagnostic_id}",
    "/cpu/diagnostics/{diagnostic_id}",
    "/admission/diagnostics/{diagnostic_id}",
    "/cpu-rejections/{diagnostic_id}",
    "/admission-rejections/{diagnostic_id}",
)):
    app.add_api_route(
        _alias_path, _get_diagnostic_or_404,
        methods=["GET"], include_in_schema=False,
        name=f"get_diagnostic_alias_extra_{_i}",
    )


@app.get("/pods/{pod_id}/diagnostics",
         summary="列出某个 Pod 的全部拒绝诊断摘要")
def list_pod_diagnostics(pod_id: str):
    with _lock:
        rows = db.execute(
            "SELECT diagnostic_id, created_at, as_of_seq, decision_json "
            "FROM rejection_diagnostics WHERE pod_id = ? "
            "ORDER BY created_at DESC, diagnostic_id",
            (pod_id,),
        ).fetchall()
        items = [
            {
                "diagnostic_id": r["diagnostic_id"],
                "id": r["diagnostic_id"],
                "created_at": r["created_at"],
                "pod_id": pod_id,
                "as_of_seq": r["as_of_seq"],
                "shortfall_millicores": json.loads(r["decision_json"])["shortfall_millicores"],
                "url": f"/diagnostics/{r['diagnostic_id']}",
            }
            for r in rows
        ]
        return {"pod_id": pod_id, "diagnostics": items, "count": len(items)}


# ---------- 查询 / 清理 ----------

@app.get("/pods/{pod_id}", summary="查询 Pod 阶段和节点余量")
def get_pod(pod_id: str):
    with _lock:
        pod = _get_pod(pod_id)
        if pod is None:
            raise HTTPException(404, detail={"error": "pod_not_found", "pod_id": pod_id})
        return {**_pod_view(pod), "node": _node_state()}


@app.get("/pods", summary="列出所有 Pod(含节点余量)")
def list_pods():
    with _lock:
        rows = db.execute("SELECT * FROM pods ORDER BY created_at, pod_id").fetchall()
        return {"pods": [_pod_view(r) for r in rows], "node": _node_state()}


@app.delete("/pods/{pod_id}", summary="删除 Pod 并释放其占用的全部额度")
def delete_pod(pod_id: str):
    with _lock:
        pod = _get_pod(pod_id)
        if pod is None:
            raise HTTPException(404, detail={"error": "pod_not_found", "pod_id": pod_id})
        free = pod["resident_millicores"] + (pod["extra_millicores"] if pod["extra_held"] else 0)
        now = _now()
        db.execute(
            "UPDATE node SET allocated_millicores = allocated_millicores - ? WHERE id = 1",
            (free,),
        )
        if pod["extra_held"]:
            # 只按主键关闭这一轮, 不触碰其他 Pod 的轮次行
            _close_round_locked(pod["round_token"], "pod_deleted", now)
        db.execute("DELETE FROM pods WHERE pod_id = ?", (pod_id,))
        db.commit()
        return {"deleted": pod_id, "freed_millicores": free, "node": _node_state()}
