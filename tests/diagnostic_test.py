#!/usr/bin/env python3
"""诊断编号(diagnostic_id)特性自测 —— 只用标准库.

覆盖任务要求:
- 首次启动 CPU 不足的原 409 响应里带诊断编号;
- 凭编号查当时差额 / 各初始化轮次可归还多少 / 轮数最少组合 / 全还后仍差多少;
- 归还与拒绝交错时, 旧编号结果冻结不变;
- 同名 Pod 重建后查旧编号仍是旧轮次;
- /admin/reset 清场后旧编号仍可查且结果一致;
- 未知编号 404, 路径别名可用.

两种运行方式:
  python3 tests/diagnostic_test.py [base_url]
      对已运行的服务跑 HTTP 断言(默认 http://localhost:8000, 与 compose 一致).

  python3 tests/diagnostic_test.py --spawn [port]
      自起本地 uvicorn(需要 fastapi/uvicorn 已装), 额外验证:
      1) 真实 kill + 同 DB 文件重启后旧编号结果不变;
      2) "启用前"旧 schema 库 + 已有 Pod 占用的迁移补登与计入.

退出码非 0 表示有失败项.
"""

from __future__ import annotations

import json
import os
import signal
import sqlite3
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.request

DEFAULT_BASE = "http://localhost:8000"

_failures: list[str] = []
_checks = 0


# ---------- HTTP helpers ----------

def req(method, path, body=None, base=DEFAULT_BASE):
    data = json.dumps(body).encode() if body is not None else None
    r = urllib.request.Request(
        base + path, data=data, method=method,
        headers={"Content-Type": "application/json"},
    )
    try:
        with urllib.request.urlopen(r, timeout=10) as resp:
            raw = resp.read()
            return resp.status, (json.loads(raw) if raw else {})
    except urllib.error.HTTPError as e:
        raw = e.read()
        return e.code, (json.loads(raw) if raw else {})


def check(name, cond, detail=""):
    global _checks
    _checks += 1
    mark = "PASS" if cond else "FAIL"
    if detail and not isinstance(detail, str):
        detail = json.dumps(detail, ensure_ascii=False, default=str)
    if len(detail) > 220:
        detail = detail[:217] + "..."
    print(f"[{mark}] {name}" + (f"  | {detail}" if detail else ""))
    if not cond:
        _failures.append(name)


def _did_of(reject_body):
    detail = reject_body.get("detail")
    if isinstance(detail, dict) and detail.get("diagnostic_id"):
        return detail["diagnostic_id"]
    return reject_body.get("diagnostic_id")


def diag_core(d):
    """提取决定诊断结果的稳定字段, 用于前后一致性比对."""
    return {
        "diagnostic_id": d["diagnostic_id"],
        "shortfall": d["shortfall_millicores"],
        "allocated": d["allocated_millicores"],
        "remaining": d["remaining_millicores"],
        "required": d["required_millicores"],
        "rounds": [
            (r["pod_id"], r["round_no"], r["round_token"], r["releasable_millicores"])
            for r in d["releasable_rounds"]
        ],
        "feasible": d["feasible_with_rounds_only"],
        "count": d["minimum_round_count"],
        "pick": d["selected_pod_ids"],
        "total_releasable": d["total_releasable_millicores"],
        "residual": d["remaining_shortfall_millicores"],
    }


def get_core(did, base=DEFAULT_BASE):
    st, d = req("GET", f"/diagnostics/{did}", base=base)
    assert st == 200, d
    return diag_core(d)


def admit(pod_id, resident, extra, base=DEFAULT_BASE):
    return req("POST", "/pods", {
        "pod_id": pod_id,
        "resident_millicores": resident,
        "init_extra_millicores": extra,
    }, base=base)


def complete(pod_id, token, base=DEFAULT_BASE):
    return req("POST", f"/pods/{pod_id}/init/complete",
               {"round_token": token}, base=base)


def reset_4000(base=DEFAULT_BASE):
    st, _ = req("POST", "/admin/reset", base=base)
    assert st == 200
    st, node = req("PUT", "/node", {"total_millicores": 4000}, base=base)
    assert st == 200, node


# ---------- 主 HTTP 套件 ----------

def run_http_suite(base=DEFAULT_BASE):
    print(f"== 诊断特性自测, 目标 {base} ==")

    # ---- 阶段 1: 409 带编号 + 单轮贪心最少 ----
    print("\n-- 阶段1: 原 409 附 diagnostic_id; 差额 300m, 1 个最大轮次即可 --")
    reset_4000(base)
    for pid, extra in [("r700", 700), ("r500", 500), ("r300", 300)]:
        st, b = admit(pid, 100, extra, base)
        check(f"{pid} 准入 201", st == 201, b if st != 201 else "")

    st, rejected = admit("x-one", 1500, 1000, base)  # need 2500, remaining 2200
    check("CPU 不足仍返回 409", st == 409, f"status={st}")
    did1 = _did_of(rejected)
    detail = rejected.get("detail", {})
    check("detail 内附 diagnostic_id(非空)", isinstance(did1, str) and len(did1) >= 8, did1)
    check("顶层也能取到同一个 diagnostic_id",
          rejected.get("diagnostic_id") == did1)
    check("原有 error/required/node 字段保留",
          detail.get("error") == "insufficient_node_cpu"
          and detail.get("required_millicores") == 2500
          and detail.get("total_millicores") == 4000
          and detail.get("allocated_millicores") == 1800
          and detail.get("remaining_millicores") == 2200,
          detail)
    check("409 内直接给出 shortfall_millicores=300",
          detail.get("shortfall_millicores") == 300, detail)

    st, d1 = req("GET", f"/diagnostics/{did1}", base=base)
    check("GET /diagnostics/{id} -> 200", st == 200, d1)
    amounts = [(r["pod_id"], r["releasable_millicores"]) for r in d1["releasable_rounds"]]
    check("当时三轮按额度降序各列可归还量",
          amounts == [("r700", 700), ("r500", 500), ("r300", 300)], amounts)
    check("shortfall=300 / totalReleasable=1500",
          d1["shortfall_millicores"] == 300
          and d1["total_releasable_millicores"] == 1500)
    check("只等轮次可行", d1["feasible_with_rounds_only"] is True)
    check("轮数最少=1 且贪心选最大 r700(确定性)",
          d1["minimum_round_count"] == 1 and d1["selected_pod_ids"] == ["r700"],
          (d1["minimum_round_count"], d1["selected_pod_ids"]))
    check("选中轮共 700, 超垫 400, 全还后残差 0",
          d1["selected_total_millicores"] == 700
          and d1["overshoot_millicores"] == 400
          and d1["remaining_shortfall_millicores"] == 0)
    st, alias = req("GET", f"/diagnostic/{did1}", base=base)
    check("单数路径别名 /diagnostic/{id} 可用且同结果",
          st == 200 and alias.get("diagnostic_id") == did1)

    # ---- 阶段 2: 需要两轮 ----
    print("\n-- 阶段2: 差额 700m, 没有单轮够, 最少 2 轮(500+300) --")
    reset_4000(base)
    admit("p500", 100, 500, base)
    admit("p300", 100, 300, base)  # allocated 1000, remaining 3000
    st, b = admit("x-two", 3000, 700, base)  # need 3700 -> shortfall 700
    did2 = _did_of(b)
    check("构造出 409", st == 409 and bool(did2), b)
    d2 = req("GET", f"/diagnostics/{did2}", base=base)[1]
    check("最少轮数=2 且选择 [p500,p300]",
          d2["minimum_round_count"] == 2 and d2["selected_pod_ids"] == ["p500", "p300"],
          (d2.get("minimum_round_count"), d2.get("selected_pod_ids")))
    check("两轮合计 800 >= 700",
          d2["selected_total_millicores"] == 800
          and d2["feasible_with_rounds_only"] is True)

    # ---- 阶段 3: 归还/拒绝交错 + 同名重建 + 不可行 + 清场 ----
    print("\n-- 阶段3: 归还与拒绝交错; 同名重建; 全还仍不够; 清场后旧编号不变 --")
    reset_4000(base)
    st, a = admit("dup-a", 1000, 500, base)
    token_a_old = a["round_token"]
    st, b = admit("dup-b", 1000, 500, base)
    token_b = b["round_token"]
    check("a/b 就位, 余量 1000", req("GET", "/node", base=base)[1]["remaining_millicores"] == 1000)

    st, r1 = admit("wait-x", 1000, 500, base)  # need1500 short500
    dx1 = _did_of(r1)
    check("D1 409", st == 409 and bool(dx1))
    core_x1_before = get_core(dx1, base)
    check("D1 当时有 a/b 两轮, 平局按 pod_id 选 a",
          [p for p, *_ in core_x1_before["rounds"]] == ["dup-a", "dup-b"]
          and core_x1_before["pick"] == ["dup-a"],
          core_x1_before["rounds"])

    st, c = complete("dup-a", token_a_old, base)
    check("a 归还 500m", st == 200 and c["released"]
          and req("GET", "/node", base=base)[1]["remaining_millicores"] == 1500)

    st, r2 = admit("wait-y", 1500, 500, base)  # need2000, remaining1500 -> short500
    dx2 = _did_of(r2)
    check("a 归还后 y 仍差 500 被拒(D2)", st == 409 and bool(dx2))
    core_x2 = get_core(dx2, base)
    check("D2 只看到尚未归还的 b 轮并选 b",
          [p for p, *_ in core_x2["rounds"]] == ["dup-b"]
          and core_x2["pick"] == ["dup-b"], core_x2)

    check("交错后 D1 仍冻结为 a/b 两轮且选 a",
          get_core(dx1, base) == core_x1_before)

    st, _ = complete("dup-b", token_b, base)
    check("b 也归还", st == 200)
    check("b 归还后 D1/D2 结果都不变",
          get_core(dx1, base) == core_x1_before and get_core(dx2, base) == core_x2)

    # 删除 a(已 RUNNING, 只释放常驻 1000), 同名重建但额度不同
    st, dl = req("DELETE", "/pods/dup-a", base=base)
    check("删除旧 dup-a", st == 200 and dl["freed_millicores"] == 1000, dl)
    st, a2 = admit("dup-a", 500, 900, base)
    check("同名 dup-a 重建(500+900)", st == 201, a2 if st != 201 else "")
    token_a_new = a2["round_token"]
    check("重建后是新轮次令牌", token_a_new != token_a_old)

    core_x1_rebuild = get_core(dx1, base)
    check("同名重建后查 D1 仍是旧 a#1/旧 token/500m + b#1/500m",
          core_x1_rebuild == core_x1_before
          and core_x1_rebuild["rounds"][0][2] == token_a_old,
          core_x1_rebuild["rounds"])
    check("同名重建后 D2 仍是旧 b 轮", get_core(dx2, base) == core_x2)

    # 不可行: 当前 allocated = b常驻1000 + 新a1400 = 2400, remaining1600
    st, r3 = admit("big-z", 3000, 500, base)  # need3500 short1900
    dx3 = _did_of(r3)
    check("big-z 被 409", st == 409 and bool(dx3))
    d3 = req("GET", f"/diagnostics/{dx3}", base=base)[1]
    check("当前只有新 a 的 900m 轮次",
          [(r["pod_id"], r["releasable_millicores"]) for r in d3["releasable_rounds"]]
          == [("dup-a", 900)], d3["releasable_rounds"])
    check("全还 900 仍不够: feasible=false, count=null, minimum_rounds=[], 还差 1000m",
          d3["feasible_with_rounds_only"] is False
          and d3["minimum_round_count"] is None
          and d3["minimum_rounds"] == []
          and len(d3["best_effort_rounds"]) == 1
          and d3["total_releasable_millicores"] == 900
          and d3["remaining_shortfall_millicores"] == 1000,
          (d3.get("feasible"), d3.get("minimum_round_count"),
           d3.get("remaining_shortfall_millicores")))
    core_x3 = diag_core(d3)

    # 清场: 诊断必须原样保留
    st, _ = req("POST", "/admin/reset", base=base)
    check("清场 200", st == 200)
    st, lst = req("GET", "/pods", base=base)
    check("清场后 /pods 为空且余量回 4000",
          st == 200 and lst["pods"] == [] and lst["node"]["remaining_millicores"] == 4000)
    check("清场后 D1/D2/D3 核心结果完全一致",
          get_core(dx1, base) == core_x1_before
          and get_core(dx2, base) == core_x2
          and get_core(dx3, base) == core_x3)

    st, nf = req("GET", "/diagnostics/does-not-exist", base=base)
    check("未知编号 404 + diagnostic_not_found",
          st == 404 and nf.get("detail", {}).get("error") == "diagnostic_not_found", nf)

    st, listing = req("GET", "/diagnostics", base=base)
    ids = {x["diagnostic_id"] for x in listing.get("diagnostics", [])}
    check("GET /diagnostics 列表包含 D1/D2/D3",
          st == 200 and {dx1, dx2, dx3} <= ids, f"count={listing.get('count')}")
    st, q = req("GET", f"/diagnostics?diagnostic_id={dx1}", base=base)
    check("?diagnostic_id= 查询参数也能取单条",
          st == 200 and q.get("diagnostic_id") == dx1)

    # pod 重名冲突不是 CPU 不足诊断
    reset_4000(base)
    admit("dup-name", 100, 100, base)
    st, conflict = admit("dup-name", 100, 100, base)
    check("存活同名 Pod 重复申领仍是原 409 pod_exists",
          st == 409 and conflict.get("detail", {}).get("error") == "pod_exists", conflict)

    return {"D1": dx1, "D2": dx2, "D3": dx3,
            "cores": {"D1": core_x1_before, "D2": core_x2, "D3": core_x3}}


# ---------- --spawn 编排: 真重启 + 旧库迁移 ----------

REPO_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


def _wait_health(base, proc=None, timeout=40.0):
    deadline = time.time() + timeout
    while time.time() < deadline:
        if proc is not None and proc.poll() is not None:
            raise RuntimeError(f"uvicorn 提前退出 code={proc.returncode}")
        try:
            with urllib.request.urlopen(base + "/healthz", timeout=2) as r:
                if r.status == 200:
                    return
        except Exception:
            time.sleep(0.4)
    raise RuntimeError("等待 /healthz 超时")


def _spawn_uvicorn(port, db_path):
    log = open(db_path + ".uvicorn.log", "ab")
    env = dict(os.environ, DB_PATH=db_path, NODE_TOTAL_MILLICORES="4000")
    proc = subprocess.Popen(
        [sys.executable, "-m", "uvicorn", "app.main:app",
         "--host", "127.0.0.1", "--port", str(port), "--log-level", "warning"],
        cwd=REPO_ROOT, env=env, stdout=log, stderr=subprocess.STDOUT,
    )
    _wait_health(f"http://127.0.0.1:{port}", proc)
    return proc, log


def _stop(proc, log):
    if proc.poll() is None:
        proc.send_signal(signal.SIGTERM)
        try:
            proc.wait(timeout=10)
        except subprocess.TimeoutExpired:
            proc.kill()
    try:
        log.close()
    except Exception:
        pass


def _seed_old_schema(path):
    for suffix in ("", "-wal", "-shm"):
        try:
            os.remove(path + suffix)
        except FileNotFoundError:
            pass
    c = sqlite3.connect(path)
    c.executescript(
        """
        CREATE TABLE node (id INTEGER PRIMARY KEY CHECK (id = 1),
          total_millicores INTEGER NOT NULL,
          allocated_millicores INTEGER NOT NULL DEFAULT 0);
        CREATE TABLE pods (pod_id TEXT PRIMARY KEY,
          resident_millicores INTEGER NOT NULL,
          extra_millicores INTEGER NOT NULL, phase TEXT NOT NULL,
          extra_held INTEGER NOT NULL, round_no INTEGER NOT NULL,
          round_token TEXT NOT NULL, created_at TEXT NOT NULL,
          updated_at TEXT NOT NULL);
        INSERT INTO node VALUES (1, 4000, 2700);
        INSERT INTO pods VALUES
          ('old1', 1000, 500, 'INITIALIZING', 1, 1, 'tok-old1', 't', 't'),
          ('old2',  500, 300, 'INITIALIZING', 1, 1, 'tok-old2', 't', 't'),
          ('old3',  400, 600, 'RUNNING',      0, 2, 'tok-old3', 't', 't');
        """
    )
    c.commit()
    c.close()


def run_spawn_mode(port=8021):
    global DEFAULT_BASE
    tmp = tempfile.mkdtemp(prefix="diag-selftest-")
    db_path = os.path.join(tmp, "main.db")
    base = f"http://127.0.0.1:{port}"
    DEFAULT_BASE = base

    proc = log = None
    try:
        print("== spawn 模式: 启动 uvicorn(临时 DB) ==")
        proc, log = _spawn_uvicorn(port, db_path)
        ids = run_http_suite(base)

        print("\n-- 阶段4(重启): kill 服务, 用同一 DB 文件重新启动 --")
        before = {name: get_core(ids[name], base) for name in ("D1", "D2", "D3")}
        _stop(proc, log)
        proc, log = _spawn_uvicorn(port, db_path)
        after = {name: get_core(ids[name], base) for name in ("D1", "D2", "D3")}
        check("真实进程重启后 D1/D2/D3 结果完全一致", before == after)

        print("\n-- 阶段5(迁移): 启用前旧 schema 库的已有占用必须计入 --")
        old_db = os.path.join(tmp, "old.db")
        _seed_old_schema(old_db)
        proc2, log2 = _spawn_uvicorn(port + 1, old_db)
        try:
            b2 = f"http://127.0.0.1:{port + 1}"
            st, node = req("GET", "/node", base=b2)
            check("旧库 node 占用原样保留 allocated=2700/remaining=1300",
                  st == 200 and node["allocated_millicores"] == 2700
                  and node["remaining_millicores"] == 1300, node)
            st, r = admit("new-x", 1500, 500, b2)  # need2000 short700
            did = _did_of(r)
            check("旧库占用下 new-x 被 409 并给编号", st == 409 and bool(did), r)
            d = req("GET", f"/diagnostics/{did}", base=b2)[1]
            pairs = [(x["pod_id"], x["releasable_millicores"])
                     for x in d["releasable_rounds"]]
            check("补登了启用前在持的 old1=500/old2=300, RUNNING 的 old3 不在内",
                  pairs == [("old1", 500), ("old2", 300)], pairs)
            check("旧轮次下最少 2 轮 [old1,old2] 覆盖 700m 差额",
                  d["shortfall_millicores"] == 700
                  and d["minimum_round_count"] == 2
                  and d["selected_pod_ids"] == ["old1", "old2"],
                  (d.get("shortfall_millicores"), d.get("selected_pod_ids")))
        finally:
            _stop(proc2, log2)
    finally:
        if proc is not None:
            _stop(proc, log)

    print(f"\n== spawn 自测结果: {_checks - len(_failures)}/{_checks} 通过 ==")
    if _failures:
        print("失败项:", *_failures, sep="\n  - ")
        return 1
    print("全部通过")
    return 0


def main(argv):
    if "--spawn" in argv:
        rest = [a for a in argv if a != "--spawn"]
        port = int(rest[0]) if rest else 8021
        return run_spawn_mode(port)

    base = argv[0] if argv else DEFAULT_BASE
    run_http_suite(base)
    print(f"\n== 结果: {_checks - len(_failures)}/{_checks} 通过 ==")
    if _failures:
        print("失败项:", *_failures, sep="\n  - ")
        return 1
    print("全部通过")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
