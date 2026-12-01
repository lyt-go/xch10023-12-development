"""Durable handoff queue. Each acquisition and acknowledgement is a single transaction.

值班节点可持「代领授权凭证」替同消费组的原节点领取投递。授权只覆盖指定的
消费组与值班节点，到期或撤销后立即失效；每次签发的租约都记录责任节点，
一条投递同一时刻只保留一份能用于完成回执的有效租约。
"""

from contextlib import contextmanager
from datetime import datetime, timezone
import os
from pathlib import Path
import sqlite3
import time
from uuid import uuid4

from fastapi import APIRouter, HTTPException
from pydantic import BaseModel, Field

router = APIRouter(prefix="/api/dispatch", tags=["投递"])

LEASE_SECONDS = 60


def now() -> float:
    """统一时钟，测试可替换以模拟换班时刻。"""
    return time.time()


class Delivery(BaseModel):
    reference: str = Field(min_length=1, max_length=100, pattern=r"\S")
    message: str = Field(min_length=1, max_length=2000, pattern=r"\S")
    consumer_group: str | None = Field(default=None, max_length=100)


class Lease(BaseModel):
    worker: str = Field(min_length=1, max_length=100, pattern=r"\S")
    # 代领授权凭证：值班节点替同组原节点领取时必须出示。
    credential: str | None = Field(default=None, max_length=100)
    # 只领取指定消费组的投递。
    consumer_group: str | None = Field(default=None, max_length=100)
    # 直接指定投递（用于同编号重试或跨组领取的核对）。
    job_id: int | None = Field(default=None)
    # 同一领取请求的重试编号：编号相同则原样返回已签发租约，不发第二份。
    idempotency_key: str | None = Field(default=None, min_length=1, max_length=100)


class Receipt(BaseModel):
    token: str = Field(min_length=1, max_length=100)


class GrantIssue(BaseModel):
    consumer_group: str = Field(min_length=1, max_length=100, pattern=r"\S")
    worker: str = Field(min_length=1, max_length=100, pattern=r"\S")
    original_worker: str | None = Field(default=None, max_length=100)
    # 支持 epoch 秒（数字/数字字符串）或 ISO 8601 时刻。
    expires_at: float | str


@contextmanager
def database():
    path = Path(os.environ.get("DISPATCH_DB", "runtime/dispatch.sqlite3"))
    path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(path, timeout=10)
    conn.row_factory = sqlite3.Row
    try:
        with conn:
            conn.execute(
                "CREATE TABLE IF NOT EXISTS deliveries (id INTEGER PRIMARY KEY, reference TEXT UNIQUE NOT NULL, message TEXT NOT NULL, worker TEXT, token TEXT, expires REAL, done INTEGER NOT NULL DEFAULT 0, consumer_group TEXT, lease_owner TEXT)"
            )
            conn.execute(
                "CREATE TABLE IF NOT EXISTS grants (credential TEXT PRIMARY KEY, consumer_group TEXT NOT NULL, worker TEXT NOT NULL, original_worker TEXT, issued_at REAL NOT NULL, expires_at REAL NOT NULL, revoked INTEGER NOT NULL DEFAULT 0)"
            )
            conn.execute(
                "CREATE TABLE IF NOT EXISTS leases (id INTEGER PRIMARY KEY AUTOINCREMENT, delivery_id INTEGER NOT NULL, reference TEXT NOT NULL, worker TEXT NOT NULL, lease_owner TEXT NOT NULL, credential TEXT, consumer_group TEXT, token TEXT NOT NULL, claimed_at REAL NOT NULL, expires REAL NOT NULL, idempotency_key TEXT UNIQUE, completed INTEGER NOT NULL DEFAULT 0, completed_at REAL)"
            )
            _migrate_deliveries(conn)
            conn.execute("BEGIN IMMEDIATE")
            yield conn
    finally:
        conn.close()


def _migrate_deliveries(conn):
    """给旧库补齐代领功能需要的列，已存在则跳过。"""
    existing = {row["name"] for row in conn.execute("PRAGMA table_info(deliveries)")}
    for column in ("consumer_group", "lease_owner"):
        if column not in existing:
            conn.execute(f"ALTER TABLE deliveries ADD COLUMN {column} TEXT")


def parse_expires_at(value: float | str) -> float:
    if isinstance(value, (int, float)):
        return float(value)
    text = str(value).strip()
    try:
        return float(text)
    except ValueError:
        pass
    normalized = text.replace("Z", "+00:00")
    try:
        moment = datetime.fromisoformat(normalized)
    except ValueError as exc:
        raise HTTPException(422, "到期时刻需为 epoch 秒或 ISO 8601 时间") from exc
    if moment.tzinfo is None:
        moment = moment.replace(tzinfo=timezone.utc)
    return moment.timestamp()


def group_members(group: str) -> set[str]:
    """消费组的在册执行节点，来自消费者登记资料；资料不可用时按空集合处理。"""
    try:
        from app.store import store as workbench

        rows = workbench.rows("consumer")
    except Exception:
        return set()
    return {
        str(row.get("执行节点"))
        for row in rows
        if row.get("status") != "已撤回" and str(row.get("消费组")) == group
    }


def lease_state(row) -> str:
    if row["completed"]:
        return "已完成"
    return "执行中" if row["expires"] >= now() else "已过期"


def lease_view(row) -> dict:
    return dict(
        lease_id=row["id"],
        id=row["delivery_id"],
        reference=row["reference"],
        token=row["token"],
        worker=row["worker"],
        lease_owner=row["lease_owner"],
        credential=row["credential"],
        consumer_group=row["consumer_group"],
        claimed_at=row["claimed_at"],
        expires=row["expires"],
        idempotency_key=row["idempotency_key"],
        state=lease_state(row),
    )


def lease_audit_view(row) -> dict:
    # 回查接口面向责任追溯，不回显完成回执所需的 token。
    view = lease_view(row)
    view.pop("token")
    return view


def grant_state(row) -> str:
    if row["revoked"]:
        return "已撤销"
    return "有效" if row["expires_at"] > now() else "已过期"


def grant_view(row) -> dict:
    return dict(
        credential=row["credential"],
        consumer_group=row["consumer_group"],
        worker=row["worker"],
        original_worker=row["original_worker"],
        issued_at=row["issued_at"],
        expires_at=row["expires_at"],
        revoked=bool(row["revoked"]),
        state=grant_state(row),
    )


def public(row):
    state = (
        "已完成"
        if row["done"]
        else "执行中"
        if (row["expires"] or 0) >= now()
        else "待领取"
    )
    return dict(
        id=row["id"],
        reference=row["reference"],
        message=row["message"],
        state=state,
        worker=row["worker"],
        consumer_group=row["consumer_group"],
        lease_owner=row["lease_owner"],
    )


@router.post("/jobs")
def enqueue(item: Delivery):
    with database() as conn:
        conn.execute(
            "INSERT INTO deliveries(reference,message,consumer_group) VALUES (?,?,?) ON CONFLICT(reference) DO NOTHING",
            (item.reference, item.message, item.consumer_group),
        )
        row = conn.execute(
            "SELECT * FROM deliveries WHERE reference=?", (item.reference,)
        ).fetchone()
        if row["message"] != item.message:
            raise HTTPException(409, "该业务编号已用于另一条消息")
        return public(row)


@router.get("/jobs")
def jobs():
    with database() as conn:
        return [
            public(row)
            for row in conn.execute(
                "SELECT * FROM deliveries ORDER BY id DESC LIMIT 100"
            )
        ]


@router.get("/jobs/{job_id}")
def job_detail(job_id: int):
    with database() as conn:
        row = conn.execute(
            "SELECT * FROM deliveries WHERE id=?", (job_id,)
        ).fetchone()
        if row is None:
            raise HTTPException(404, "投递不存在")
        return public(row)


@router.get("/jobs/{job_id}/leases")
def job_leases(job_id: int):
    """一条投递的租约回查链：责任节点、代领凭证与每次签发记录都保留。"""
    with database() as conn:
        row = conn.execute(
            "SELECT id FROM deliveries WHERE id=?", (job_id,)
        ).fetchone()
        if row is None:
            raise HTTPException(404, "投递不存在")
        return [
            lease_audit_view(item)
            for item in conn.execute(
                "SELECT * FROM leases WHERE delivery_id=? ORDER BY id", (job_id,)
            )
        ]


@router.get("/responsibilities")
def responsibilities(worker: str, active_only: bool = True):
    """节点回查自己作为责任节点的租约，判断换班后是否需要重新办理。"""
    with database() as conn:
        sql = "SELECT * FROM leases WHERE lease_owner=?"
        if active_only:
            sql += " AND completed=0 AND expires>=?"
            params = (worker, now())
        else:
            params = (worker,)
        sql += " ORDER BY id"
        return [lease_audit_view(row) for row in conn.execute(sql, params)]


@router.post("/grants", status_code=201)
def issue_grant(item: GrantIssue):
    expires_at = parse_expires_at(item.expires_at)
    if expires_at <= now():
        raise HTTPException(422, "代领授权的到期时刻必须晚于当前时刻")
    credential = "GRANT-" + uuid4().hex
    with database() as conn:
        conn.execute(
            "INSERT INTO grants(credential,consumer_group,worker,original_worker,issued_at,expires_at) VALUES (?,?,?,?,?,?)",
            (
                credential,
                item.consumer_group,
                item.worker,
                item.original_worker,
                now(),
                expires_at,
            ),
        )
        row = conn.execute(
            "SELECT * FROM grants WHERE credential=?", (credential,)
        ).fetchone()
        return grant_view(row)


@router.get("/grants")
def list_grants():
    with database() as conn:
        return [
            grant_view(row)
            for row in conn.execute("SELECT * FROM grants ORDER BY issued_at DESC, credential")
        ]


@router.get("/grants/{credential}")
def get_grant(credential: str):
    with database() as conn:
        row = conn.execute(
            "SELECT * FROM grants WHERE credential=?", (credential,)
        ).fetchone()
        if row is None:
            raise HTTPException(404, "代领授权不存在")
        return grant_view(row)


@router.post("/grants/{credential}/revoke")
def revoke_grant(credential: str):
    with database() as conn:
        row = conn.execute(
            "SELECT * FROM grants WHERE credential=?", (credential,)
        ).fetchone()
        if row is None:
            raise HTTPException(404, "代领授权不存在")
        conn.execute(
            "UPDATE grants SET revoked=1 WHERE credential=?", (credential,)
        )
        row = conn.execute(
            "SELECT * FROM grants WHERE credential=?", (credential,)
        ).fetchone()
        return grant_view(row)


def _verify_credential(conn, item: Lease, current: float):
    """核对代领授权凭证：存在、未撤销、未到期且属于出示节点。"""
    grant = conn.execute(
        "SELECT * FROM grants WHERE credential=?", (item.credential,)
    ).fetchone()
    if grant is None:
        raise HTTPException(403, "代领授权凭证不存在")
    if grant["revoked"]:
        raise HTTPException(403, "代领授权已撤销，不能领取")
    if grant["expires_at"] <= current:
        raise HTTPException(403, "代领授权已到期，不能当作长期权限使用")
    if grant["worker"] != item.worker:
        raise HTTPException(403, "代领授权只签发给指定值班节点")
    return grant


def _select_target(conn, item: Lease, current: float):
    if item.job_id is not None:
        target = conn.execute(
            "SELECT * FROM deliveries WHERE id=?", (item.job_id,)
        ).fetchone()
        if target is None:
            raise HTTPException(404, "投递不存在")
        if target["done"]:
            raise HTTPException(409, "投递已完成，无需重复领取")
        return target
    target = conn.execute(
        "SELECT * FROM deliveries WHERE done=0 AND COALESCE(expires,0)<? "
        "AND (? IS NULL OR consumer_group=?) ORDER BY id LIMIT 1",
        (current, item.consumer_group, item.consumer_group),
    ).fetchone()
    if target is None:
        raise HTTPException(409, "暂时没有可领取的投递")
    return target


@router.post("/claim")
def claim(item: Lease):
    with database() as conn:
        current = now()

        # 同一请求重试：编号命中已签发租约时原样返回，绝不发第二份。
        if item.idempotency_key:
            prior = conn.execute(
                "SELECT * FROM leases WHERE idempotency_key=?",
                (item.idempotency_key,),
            ).fetchone()
            if prior is not None:
                if prior["worker"] != item.worker:
                    raise HTTPException(409, "相同请求编号已由其他节点使用")
                return lease_view(prior)

        target = _select_target(conn, item, current)

        # 一条投递只能有一份有效租约：冲突优先于授权判断，迟到回应也拿不到第二份。
        if (target["expires"] or 0) >= current:
            raise HTTPException(409, "该投递已有有效租约，不能重复发放")

        # 出示凭证时再核验，过期/撤销/越组都在发租约前拦下。
        grant = _verify_credential(conn, item, current) if item.credential else None

        group = target["consumer_group"]
        if group:
            if grant is None:
                if item.worker not in group_members(group):
                    raise HTTPException(403, "节点不在该消费组，且未提供有效代领授权")
            elif grant["consumer_group"] != group:
                raise HTTPException(403, "代领授权仅覆盖指定消费组，不能领取其他组的投递")
        elif grant is not None:
            # 授权只覆盖指定组，不能被当作普通成员的长期权限去领无组投递。
            raise HTTPException(403, "代领授权仅用于指定消费组的投递")

        token = uuid4().hex
        expires = current + LEASE_SECONDS
        # 代领时责任节点仍是原节点；普通领取时责任节点就是领取人。
        lease_owner = grant["original_worker"] if grant is not None else item.worker
        conn.execute(
            "UPDATE deliveries SET worker=?,token=?,expires=?,lease_owner=? WHERE id=?",
            (item.worker, token, expires, lease_owner, target["id"]),
        )
        cursor = conn.execute(
            "INSERT INTO leases(delivery_id,reference,worker,lease_owner,credential,consumer_group,token,claimed_at,expires,idempotency_key) "
            "VALUES (?,?,?,?,?,?,?,?,?,?)",
            (
                target["id"],
                target["reference"],
                item.worker,
                lease_owner,
                item.credential,
                group,
                token,
                current,
                expires,
                item.idempotency_key,
            ),
        )
        row = conn.execute(
            "SELECT * FROM leases WHERE id=?", (cursor.lastrowid,)
        ).fetchone()
        return lease_view(row)


@router.post("/jobs/{job_id}/ack")
def acknowledge(job_id: int, receipt: Receipt):
    with database() as conn:
        current = now()
        row = conn.execute("SELECT * FROM deliveries WHERE id=?", (job_id,)).fetchone()
        if row is None:
            raise HTTPException(404, "投递不存在")
        if row["token"] != receipt.token or (
            not row["done"] and row["expires"] < current
        ):
            raise HTTPException(409, "租约已失效，重新领取后确认")
        conn.execute("UPDATE deliveries SET done=1 WHERE id=?", (job_id,))
        # 只有持有当前有效 token 的那份租约能标记完成，回执责任人可回查。
        conn.execute(
            "UPDATE leases SET completed=1, completed_at=? WHERE delivery_id=? AND token=?",
            (current, job_id, receipt.token),
        )
        return dict(id=job_id, state="已完成")
