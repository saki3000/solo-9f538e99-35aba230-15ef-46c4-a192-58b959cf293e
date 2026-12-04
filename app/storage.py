"""归档账本与配额核算，含换机交接（handoff）清单导出/导入。

配额模型（与需求逐条对应）：

* ``limit_bytes``：正文容量上限（环境变量 ``BODY_QUOTA_BYTES``）。
* ``stored_bytes``（实存）：已核验、且仍在档案区等待值班员下载取走的首份转储字节。
  值班员确认取走后删除载荷，计入释放。
* ``reserved_bytes``（预留 / 在途暂存）：所有未结束上传会话已经落到暂存区的分段字节。
  分段一旦写入即占额度；会话完成归档时该字节转入 ``stored``（总量不变），
  被判重复 / 校验失败 / 主动断开 / 超时回收时删除暂存并归还。

开传（init）时用“当前实存 + 当前预留 + 本次声明总长度”做准入预检，超上限直接退回；
接收分段时逐段按真实占用复核，因此并发慢传导致超额时可以在接收途中退回。

换机交接（handoff）：

* 导出：把本机“已取走的首份”（``picked``，含再链式导出的 ``continued``）写成 JSON 清单，
  每条记录服务、构建号、原文件大小与 SHA-256。
* 导入：清单格式有误整份退回（一字不写）；格式合法后逐条登记——
  组不存在则写入 ``continued`` 记录并抢占组槽位（立即参与判重、不占容量、不提供下载）；
  组已存在则以本地首份为准，摘要一致记“已存在”（幂等，不新增记录），不一致记“冲突”；
  单条登记写库失败不波及其他条目，按实际落库结果列入“待重试”，重导可补齐。
"""
from __future__ import annotations

import hashlib
import logging
import os
import re
import shutil
import sqlite3
import threading
import time
import uuid
from pathlib import Path
from typing import Any

from .catalog import service_label
from .config import Settings

logger = logging.getLogger("archive.storage")

SLUG_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$")
SHA256_RE = re.compile(r"[0-9a-f]{64}")

ACTIVE_STATUSES = ("active", "paused")
TERMINAL_STATUSES = ("archived", "duplicate", "failed", "aborted")

# 换机交接清单格式标识与版本
HANDOFF_FORMAT = "crash-dump-archive-handoff"
HANDOFF_VERSION = 1


class ApiError(Exception):
    """可直接翻译成 JSON 响应的业务错误。"""

    def __init__(
        self,
        status: int,
        code: str,
        message: str,
        payload: dict[str, Any] | None = None,
    ) -> None:
        super().__init__(message)
        self.status = status
        self.code = code
        self.message = message
        self.payload = payload or {}


def validate_slug(value: Any, field: str) -> str:
    if not isinstance(value, str) or not SLUG_RE.match(value):
        raise ApiError(
            400,
            "invalid_slug",
            f"{field} 只能包含字母、数字、点、下划线、连字符，且以字母或数字开头（最长 64）",
            {"field": field, "value": value if isinstance(value, str) else None},
        )
    if value in {".", ".."} or "/" in value or "\\" in value:
        raise ApiError(400, "invalid_slug", f"{field} 含非法路径字符")
    return value


def human_bytes(num: int) -> str:
    value = float(num)
    for unit in ("B", "KiB", "MiB", "GiB", "TiB"):
        if value < 1024 or unit == "TiB":
            if unit == "B":
                return f"{int(value)} {unit}"
            return f"{value:.2f} {unit}"
        value /= 1024
    return f"{num} B"


def validate_handoff_manifest(manifest: Any) -> list[dict[str, Any]]:
    """校验换机清单格式；任何一项不符即整份退回（ApiError 400，调用方一字不写）。

    返回清洗后的条目列表（仅保留 service/build/size/sha256，去除完全重复的条目）。
    """
    if not isinstance(manifest, dict):
        raise ApiError(400, "manifest_invalid", "清单必须是 JSON 对象")
    fmt = manifest.get("format", HANDOFF_FORMAT)
    if fmt != HANDOFF_FORMAT:
        raise ApiError(
            400,
            "manifest_invalid",
            f"无法识别的清单格式标识: {fmt!r}（期望 {HANDOFF_FORMAT!r}）",
        )
    version = manifest.get("version", HANDOFF_VERSION)
    if (
        not isinstance(version, int)
        or isinstance(version, bool)
        or version != HANDOFF_VERSION
    ):
        raise ApiError(
            400,
            "manifest_invalid",
            f"不支持的清单版本: {version!r}（当前支持 {HANDOFF_VERSION}）",
        )
    entries = manifest.get("entries")
    if not isinstance(entries, list):
        raise ApiError(400, "manifest_invalid", "清单缺少 entries 数组")

    cleaned: list[dict[str, Any]] = []
    seen: dict[tuple[str, str], dict[str, Any]] = {}
    for i, item in enumerate(entries):
        tag = f"entries[{i}]"
        if not isinstance(item, dict):
            raise ApiError(400, "manifest_invalid", f"{tag} 必须是对象")
        service = item.get("service")
        build = item.get("build")
        for field, value in (("service", service), ("build", build)):
            if (
                not isinstance(value, str)
                or not SLUG_RE.match(value)
                or value in {".", ".."}
            ):
                raise ApiError(
                    400,
                    "manifest_invalid",
                    f"{tag}.{field} 非法: {value!r}"
                    "（字母数字开头，可含 . _ -，最长 64）",
                )
        size = item.get("size")
        if not isinstance(size, int) or isinstance(size, bool) or size <= 0:
            raise ApiError(
                400, "manifest_invalid", f"{tag}.size 必须是正整数: {size!r}"
            )
        sha256 = item.get("sha256")
        if not isinstance(sha256, str) or not SHA256_RE.fullmatch(sha256):
            raise ApiError(
                400,
                "manifest_invalid",
                f"{tag}.sha256 必须是 64 位小写十六进制: {sha256!r}",
            )
        key = (service, build)
        prev = seen.get(key)
        if prev is not None:
            if prev["sha256"] != sha256 or prev["size"] != size:
                raise ApiError(
                    400,
                    "manifest_invalid",
                    f"清单内同组条目摘要互相矛盾: {service}/{build}",
                )
            continue  # 完全相同的重复条目：去重，按一条处理
        record = {
            "service": service,
            "build": build,
            "size": size,
            "sha256": sha256,
        }
        seen[key] = record
        cleaned.append(record)
    return cleaned


SCHEMA = """
CREATE TABLE IF NOT EXISTS uploads (
    id              TEXT PRIMARY KEY,
    service         TEXT NOT NULL,
    build           TEXT NOT NULL,
    size            INTEGER NOT NULL,
    sha256          TEXT NOT NULL,
    chunk_size      INTEGER NOT NULL,
    chunk_count     INTEGER NOT NULL,
    received_bytes  INTEGER NOT NULL DEFAULT 0,
    status          TEXT NOT NULL,
    error           TEXT,
    reporter        TEXT,
    note            TEXT,
    created_at      REAL NOT NULL,
    updated_at      REAL NOT NULL,
    last_chunk_at   REAL
);
CREATE TABLE IF NOT EXISTS chunks (
    upload_id   TEXT NOT NULL REFERENCES uploads(id) ON DELETE CASCADE,
    seq         INTEGER NOT NULL,
    bytes       INTEGER NOT NULL,
    PRIMARY KEY (upload_id, seq)
);
CREATE TABLE IF NOT EXISTS groups (
    service            TEXT NOT NULL,
    build              TEXT NOT NULL,
    canonical_dump_id  TEXT,
    claimed_at         REAL,
    PRIMARY KEY (service, build)
);
CREATE TABLE IF NOT EXISTS dumps (
    id            TEXT PRIMARY KEY,
    service       TEXT NOT NULL,
    build         TEXT NOT NULL,
    size          INTEGER NOT NULL,
    sha256        TEXT NOT NULL,
    state         TEXT NOT NULL,              -- archived | duplicate | picked | continued
    reporter      TEXT,
    note          TEXT,
    created_at    REAL NOT NULL,               -- 核验完成时间
    archived_at   REAL,
    downloaded_at REAL,
    picked_at     REAL
);
CREATE INDEX IF NOT EXISTS idx_dumps_group ON dumps(service, build);
CREATE INDEX IF NOT EXISTS idx_uploads_status ON uploads(status, updated_at);
"""


class Storage:
    def __init__(self, settings: Settings) -> None:
        self.s = settings
        self.data_dir = Path(settings.data_dir)
        self.archive_dir = self.data_dir / "archive"
        self.staging_dir = self.data_dir / "staging"
        self.db_path = self.data_dir / "archive.db"
        self.data_dir.mkdir(parents=True, exist_ok=True)
        self.archive_dir.mkdir(parents=True, exist_ok=True)
        self.staging_dir.mkdir(parents=True, exist_ok=True)

        self._lock = threading.RLock()
        self.db = sqlite3.connect(
            str(self.db_path), check_same_thread=False, isolation_level=None
        )
        self.db.row_factory = sqlite3.Row
        self.db.execute("PRAGMA journal_mode=WAL")
        self.db.execute("PRAGMA busy_timeout=5000")
        self.db.execute("PRAGMA synchronous=NORMAL")
        self.db.execute("PRAGMA foreign_keys=ON")
        self.db.executescript(SCHEMA)
        self.reconcile_files()

    # ------------------------------------------------------------------ paths
    def upload_dir(self, uid: str) -> Path:
        return self.staging_dir / uid

    def part_path(self, uid: str, seq: int) -> Path:
        return self.upload_dir(uid) / "parts" / f"{seq:08d}.part"

    def assembled_path(self, uid: str) -> Path:
        return self.upload_dir(uid) / "assembled.bin"

    def archive_path(self, service: str, build: str, dump_id: str) -> Path:
        return self.archive_dir / service / build / f"{dump_id}.dump"

    # ------------------------------------------------------------------ quota
    def _quota_locked(self) -> dict[str, Any]:
        limit = self.s.quota_bytes
        stored = self.db.execute(
            "SELECT COALESCE(SUM(size), 0) FROM dumps WHERE state='archived'"
        ).fetchone()[0]
        reserved = self.db.execute(
            "SELECT COALESCE(SUM(received_bytes), 0) FROM uploads "
            "WHERE status IN ('active','paused')"
        ).fetchone()[0]
        # 在途会话声明的总长度（含尚未发送的分段），仅作展示/排障参考
        declared = self.db.execute(
            "SELECT COALESCE(SUM(size), 0) FROM uploads "
            "WHERE status IN ('active','paused')"
        ).fetchone()[0]
        used = int(stored) + int(reserved)
        return {
            "limit_bytes": int(limit),
            "stored_bytes": int(stored),
            "reserved_bytes": int(reserved),
            "used_bytes": used,
            "available_bytes": max(0, int(limit) - used),
            "declared_inflight_bytes": int(declared),
            "limit_human": human_bytes(int(limit)),
            "stored_human": human_bytes(int(stored)),
            "reserved_human": human_bytes(int(reserved)),
            "available_human": human_bytes(max(0, int(limit) - used)),
        }

    def quota(self) -> dict[str, Any]:
        with self._lock:
            return self._quota_locked()

    # ----------------------------------------------------------------- helpers
    def _get_upload_row(self, uid: str) -> sqlite3.Row | None:
        return self.db.execute("SELECT * FROM uploads WHERE id=?", (uid,)).fetchone()

    def _get_dump_row(self, did: str) -> sqlite3.Row | None:
        return self.db.execute("SELECT * FROM dumps WHERE id=?", (did,)).fetchone()

    @staticmethod
    def _dump_dict(row: sqlite3.Row) -> dict[str, Any]:
        return {
            "id": row["id"],
            "service": row["service"],
            "service_label": service_label(row["service"]),
            "build": row["build"],
            "size": row["size"],
            "size_human": human_bytes(row["size"]),
            "sha256": row["sha256"],
            "state": row["state"],
            "reporter": row["reporter"],
            "note": row["note"],
            "created_at": row["created_at"],
            "archived_at": row["archived_at"],
            "downloaded_at": row["downloaded_at"],
            "picked_at": row["picked_at"],
            "download_url": f"/api/dumps/{row['id']}/download"
            if row["state"] == "archived"
            else None,
        }

    def upload_status(self, uid: str) -> dict[str, Any]:
        with self._lock:
            row = self._get_upload_row(uid)
            if row is None:
                raise ApiError(404, "upload_not_found", f"上传会话不存在: {uid}")
            seqs = [
                r["seq"]
                for r in self.db.execute(
                    "SELECT seq FROM chunks WHERE upload_id=? ORDER BY seq", (uid,)
                )
            ]
            chunk_count = row["chunk_count"]
            received_set = set(seqs)
            missing = [s for s in range(chunk_count) if s not in received_set]
            return {
                "upload_id": uid,
                "service": row["service"],
                "service_label": service_label(row["service"]),
                "build": row["build"],
                "size": row["size"],
                "size_human": human_bytes(row["size"]),
                "sha256": row["sha256"],
                "chunk_size": row["chunk_size"],
                "chunk_count": chunk_count,
                "received_bytes": row["received_bytes"],
                "received_seq_count": len(seqs),
                "next_seq": missing[0] if missing else chunk_count,
                "received_seqs": seqs,
                "missing_seqs": missing,
                "status": row["status"],
                "error": row["error"],
                "reporter": row["reporter"],
                "created_at": row["created_at"],
                "updated_at": row["updated_at"],
                "quota": self._quota_locked(),
            }

    # -------------------------------------------------------------------- init
    def create_upload(
        self,
        service: Any,
        build: Any,
        size: Any,
        sha256: Any,
        chunk_size: Any = None,
        reporter: str | None = None,
        note: str | None = None,
    ) -> dict[str, Any]:
        service = validate_slug(service, "service")
        build = validate_slug(build, "build")
        if not isinstance(size, int) or isinstance(size, bool) or size <= 0:
            raise ApiError(400, "bad_size", "size 必须是正整数（先报总长度）")
        if not isinstance(sha256, str) or not re.fullmatch(r"[0-9a-f]{64}", sha256):
            raise ApiError(400, "bad_sha256", "sha256 必须是 64 位小写十六进制")
        if chunk_size is None:
            chunk_size = self.s.default_chunk_size
        if not isinstance(chunk_size, int) or isinstance(chunk_size, bool):
            raise ApiError(400, "bad_chunk_size", "chunk_size 必须是正整数")
        if chunk_size < 1 or chunk_size > self.s.max_chunk_bytes:
            raise ApiError(
                400,
                "chunk_size_out_of_range",
                f"chunk_size 需在 1..{self.s.max_chunk_bytes} 之间",
            )

        uid = uuid.uuid4().hex
        chunk_count = (size + chunk_size - 1) // chunk_size
        now = time.time()
        with self._lock:
            self.db.execute("BEGIN IMMEDIATE")
            try:
                q = self._quota_locked()
                # 开传准入：当前实存 + 在途预留 + 本份声明全长
                if q["stored_bytes"] + q["reserved_bytes"] + size > self.s.quota_bytes:
                    self.db.execute("ROLLBACK")
                    raise ApiError(
                        413,
                        "quota_exceeded",
                        "容量不足：按声明总长度预检，本次上报无法开传",
                        payload={
                            "quota": q,
                            "details": {
                                "stage": "init",
                                "incoming_bytes": size,
                                "required_after_admission": q["used_bytes"] + size,
                                "limit_bytes": self.s.quota_bytes,
                            },
                        },
                    )
                self.db.execute(
                    """
                    INSERT INTO uploads (
                        id, service, build, size, sha256, chunk_size, chunk_count,
                        received_bytes, status, reporter, note, created_at, updated_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, 0, 'active', ?, ?, ?, ?)
                    """,
                    (
                        uid, service, build, size, sha256, chunk_size, chunk_count,
                        reporter, note, now, now,
                    ),
                )
                self.db.execute("COMMIT")
            except ApiError:
                raise
            except Exception:
                try:
                    self.db.execute("ROLLBACK")
                except sqlite3.Error:
                    pass
                raise
        (self.upload_dir(uid) / "parts").mkdir(parents=True, exist_ok=True)
        return self.upload_status(uid)

    # ------------------------------------------------------------------ chunk
    def put_chunk(self, uid: str, seq: Any, data: bytes) -> dict[str, Any]:
        if not isinstance(seq, int) or isinstance(seq, bool):
            raise ApiError(400, "bad_seq", "分段序号必须是整数")
        if not isinstance(data, (bytes, bytearray)):
            raise ApiError(400, "bad_body", "分段请求体必须是二进制")
        data = bytes(data)
        n = len(data)
        if n == 0:
            raise ApiError(400, "empty_chunk", "分段不能为空")
        if n > self.s.max_chunk_bytes:
            raise ApiError(
                413,
                "chunk_too_large",
                f"单段 {n} 字节超过上限 {self.s.max_chunk_bytes}",
                payload={"details": {"seq": seq, "incoming_bytes": n}},
            )

        with self._lock:
            row = self._get_upload_row(uid)
            if row is None:
                raise ApiError(404, "upload_not_found", f"上传会话不存在: {uid}")
            if row["status"] in TERMINAL_STATUSES:
                raise ApiError(
                    409,
                    "upload_finished",
                    f"会话已结束（status={row['status']}），不能继续发送分段",
                    payload={"status": row["status"]},
                )
            chunk_count = row["chunk_count"]
            chunk_size = row["chunk_size"]
            size = row["size"]
            if seq < 0 or seq >= chunk_count:
                raise ApiError(
                    400,
                    "bad_seq",
                    f"分段序号越界：seq={seq}，合法范围 0..{chunk_count - 1}",
                )
            expected_len = min(chunk_size, size - seq * chunk_size)
            if n != expected_len:
                raise ApiError(
                    400,
                    "chunk_length_mismatch",
                    f"第 {seq} 段长度应为 {expected_len}，实际 {n}",
                    payload={"details": {"seq": seq, "expected": expected_len, "actual": n}},
                )

            existing = self.db.execute(
                "SELECT bytes FROM chunks WHERE upload_id=? AND seq=?", (uid, seq)
            ).fetchone()
            if existing is not None:
                # 幂等重传：同序号同长度直接视为成功（断点续传/网络重试）
                if existing["bytes"] == n:
                    part = self.part_path(uid, seq)
                    if not part.exists():
                        self._write_part(uid, seq, data)
                    return self.upload_status(uid)
                raise ApiError(
                    409,
                    "chunk_conflict",
                    f"第 {seq} 段已以不同长度提交（{existing['bytes']} != {n}）",
                )

            now = time.time()
            self.db.execute("BEGIN IMMEDIATE")
            tmp_path: Path | None = None
            try:
                q = self._quota_locked()
                # 接收途中逐段复核：实存 + 全部在途预留（含本会话已收段）+ 新段
                if q["stored_bytes"] + q["reserved_bytes"] + n > self.s.quota_bytes:
                    self.db.execute("ROLLBACK")
                    raise ApiError(
                        413,
                        "quota_exceeded",
                        "接收途中容量不足：该分段被退回，已收分段仍保留，可暂停、重试或断开",
                        payload={
                            "quota": q,
                            "details": {
                                "stage": "chunk",
                                "seq": seq,
                                "incoming_bytes": n,
                                "used_before_chunk": q["used_bytes"],
                                "required_after_chunk": q["used_bytes"] + n,
                                "limit_bytes": self.s.quota_bytes,
                            },
                        },
                    )
                tmp_path = self._write_part(uid, seq, data, atomic_tmp=True)
                self.db.execute(
                    "INSERT INTO chunks (upload_id, seq, bytes) VALUES (?, ?, ?)",
                    (uid, seq, n),
                )
                self.db.execute(
                    """
                    UPDATE uploads
                       SET received_bytes = received_bytes + ?,
                           updated_at = ?,
                           last_chunk_at = ?,
                           status = 'active'
                     WHERE id = ?
                    """,
                    (n, now, now, uid),
                )
                self.db.execute("COMMIT")
            except ApiError:
                if tmp_path is not None:
                    tmp_path.unlink(missing_ok=True)
                raise
            except Exception:
                try:
                    self.db.execute("ROLLBACK")
                except sqlite3.Error:
                    pass
                if tmp_path is not None:
                    tmp_path.unlink(missing_ok=True)
                raise
        return self.upload_status(uid)

    def _write_part(
        self, uid: str, seq: int, data: bytes, atomic_tmp: bool = False
    ) -> Path | None:
        parts_dir = self.upload_dir(uid) / "parts"
        parts_dir.mkdir(parents=True, exist_ok=True)
        final = self.part_path(uid, seq)
        if atomic_tmp:
            tmp = parts_dir / f"{seq:08d}.part.tmp-{os.getpid()}-{threading.get_ident()}"
            with open(tmp, "wb") as f:
                f.write(data)
                f.flush()
                os.fsync(f.fileno())
            os.replace(tmp, final)
            return tmp  # 注意：已 rename，返回的 tmp 路径仅用于异常清理（missing_ok）
        with open(final, "wb") as f:
            f.write(data)
        return None

    # ------------------------------------------------------------- pause etc.
    def set_paused(self, uid: str, paused: bool) -> dict[str, Any]:
        with self._lock:
            row = self._get_upload_row(uid)
            if row is None:
                raise ApiError(404, "upload_not_found", f"上传会话不存在: {uid}")
            if row["status"] in TERMINAL_STATUSES:
                raise ApiError(
                    409,
                    "upload_finished",
                    f"会话已结束（status={row['status']}）",
                )
            target = "paused" if paused else "active"
            # 暂停仅在 active->paused；恢复仅在 paused->active，重复调用幂等
            if row["status"] in ("active", "paused"):
                self.db.execute(
                    "UPDATE uploads SET status=?, updated_at=? WHERE id=?",
                    (target, time.time(), uid),
                )
            return self.upload_status(uid)

    def heartbeat(self, uid: str) -> dict[str, Any]:
        with self._lock:
            row = self._get_upload_row(uid)
            if row is None:
                raise ApiError(404, "upload_not_found", f"上传会话不存在: {uid}")
            if row["status"] in ACTIVE_STATUSES:
                self.db.execute(
                    "UPDATE uploads SET updated_at=? WHERE id=?", (time.time(), uid)
                )
            return self.upload_status(uid)

    def abort_upload(self, uid: str, reason: str = "client_disconnect") -> dict[str, Any]:
        with self._lock:
            row = self._get_upload_row(uid)
            if row is None:
                raise ApiError(404, "upload_not_found", f"上传会话不存在: {uid}")
            if row["status"] in TERMINAL_STATUSES:
                return self.upload_status(uid)
            now = time.time()
            self.db.execute("BEGIN IMMEDIATE")
            try:
                self.db.execute(
                    "UPDATE uploads SET status='aborted', error=?, updated_at=? WHERE id=?",
                    (reason, now, uid),
                )
                self.db.execute("DELETE FROM chunks WHERE upload_id=?", (uid,))
                self.db.execute("COMMIT")
            except Exception:
                try:
                    self.db.execute("ROLLBACK")
                except sqlite3.Error:
                    pass
                raise
            shutil.rmtree(self.upload_dir(uid), ignore_errors=True)
            return self.upload_status(uid)

    # -------------------------------------------------------------- complete
    def complete_upload(self, uid: str) -> dict[str, Any]:
        with self._lock:
            row = self._get_upload_row(uid)
            if row is None:
                raise ApiError(404, "upload_not_found", f"上传会话不存在: {uid}")
            if row["status"] == "archived":
                dump = self._get_dump_row(uid)
                return {
                    "upload_id": uid,
                    "result": "archived",
                    "idempotent": True,
                    "dump": self._dump_dict(dump) if dump else None,
                    "quota": self._quota_locked(),
                }
            if row["status"] == "duplicate":
                dump = self._get_dump_row(uid)
                return {
                    "upload_id": uid,
                    "result": "duplicate",
                    "idempotent": True,
                    "dump": self._dump_dict(dump) if dump else None,
                    "quota": self._quota_locked(),
                }
            if row["status"] in ("failed", "aborted"):
                raise ApiError(
                    409,
                    "upload_finished",
                    f"会话已结束（status={row['status']}），不能完成核验",
                    payload={"status": row["status"], "error": row["error"]},
                )

            size = row["size"]
            expected_sha = row["sha256"]
            chunk_count = row["chunk_count"]

            chunk_rows = self.db.execute(
                "SELECT seq, bytes FROM chunks WHERE upload_id=? ORDER BY seq", (uid,)
            ).fetchall()
            have = {r["seq"]: r["bytes"] for r in chunk_rows}
            missing = [s for s in range(chunk_count) if s not in have]
            if missing:
                raise ApiError(
                    409,
                    "chunks_missing",
                    f"还有 {len(missing)} 个分段未到齐，无法核验",
                    payload={"missing_seqs": missing[:50], "missing_count": len(missing)},
                )

            udir = self.upload_dir(uid)
            udir.mkdir(parents=True, exist_ok=True)
            assembled = self.assembled_path(uid)
            digest = hashlib.sha256()
            total = 0
            try:
                with open(assembled, "wb") as out:
                    for seq in range(chunk_count):
                        part = self.part_path(uid, seq)
                        if not part.exists():
                            raise ApiError(
                                409,
                                "part_file_missing",
                                f"第 {seq} 段数据文件丢失",
                                payload={"missing_seqs": [seq]},
                            )
                        with open(part, "rb") as src:
                            while True:
                                # 分块读取，避免大转储整体入内存
                                block = src.read(1 << 20)
                                if not block:
                                    break
                                digest.update(block)
                                out.write(block)
                                total += len(block)
            except ApiError:
                raise
            except OSError as exc:
                raise ApiError(500, "assemble_failed", f"拼装分段失败: {exc}") from exc

            actual_sha = digest.hexdigest()
            if total != size or actual_sha != expected_sha:
                self._mark_failed_locked(
                    uid,
                    f"核验未通过：size expected {size} got {total}; "
                    f"sha256 expected {expected_sha} got {actual_sha}",
                )
                shutil.rmtree(udir, ignore_errors=True)
                raise ApiError(
                    422,
                    "verify_failed",
                    "转储完整性核验未通过（长度或 SHA-256 不一致），暂存已释放",
                    payload={
                        "details": {
                            "expected_size": size,
                            "actual_size": total,
                            "expected_sha256": expected_sha,
                            "actual_sha256": actual_sha,
                        },
                        "quota": self._quota_locked(),
                    },
                )

            service = row["service"]
            build = row["build"]
            now = time.time()
            final_path = self.archive_path(service, build, uid)

            self.db.execute("BEGIN IMMEDIATE")
            try:
                # 抢占组槽位：同一 (service, build) 只有第一个核验通过者成为 canonical
                cur = self.db.execute(
                    """
                    INSERT INTO groups (service, build, canonical_dump_id, claimed_at)
                    VALUES (?, ?, ?, ?)
                    ON CONFLICT(service, build) DO NOTHING
                    """,
                    (service, build, uid, now),
                )
                won = cur.rowcount == 1
                group = self.db.execute(
                    "SELECT canonical_dump_id FROM groups WHERE service=? AND build=?",
                    (service, build),
                ).fetchone()
                canonical_id = group["canonical_dump_id"] if group else None

                if won:
                    final_path.parent.mkdir(parents=True, exist_ok=True)
                    os.replace(assembled, final_path)
                    self.db.execute(
                        """
                        INSERT INTO dumps (
                            id, service, build, size, sha256, state, reporter, note,
                            created_at, archived_at
                        ) VALUES (?, ?, ?, ?, ?, 'archived', ?, ?, ?, ?)
                        """,
                        (
                            uid, service, build, size, actual_sha,
                            row["reporter"], row["note"], now, now,
                        ),
                    )
                    self.db.execute(
                        "UPDATE uploads SET status='archived', updated_at=? WHERE id=?",
                        (now, uid),
                    )
                    result = "archived"
                else:
                    # 同组已有首份：本件核验通过但只登记为重复，载荷不入档案、立即释放
                    assembled.unlink(missing_ok=True)
                    self.db.execute(
                        """
                        INSERT INTO dumps (
                            id, service, build, size, sha256, state, reporter, note,
                            created_at
                        ) VALUES (?, ?, ?, ?, ?, 'duplicate', ?, ?, ?)
                        """,
                        (
                            uid, service, build, size, actual_sha,
                            row["reporter"], row["note"], now,
                        ),
                    )
                    self.db.execute(
                        "UPDATE uploads SET status='duplicate', updated_at=? WHERE id=?",
                        (now, uid),
                    )
                    result = "duplicate"
                self.db.execute("COMMIT")
            except Exception:
                try:
                    self.db.execute("ROLLBACK")
                except sqlite3.Error:
                    pass
                raise

            shutil.rmtree(udir, ignore_errors=True)
            dump_row = self._get_dump_row(uid)
            return {
                "upload_id": uid,
                "result": result,
                "idempotent": False,
                "canonical_dump_id": canonical_id,
                "dump": self._dump_dict(dump_row) if dump_row else None,
                "quota": self.quota(),
            }

    def _mark_failed_locked(self, uid: str, error: str) -> None:
        now = time.time()
        self.db.execute("BEGIN IMMEDIATE")
        try:
            self.db.execute(
                "UPDATE uploads SET status='failed', error=?, updated_at=? WHERE id=?",
                (error[:500], now, uid),
            )
            self.db.execute("DELETE FROM chunks WHERE upload_id=?", (uid,))
            self.db.execute("COMMIT")
        except Exception:
            try:
                self.db.execute("ROLLBACK")
            except sqlite3.Error:
                pass

    # ---------------------------------------------------------------- pickup
    def mark_downloaded(self, did: str) -> dict[str, Any]:
        with self._lock:
            row = self._get_dump_row(did)
            if row is None:
                raise ApiError(404, "dump_not_found", f"转储不存在: {did}")
            if row["state"] == "archived" and row["downloaded_at"] is None:
                self.db.execute(
                    "UPDATE dumps SET downloaded_at=? WHERE id=?", (time.time(), did)
                )
            return self._dump_dict(self._get_dump_row(did))

    def pickup_dump(self, did: str) -> dict[str, Any]:
        """值班员确认取走：删除档案载荷，释放实存额度；记录保留（含重复判定依据）。"""
        with self._lock:
            row = self._get_dump_row(did)
            if row is None:
                raise ApiError(404, "dump_not_found", f"转储不存在: {did}")
            if row["state"] == "duplicate":
                raise ApiError(
                    409,
                    "duplicate_not_deliverable",
                    "该件是同组重复件，不提供下载与取走；请取走首份归档转储",
                )
            if row["state"] == "picked":
                return {"dump": self._dump_dict(row), "quota": self._quota_locked(),
                        "idempotent": True}
            if row["state"] == "continued":
                # 接续记录本机无载荷，视同已取走：幂等返回，不改账
                return {"dump": self._dump_dict(row), "quota": self._quota_locked(),
                        "idempotent": True}
            path = self.archive_path(row["service"], row["build"], did)
            if path.exists():
                path.unlink()
            self.db.execute(
                "UPDATE dumps SET state='picked', picked_at=? WHERE id=?",
                (time.time(), did),
            )
            dump = self._dump_dict(self._get_dump_row(did))
            return {"dump": dump, "quota": self._quota_locked(), "idempotent": False}

    def downloadable_path(self, did: str) -> tuple[sqlite3.Row, Path]:
        with self._lock:
            row = self._get_dump_row(did)
            if row is None:
                raise ApiError(404, "dump_not_found", f"转储不存在: {did}")
            if row["state"] == "duplicate":
                raise ApiError(
                    409,
                    "duplicate_not_deliverable",
                    "同组重复件不提供下载，仅首份核验通过的转储可交付",
                )
            if row["state"] == "picked":
                raise ApiError(
                    410,
                    "dump_already_picked",
                    "该首份转储已被值班员取走，档案空间已释放",
                )
            if row["state"] == "continued":
                raise ApiError(
                    410,
                    "continued_no_payload",
                    "该记录为换机清单接续登记：首份已在旧机交付，本机无载荷，不提供下载",
                )
            path = self.archive_path(row["service"], row["build"], did)
            if not path.exists():
                raise ApiError(500, "payload_missing", "账本显示归档但载荷文件缺失")
            self.mark_downloaded(did)
            return row, path

    # ----------------------------------------------------------------- listing
    def list_archive(self) -> dict[str, Any]:
        with self._lock:
            groups_rows = self.db.execute(
                "SELECT * FROM groups ORDER BY claimed_at DESC"
            ).fetchall()
            groups: list[dict[str, Any]] = []
            for g in groups_rows:
                dumps = self.db.execute(
                    "SELECT * FROM dumps WHERE service=? AND build=? ORDER BY created_at ASC",
                    (g["service"], g["build"]),
                ).fetchall()
                dump_dicts = [self._dump_dict(d) for d in dumps]
                canonical_id = g["canonical_dump_id"]
                canonical = next(
                    (d for d in dump_dicts if d["id"] == canonical_id), None
                )
                duplicates = [d for d in dump_dicts if d["state"] == "duplicate"]
                # 接续（continued）记录视同已取走展示：旧机已交付，本机无载荷
                picked = canonical is not None and canonical["state"] in (
                    "picked",
                    "continued",
                )
                groups.append(
                    {
                        "service": g["service"],
                        "service_label": service_label(g["service"]),
                        "build": g["build"],
                        "claimed_at": g["claimed_at"],
                        "canonical": canonical,
                        "duplicates": duplicates,
                        "record_count": len(dump_dicts),
                        "picked": picked,
                        "anchor": f"group-{g['service']}-{g['build']}",
                    }
                )
            return {"quota": self._quota_locked(), "groups": groups}

    # ---------------------------------------------------------------- handoff
    def export_handoff(self) -> dict[str, Any]:
        """导出“已取走的首份”清单（picked；continued 一并导出以支持链式换机）。

        每条只登记 服务 / 构建号 / 原文件大小 / SHA-256（另附溯源字段），不含载荷。
        """
        with self._lock:
            rows = self.db.execute(
                """
                SELECT d.* FROM dumps d
                JOIN groups g ON g.canonical_dump_id = d.id
                WHERE d.state IN ('picked', 'continued')
                ORDER BY d.service ASC, d.build ASC
                """
            ).fetchall()
            entries = [
                {
                    "service": r["service"],
                    "build": r["build"],
                    "size": r["size"],
                    "sha256": r["sha256"],
                    "dump_id": r["id"],
                    "state": r["state"],
                    "picked_at": r["picked_at"],
                }
                for r in rows
            ]
            return {
                "format": HANDOFF_FORMAT,
                "version": HANDOFF_VERSION,
                "exported_at": time.time(),
                "entry_count": len(entries),
                "entries": entries,
            }

    def import_handoff(self, manifest: Any) -> dict[str, Any]:
        """导入接续清单。

        * 格式有误 → ``ApiError(400, manifest_invalid)``，整份退回，一字不写；
        * 格式合法后逐条登记，单条写库失败不波及其他条目；
        * 返回按实际落库结果分桶：continued / already / conflicts / failed。
        """
        entries = validate_handoff_manifest(manifest)
        continued: list[dict[str, Any]] = []
        already: list[dict[str, Any]] = []
        conflicts: list[dict[str, Any]] = []
        failed: list[dict[str, Any]] = []
        for entry in entries:
            try:
                kind, info = self._register_handoff_entry(entry)
            except Exception as exc:  # noqa: BLE001 - 单条失败须按实际落库结果上报
                logger.exception(
                    "接续登记写库失败: %s/%s", entry["service"], entry["build"]
                )
                failed.append(
                    {
                        "service": entry["service"],
                        "build": entry["build"],
                        "sha256": entry["sha256"],
                        "size": entry["size"],
                        "error": "write_failed",
                        "message": f"{type(exc).__name__}: {exc}",
                    }
                )
                continue
            bucket = {
                "continued": continued,
                "already": already,
                "conflict": conflicts,
            }[kind]
            bucket.append(info)
        return {
            "result": "partial" if failed else "ok",
            "continued": continued,
            "already": already,
            "conflicts": conflicts,
            "failed": failed,
            "quota": self.quota(),
        }

    def _register_handoff_entry(
        self, entry: dict[str, Any]
    ) -> tuple[str, dict[str, Any]]:
        """登记单条清单条目（自带事务）。

        与同组核验通过的上报共用同一个“组槽位抢占”原语
        （``INSERT ... ON CONFLICT DO NOTHING``）：谁先入账谁就是首份。
        """
        service = entry["service"]
        build = entry["build"]
        dump_id = uuid.uuid4().hex
        now = time.time()
        with self._lock:
            self.db.execute("BEGIN IMMEDIATE")
            try:
                cur = self.db.execute(
                    """
                    INSERT INTO groups (service, build, canonical_dump_id, claimed_at)
                    VALUES (?, ?, ?, ?)
                    ON CONFLICT(service, build) DO NOTHING
                    """,
                    (service, build, dump_id, now),
                )
                won = cur.rowcount == 1
                if won:
                    self.db.execute(
                        """
                        INSERT INTO dumps (
                            id, service, build, size, sha256, state, reporter, note,
                            created_at, picked_at
                        ) VALUES (?, ?, ?, ?, ?, 'continued', NULL, ?, ?, ?)
                        """,
                        (
                            dump_id,
                            service,
                            build,
                            entry["size"],
                            entry["sha256"],
                            "换机接续登记：首份已在旧机交付，本机无载荷",
                            now,
                            now,
                        ),
                    )
                self.db.execute("COMMIT")
            except Exception:
                try:
                    self.db.execute("ROLLBACK")
                except sqlite3.Error:
                    pass
                raise

            if won:
                return "continued", {
                    "service": service,
                    "build": build,
                    "dump_id": dump_id,
                    "sha256": entry["sha256"],
                    "size": entry["size"],
                }

            # 组已存在（本机核验首份或先前接续）：以本地记录为准，比对摘要
            row = self.db.execute(
                """
                SELECT d.* FROM dumps d
                JOIN groups g ON g.canonical_dump_id = d.id
                WHERE g.service = ? AND g.build = ?
                """,
                (service, build),
            ).fetchone()
            if row is None:
                return "conflict", {
                    "service": service,
                    "build": build,
                    "error": "canonical_missing",
                    "message": "组槽位存在但首份记录缺失，未覆盖，保持本地账本",
                }
            base = {
                "service": service,
                "build": build,
                "dump_id": row["id"],
                "local_state": row["state"],
            }
            if row["sha256"] == entry["sha256"] and row["size"] == entry["size"]:
                # 同一首份：幂等跳过，不新增记录
                return "already", {
                    **base,
                    "sha256": row["sha256"],
                    "size": row["size"],
                }
            return "conflict", {
                **base,
                "local_sha256": row["sha256"],
                "local_size": row["size"],
                "remote_sha256": entry["sha256"],
                "remote_size": entry["size"],
                "message": "本地已有该组首份且摘要/大小不一致，沿用本地记录",
            }

    # ----------------------------------------------------------------- reaper
    def reap_stale(self, now: float | None = None, stale_seconds: int | None = None) -> int:
        now = time.time() if now is None else now
        stale = self.s.stale_seconds if stale_seconds is None else stale_seconds
        with self._lock:
            rows = self.db.execute(
                "SELECT id FROM uploads WHERE status IN ('active','paused') AND updated_at < ?",
                (now - stale,),
            ).fetchall()
            for r in rows:
                try:
                    self.abort_upload(r["id"], reason="stale_timeout")
                except ApiError:
                    pass
        return len(rows)

    def reconcile_files(self) -> None:
        """启动时清理：删除没有账本记录的归档/暂存残留（崩溃善后）。"""
        try:
            known_dumps = {
                r["id"]
                for r in self.db.execute("SELECT id FROM dumps").fetchall()
            }
            if self.archive_dir.exists():
                for path in self.archive_dir.rglob("*.dump"):
                    if path.stem not in known_dumps:
                        path.unlink(missing_ok=True)
            known_uploads = {
                r["id"]
                for r in self.db.execute("SELECT id FROM uploads").fetchall()
            }
            if self.staging_dir.exists():
                for child in self.staging_dir.iterdir():
                    if child.is_dir() and child.name not in known_uploads:
                        shutil.rmtree(child, ignore_errors=True)
        except sqlite3.Error:
            # 首次初始化时表可能刚建好，忽略对账错误
            pass

    def close(self) -> None:
        with self._lock:
            self.db.close()
