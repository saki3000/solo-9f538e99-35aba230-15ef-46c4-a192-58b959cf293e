"""换机交接（handoff）集成测试：两个独立数据目录模拟旧机 / 新机。

覆盖：
- 导出：只含“已取走的首份”（picked），字段为 服务/构建号/原大小/SHA-256
- 导入：接续组显示为已取走、不提供下载、不占正文容量、立即参与判重
- 幂等：已接续条目再导不新增记录；同摘要沿用本地；摘要不同提示冲突
- 抢先入账：同组核验通过的上报与导入条目谁先入账谁为准（两个方向）
- 部分写失败：第二组登记写库失败 → 按实际落库列出已接续/待重试；重导补齐
- 格式有误：整份退回，一字不写
- 导入期间新机照常收件
"""
from __future__ import annotations

import hashlib
import json
import sqlite3
import threading
from dataclasses import dataclass

import pytest

from app.config import Settings
from app.server import create_app
from app.storage import HANDOFF_FORMAT, HANDOFF_VERSION, Storage


def blob(n: int, seed: int = 0) -> bytes:
    import random

    return random.Random(seed).randbytes(n)


@dataclass
class Machine:
    """一台“归档台”：独立数据目录 + 独立 Flask 应用。"""

    app: object
    client: object
    storage: Storage
    settings: Settings


def make_machine(tmp_path, name: str) -> Machine:
    settings = Settings(
        data_dir=tmp_path / name,
        quota_bytes=2_000_000,
        default_chunk_size=4096,
        max_chunk_bytes=65_536,
        reaper_enabled=False,
        seed_samples=False,
    )
    app = create_app(settings)
    app.config["TESTING"] = True
    return Machine(
        app=app,
        client=app.test_client(),
        storage=app.extensions["storage"],
        settings=settings,
    )


@pytest.fixture()
def old_machine(tmp_path) -> Machine:
    return make_machine(tmp_path, "old-data")


@pytest.fixture()
def new_machine(tmp_path) -> Machine:
    return make_machine(tmp_path, "new-data")


# ------------------------------------------------------------------ helpers
def upload_full(machine: Machine, service: str, build: str, data: bytes,
                chunk_size: int = 4096) -> tuple[str, dict]:
    r = machine.client.post(
        "/api/uploads",
        json={
            "service": service,
            "build": build,
            "size": len(data),
            "sha256": hashlib.sha256(data).hexdigest(),
            "chunk_size": chunk_size,
        },
    )
    assert r.status_code == 201, r.get_data(as_text=True)
    uid = r.get_json()["upload_id"]
    count = (len(data) + chunk_size - 1) // chunk_size
    for seq in range(count):
        part = data[seq * chunk_size : (seq + 1) * chunk_size]
        cr = machine.client.post(
            f"/api/uploads/{uid}/chunks/{seq}",
            data=part,
            content_type="application/octet-stream",
        )
        assert cr.status_code == 200, cr.get_data(as_text=True)
    comp = machine.client.post(f"/api/uploads/{uid}/complete")
    assert comp.status_code == 200, comp.get_data(as_text=True)
    return uid, comp.get_json()


def group_of(machine: Machine, service: str, build: str) -> dict | None:
    arc = machine.client.get("/api/archive").get_json()
    for g in arc["groups"]:
        if g["service"] == service and g["build"] == build:
            return g
    return None


def manifest_of(entries: list[dict]) -> dict:
    return {
        "format": HANDOFF_FORMAT,
        "version": HANDOFF_VERSION,
        "entries": entries,
    }


def entry_of(service: str, build: str, data: bytes) -> dict:
    return {
        "service": service,
        "build": build,
        "size": len(data),
        "sha256": hashlib.sha256(data).hexdigest(),
    }


# ------------------------------------------------------------------ export
def test_export_contains_only_picked_canonical(old_machine: Machine):
    data1, data2, data3 = blob(10_000, 1), blob(12_000, 2), blob(14_000, 3)
    uid1, _ = upload_full(old_machine, "pay-gateway", "ho-g1", data1)
    uid2, _ = upload_full(old_machine, "auth-core", "ho-g2", data2)
    # g2 组再报一份不同内容 → 重复件（不应出现在清单里）
    upload_full(old_machine, "auth-core", "ho-g2", blob(12_000, 22))
    # g3 归档但不取走（仍占实存，不应导出）
    upload_full(old_machine, "pay-gateway", "ho-g3", data3)

    assert old_machine.client.post(f"/api/dumps/{uid1}/pickup").status_code == 200
    assert old_machine.client.post(f"/api/dumps/{uid2}/pickup").status_code == 200

    r = old_machine.client.get("/api/handoff/export")
    assert r.status_code == 200
    assert "attachment" in r.headers["Content-Disposition"]
    m = r.get_json()
    assert m["format"] == HANDOFF_FORMAT and m["version"] == HANDOFF_VERSION
    assert m["entry_count"] == 2
    entries = m["entries"]
    # 按 service/build 排序；只含已取走的 g1/g2 首份
    keys = [(e["service"], e["build"]) for e in entries]
    assert keys == [("auth-core", "ho-g2"), ("pay-gateway", "ho-g1")]
    for e, data in ((entries[0], data2), (entries[1], data1)):
        assert e["size"] == len(data)
        assert e["sha256"] == hashlib.sha256(data).hexdigest()
        assert e["state"] == "picked"


# ------------------------------------------------------- full handoff flow
def test_handoff_import_continue_dedup_quota_download(old_machine, new_machine):
    data1, data2 = blob(20_000, 11), blob(30_000, 12)
    uid1, _ = upload_full(old_machine, "pay-gateway", "hf-a", data1)
    uid2, _ = upload_full(old_machine, "auth-core", "hf-b", data2)
    old_machine.client.post(f"/api/dumps/{uid1}/pickup")
    old_machine.client.post(f"/api/dumps/{uid2}/pickup")
    manifest = old_machine.client.get("/api/handoff/export").get_json()

    # ---- 新机导入：两组接续 ----
    r = new_machine.client.post("/api/handoff/import", json=manifest)
    assert r.status_code == 200
    res = r.get_json()
    assert res["result"] == "ok"
    assert {(e["service"], e["build"]) for e in res["continued"]} == {
        ("pay-gateway", "hf-a"),
        ("auth-core", "hf-b"),
    }
    assert res["already"] == [] and res["conflicts"] == [] and res["failed"] == []

    # ---- 接续组显示为已取走；不占正文容量 ----
    for svc, bld in (("pay-gateway", "hf-a"), ("auth-core", "hf-b")):
        g = group_of(new_machine, svc, bld)
        assert g is not None and g["picked"] is True
        assert g["canonical"]["state"] == "continued"
        assert g["canonical"]["download_url"] is None
    q = new_machine.client.get("/api/quota").get_json()
    assert q["stored_bytes"] == 0 and q["used_bytes"] == 0

    # ---- 接续记录不提供正文下载；取走幂等 ----
    cont_id = group_of(new_machine, "pay-gateway", "hf-a")["canonical"]["id"]
    dl = new_machine.client.get(f"/api/dumps/{cont_id}/download")
    assert dl.status_code == 410
    assert dl.get_json()["error"] == "continued_no_payload"
    pk = new_machine.client.post(f"/api/dumps/{cont_id}/pickup")
    assert pk.status_code == 200 and pk.get_json()["idempotent"] is True

    # ---- 后续上报照常核验和判重：同组新上报 → 重复 ----
    retry_data = blob(20_000, 99)  # 上报端重试发送旧机已交付的转储（内容不同也算重复）
    _, comp = upload_full(new_machine, "pay-gateway", "hf-a", retry_data)
    assert comp["result"] == "duplicate"
    g = group_of(new_machine, "pay-gateway", "hf-a")
    assert g["canonical"]["state"] == "continued"
    assert len(g["duplicates"]) == 1
    assert new_machine.client.get("/api/quota").get_json()["stored_bytes"] == 0

    # ---- 新组照常核验入档 ----
    _, comp_new = upload_full(new_machine, "pay-gateway", "hf-new", blob(8_000, 13))
    assert comp_new["result"] == "archived"
    assert new_machine.client.get("/api/quota").get_json()["stored_bytes"] == 8_000

    # ---- 已接续条目再导不新增记录 ----
    before = new_machine.storage.db.execute("SELECT COUNT(*) FROM dumps").fetchone()[0]
    r2 = new_machine.client.post("/api/handoff/import", json=manifest)
    res2 = r2.get_json()
    assert len(res2["already"]) == 2 and res2["continued"] == []
    after = new_machine.storage.db.execute("SELECT COUNT(*) FROM dumps").fetchone()[0]
    assert after == before

    # ---- 链式：新机再导出仍包含接续组（供再下一代新机接续） ----
    m2 = new_machine.client.get("/api/handoff/export").get_json()
    keys2 = {(e["service"], e["build"]) for e in m2["entries"]}
    assert ("pay-gateway", "hf-a") in keys2 and ("auth-core", "hf-b") in keys2


# ------------------------------------------------- race: import vs verified upload
def test_import_wins_when_it_lands_first(new_machine: Machine):
    """同组核验通过的上报与导入条目谁先入账谁为准：导入先 → 上报判重复。"""
    up_data = blob(16_000, 21)
    other = blob(16_000, 22)
    # 上报会话建好后先不完成核验
    r = new_machine.client.post(
        "/api/uploads",
        json={
            "service": "pay-gateway",
            "build": "race-import-first",
            "size": len(up_data),
            "sha256": hashlib.sha256(up_data).hexdigest(),
            "chunk_size": 4096,
        },
    )
    uid = r.get_json()["upload_id"]
    for seq in range(4):
        part = up_data[seq * 4096 : (seq + 1) * 4096]
        new_machine.client.post(
            f"/api/uploads/{uid}/chunks/{seq}",
            data=part,
            content_type="application/octet-stream",
        )
    # 导入先入账（清单摘要与在途上报不同）
    imp = new_machine.client.post(
        "/api/handoff/import",
        json=manifest_of([entry_of("pay-gateway", "race-import-first", other)]),
    )
    assert len(imp.get_json()["continued"]) == 1
    # 在途上报完成核验 → 通过但判重复；首份仍是接续记录
    comp = new_machine.client.post(f"/api/uploads/{uid}/complete")
    assert comp.get_json()["result"] == "duplicate"
    g = group_of(new_machine, "pay-gateway", "race-import-first")
    assert g["canonical"]["state"] == "continued"
    assert g["canonical"]["sha256"] == hashlib.sha256(other).hexdigest()
    assert [d["id"] for d in g["duplicates"]] == [uid]


def test_upload_wins_when_it_lands_first(new_machine: Machine):
    """上报先核验入档 → 导入条目沿用本地；摘要不同提示冲突，相同记已存在。"""
    up_data = blob(16_000, 31)
    uid, comp = upload_full(new_machine, "auth-core", "race-upload-first", up_data)
    assert comp["result"] == "archived"

    # 摘要不同 → 冲突，沿用本地记录
    imp = new_machine.client.post(
        "/api/handoff/import",
        json=manifest_of(
            [entry_of("auth-core", "race-upload-first", blob(16_000, 32))]
        ),
    )
    res = imp.get_json()
    assert res["continued"] == [] and res["already"] == []
    assert len(res["conflicts"]) == 1
    conflict = res["conflicts"][0]
    assert conflict["local_sha256"] == hashlib.sha256(up_data).hexdigest()
    assert conflict["remote_sha256"] != conflict["local_sha256"]
    g = group_of(new_machine, "auth-core", "race-upload-first")
    assert g["canonical"]["id"] == uid and g["canonical"]["state"] == "archived"
    assert g["record_count"] == 1  # 冲突不新增记录
    # 本地首份仍可下载
    assert new_machine.client.get(f"/api/dumps/{uid}/download").status_code == 200

    # 摘要相同 → 已存在，幂等跳过
    imp2 = new_machine.client.post(
        "/api/handoff/import",
        json=manifest_of([entry_of("auth-core", "race-upload-first", up_data)]),
    )
    res2 = imp2.get_json()
    assert len(res2["already"]) == 1 and res2["conflicts"] == []
    assert group_of(new_machine, "auth-core", "race-upload-first")["record_count"] == 1


# ------------------------------------- partial write failure -> listed -> retry fills
def test_second_group_write_failure_then_retry(old_machine, new_machine):
    """第二组登记写库失败：页面按实际落库列出已接续/待重试；重导补齐。"""
    data1, data2 = blob(9_000, 41), blob(9_000, 42)
    uid1, _ = upload_full(old_machine, "pay-gateway", "wf-g1", data1)
    uid2, _ = upload_full(old_machine, "auth-core", "wf-g2", data2)
    old_machine.client.post(f"/api/dumps/{uid1}/pickup")
    old_machine.client.post(f"/api/dumps/{uid2}/pickup")
    manifest = old_machine.client.get("/api/handoff/export").get_json()
    assert [e["service"] for e in manifest["entries"]] == ["auth-core", "pay-gateway"]

    # 在新机库上装触发器：第二组（pay-gateway）写入 dumps 时失败（真实 DB 写错误）
    new_machine.storage.db.execute(
        """
        CREATE TRIGGER fail_wf_g1 BEFORE INSERT ON dumps
        WHEN NEW.service = 'pay-gateway'
        BEGIN SELECT RAISE(ABORT, 'simulated disk-full on second group'); END
        """
    )
    r = new_machine.client.post("/api/handoff/import", json=manifest)
    assert r.status_code == 200
    res = r.get_json()
    assert res["result"] == "partial"
    # 按实际落库：auth-core 已接续，pay-gateway 待重试
    assert [(e["service"], e["build"]) for e in res["continued"]] == [
        ("auth-core", "wf-g2")
    ]
    assert [(e["service"], e["build"]) for e in res["failed"]] == [
        ("pay-gateway", "wf-g1")
    ]
    assert "simulated disk-full" in res["failed"][0]["message"]
    # 失败组确实未落库（组槽位也没有残留）
    assert group_of(new_machine, "pay-gateway", "wf-g1") is None
    assert group_of(new_machine, "auth-core", "wf-g2")["canonical"]["state"] == "continued"

    # 已接续的组立即用于判重
    _, comp = upload_full(new_machine, "auth-core", "wf-g2", blob(9_000, 43))
    assert comp["result"] == "duplicate"

    # 解除故障后重导同一清单：补齐待重试组，已接续组幂等跳过
    new_machine.storage.db.execute("DROP TRIGGER fail_wf_g1")
    r2 = new_machine.client.post("/api/handoff/import", json=manifest)
    res2 = r2.get_json()
    assert res2["result"] == "ok"
    assert [(e["service"], e["build"]) for e in res2["continued"]] == [
        ("pay-gateway", "wf-g1")
    ]
    assert [(e["service"], e["build"]) for e in res2["already"]] == [
        ("auth-core", "wf-g2")
    ]
    # 已接续组没有新增记录
    g2 = group_of(new_machine, "auth-core", "wf-g2")
    assert g2["record_count"] == 2  # continued 1 + duplicate 1（上文判重那件）
    g1 = group_of(new_machine, "pay-gateway", "wf-g1")
    assert g1["record_count"] == 1 and g1["canonical"]["state"] == "continued"
    # 补齐后两组都判重、都不占容量
    _, comp1 = upload_full(new_machine, "pay-gateway", "wf-g1", blob(9_000, 44))
    assert comp1["result"] == "duplicate"
    assert new_machine.client.get("/api/quota").get_json()["stored_bytes"] == 0


# ------------------------------------------------------- bad manifest wholesale reject
@pytest.mark.parametrize(
    "bad",
    [
        ["not", "a", "dict"],  # 顶层不是对象
        {"format": "other-format", "entries": []},  # 格式标识不识
        {"version": 99, "entries": []},  # 版本不支持
        {"entries": "not-a-list"},  # entries 不是数组
        {"entries": [{"service": "pay-gateway", "build": "b1", "size": 1}]},  # 缺 sha256
        {"entries": [{"service": "pay-gateway", "build": "b1", "size": 1,
                      "sha256": "ZZ" * 32}]},  # 摘要非小写十六进制
        {"entries": [{"service": "pay gateway", "build": "b1", "size": 1,
                      "sha256": "a" * 64}]},  # 服务标识非法
        {"entries": [{"service": "pay-gateway", "build": "b1", "size": 0,
                      "sha256": "a" * 64}]},  # 大小非正整数
        {"entries": [{"service": "pay-gateway", "build": "b1", "size": "100",
                      "sha256": "a" * 64}]},  # 大小类型错误
        {"entries": [  # 清单内同组摘要互相矛盾
            {"service": "pay-gateway", "build": "b1", "size": 1, "sha256": "a" * 64},
            {"service": "pay-gateway", "build": "b1", "size": 1, "sha256": "b" * 64},
        ]},
    ],
)
def test_bad_manifest_rejected_wholesale(new_machine: Machine, bad):
    r = new_machine.client.post("/api/handoff/import", json=bad)
    assert r.status_code == 400
    assert r.get_json()["error"] == "manifest_invalid"
    # 整份退回：一字不写
    arc = new_machine.client.get("/api/archive").get_json()
    assert arc["groups"] == []


def test_manifest_with_one_bad_entry_writes_nothing(new_machine: Machine):
    """一条合法 + 一条非法 → 整份退回，合法那条也不入账。"""
    m = manifest_of(
        [
            entry_of("pay-gateway", "mixed-ok", blob(100, 51)),
            {"service": "auth-core", "build": "mixed-bad", "size": -3,
             "sha256": "a" * 64},
        ]
    )
    r = new_machine.client.post("/api/handoff/import", json=m)
    assert r.status_code == 400
    assert group_of(new_machine, "pay-gateway", "mixed-ok") is None
    assert new_machine.client.get("/api/archive").get_json()["groups"] == []


def test_import_rejects_non_json_body(new_machine: Machine):
    r = new_machine.client.post(
        "/api/handoff/import", data="{broken", content_type="application/json"
    )
    assert r.status_code == 400


def test_empty_manifest_is_valid_noop(new_machine: Machine):
    r = new_machine.client.post("/api/handoff/import", json=manifest_of([]))
    assert r.status_code == 200
    res = r.get_json()
    assert res["result"] == "ok"
    assert res["continued"] == [] and res["failed"] == []


# ------------------------------------------------- import does not block receiving
def test_new_machine_keeps_receiving_during_import(new_machine: Machine):
    """核对清单期间新机照常收件：导入循环与正常上报并发，各自完成。"""
    entries = [entry_of("pay-gateway", f"bulk-{i:03d}", blob(64, 1000 + i))
               for i in range(40)]
    up_data = blob(12_000, 61)
    outcomes: dict[str, object] = {}

    def do_import():
        outcomes["import"] = new_machine.app.test_client().post(
            "/api/handoff/import", json=manifest_of(entries)
        ).get_json()

    t = threading.Thread(target=do_import)
    t.start()
    # 导入进行的同时，另一组上报走完整链路
    uid, comp = upload_full(new_machine, "auth-core", "during-import", up_data)
    t.join(15)
    assert not t.is_alive()

    assert comp["result"] == "archived"
    assert len(outcomes["import"]["continued"]) == 40
    assert outcomes["import"]["failed"] == []
    g = group_of(new_machine, "auth-core", "during-import")
    assert g["canonical"]["state"] == "archived"
    # 40 个接续组全部入账且判重生效
    arc = new_machine.client.get("/api/archive").get_json()
    assert len(arc["groups"]) == 41


# ------------------------------------------------- export/import via raw JSON roundtrip
def test_manifest_roundtrip_via_file_like_json(old_machine, new_machine):
    """模拟清单落盘再上传：JSON 序列化/反序列化后导入结果一致。"""
    data = blob(7_000, 71)
    uid, _ = upload_full(old_machine, "pay-gateway", "rt-g", data)
    old_machine.client.post(f"/api/dumps/{uid}/pickup")
    text = json.dumps(old_machine.client.get("/api/handoff/export").get_json())
    manifest = json.loads(text)  # 模拟写入文件再读出
    r = new_machine.client.post("/api/handoff/import", json=manifest)
    assert len(r.get_json()["continued"]) == 1
    g = group_of(new_machine, "pay-gateway", "rt-g")
    assert g["canonical"]["sha256"] == hashlib.sha256(data).hexdigest()
