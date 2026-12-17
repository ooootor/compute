import hashlib
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

import launcher  # noqa: E402


def _rel(kind, symbol, month, ext):
    return f"binance/futures_um/{kind}/{symbol}/{symbol}-{kind}-{month}.{ext}"


class FakeLoader:
    def __init__(self, payload, sidecar=None):
        self.payload = payload
        self.sidecar = sidecar
        self.calls = []

    def load_month(self, kind, symbol, month, out):
        self.calls.append((kind, symbol, month))
        rel = _rel(kind, symbol, month, "csv")
        path = out / rel
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(self.payload)
        if self.sidecar is not None:
            path.with_suffix(".json").write_bytes(self.sidecar)
        return {"status": "ok"}


def _sha(data):
    return hashlib.sha256(data).hexdigest()


def test_t5d_raw_verify_and_extra(tmp_path):
    rel = _rel("futures_klines", "AAA", "2024-01", "csv")
    payload = b"a,b\r\n1,2\r\n"
    path = tmp_path / rel
    path.parent.mkdir(parents=True)
    path.write_bytes(payload)
    manifest = {rel: _sha(payload)}
    data = {"from_manifest": True, "symbols": ["AAA"], "kinds": ["futures_klines"], "t5d": True}
    assert launcher.verify_task_data(tmp_path, manifest, data) == []
    # LF-вариант для t5d не принимается: сверка сырых байтов
    path.write_bytes(payload.replace(b"\r\n", b"\n"))
    bad = launcher.verify_task_data(tmp_path, manifest, data)
    assert any("sha256 mismatch" in x for x in bad)
    path.write_bytes(payload)
    (tmp_path / "extra.json").write_text("{}", encoding="utf-8")
    bad = launcher.verify_task_data(tmp_path, manifest, data)
    assert bad == ["extra.json: extra file"]


def test_materialize_t5d_dual_loader_and_cleanup(tmp_path):
    import contextlib
    import io

    # Месяц t5c: в манифесте только csv -> dataload, его .json удаляется.
    rel_t5c = _rel("futures_klines", "AAA", "2022-01", "csv")
    t5c_payload = b"open_time,close\n1,2\n"
    dl = FakeLoader(t5c_payload, sidecar=b'{"x": 1}\n')
    # Докачанный месяц: csv + json -> fima_loader.
    rel_f = _rel("futures_klines", "AAA", "2021-01", "csv")
    rel_fj = _rel("futures_klines", "AAA", "2021-01", "json")
    f_payload = b"open_time,close\n3,4\n"
    fj_payload = b'{\r\n "a": 1\r\n}\r\n'
    fl = FakeLoader(f_payload, sidecar=fj_payload)
    manifest = {
        rel_t5c: _sha(t5c_payload.replace(b"\n", b"\r\n")),
        rel_f: _sha(f_payload.replace(b"\n", b"\r\n")),
        rel_fj: _sha(fj_payload),
    }
    log = io.StringIO()
    bad = launcher.materialize_t5d(dl, fl, tmp_path, sorted(manifest), manifest, log)
    assert bad == []
    assert dl.calls == [("futures_klines", "AAA", "2022-01")]
    assert fl.calls == [("futures_klines", "AAA", "2021-01")]
    assert (tmp_path / rel_t5c).read_bytes() == t5c_payload.replace(b"\n", b"\r\n")
    assert not (tmp_path / rel_t5c).with_suffix(".json").exists()
    assert (tmp_path / rel_f).read_bytes() == f_payload.replace(b"\n", b"\r\n")
    assert (tmp_path / rel_fj).read_bytes() == fj_payload
    data = {"from_manifest": True, "symbols": ["AAA"], "kinds": ["futures_klines"], "t5d": True}
    assert launcher.verify_task_data(tmp_path, manifest, data) == []


def test_write_data_manifest_t5d_raw(tmp_path):
    data_root = tmp_path / "data"
    rel = _rel("futures_klines", "AAA", "2024-01", "csv")
    payload = b"a,b\r\n1,2\r\n"
    path = data_root / rel
    path.parent.mkdir(parents=True)
    path.write_bytes(payload)
    manifest = {rel: _sha(payload)}
    out = tmp_path / "out"
    out.mkdir()
    data = {"from_manifest": True, "symbols": ["AAA"], "kinds": ["futures_klines"], "t5d": True}
    launcher.write_data_manifest(out, data_root, data, manifest)
    assert (out / "data_manifest.txt").read_text(encoding="utf-8") == f"{_sha(payload)}  {rel}\n"
