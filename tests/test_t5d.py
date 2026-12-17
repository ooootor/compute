import hashlib
import json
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


def test_materialize_t5d_updates_json_sha256_csv(tmp_path):
    """О113 п. 3: fima_loader на Linux пишет LF-CSV и .json с sha256_csv LF-байтов;
    после materialize_t5d .json должен быть побайтно равен эталону Windows
    (sha256_csv CRLF-байтов CSV, переносы CRLF)."""
    import io

    rel_csv = _rel("futures_klines", "AAA", "2021-01", "csv")
    rel_json = _rel("futures_klines", "AAA", "2021-01", "json")
    lf_csv = b"open_time,close\n3,4\n"
    crlf_csv = lf_csv.replace(b"\n", b"\r\n")
    lf_meta = {
        "kind": "futures_klines",
        "symbol": "AAA",
        "month": "2021-01",
        "rows": 1,
        "sources": [{"file": "2021-01 monthly", "sha256_zip": "0" * 64}],
        "sha256_csv": _sha(lf_csv),  # как на Linux: сумма LF-байтов
    }
    lf_json = json.dumps(lf_meta, ensure_ascii=False, indent=1).encode("utf-8")
    crlf_meta = dict(lf_meta, sha256_csv=_sha(crlf_csv))
    want_json = json.dumps(crlf_meta, ensure_ascii=False, indent=1).encode("utf-8").replace(b"\n", b"\r\n")
    manifest = {rel_csv: _sha(crlf_csv), rel_json: _sha(want_json)}
    fl = FakeLoader(lf_csv, sidecar=lf_json)
    log = io.StringIO()
    bad = launcher.materialize_t5d(object(), fl, tmp_path, sorted(manifest), manifest, log)
    assert bad == []
    assert (tmp_path / rel_csv).read_bytes() == crlf_csv
    assert (tmp_path / rel_json).read_bytes() == want_json
    data = {"from_manifest": True, "symbols": ["AAA"], "kinds": ["futures_klines"], "t5d": True}
    assert launcher.verify_task_data(tmp_path, manifest, data) == []


def test_materialize_t5d_dual_loader_and_cleanup(tmp_path):
    import io

    # Месяц t5c: в манифесте только csv -> dataload, его .json удаляется.
    rel_t5c = _rel("futures_klines", "AAA", "2022-01", "csv")
    t5c_payload = b"open_time,close\n1,2\n"
    dl = FakeLoader(t5c_payload, sidecar=b'{"x": 1}\n')
    # Докачанный месяц: csv + json -> fima_loader.
    rel_f = _rel("futures_klines", "AAA", "2021-01", "csv")
    rel_fj = _rel("futures_klines", "AAA", "2021-01", "json")
    f_payload = b"open_time,close\n3,4\n"
    f_crlf = f_payload.replace(b"\n", b"\r\n")
    meta = {
        "kind": "futures_klines", "symbol": "AAA", "month": "2021-01",
        "sources": [], "sha256_csv": _sha(f_crlf),
    }
    fj_payload = json.dumps(meta, ensure_ascii=False, indent=1).encode("utf-8").replace(b"\n", b"\r\n")
    fl = FakeLoader(f_payload, sidecar=json.dumps(dict(meta, sha256_csv=_sha(f_payload)), ensure_ascii=False, indent=1).encode("utf-8"))
    manifest = {
        rel_t5c: _sha(t5c_payload.replace(b"\n", b"\r\n")),
        rel_f: _sha(f_crlf),
        rel_fj: _sha(fj_payload),
    }
    log = io.StringIO()
    bad = launcher.materialize_t5d(dl, fl, tmp_path, sorted(manifest), manifest, log)
    assert bad == []
    assert dl.calls == [("futures_klines", "AAA", "2022-01")]
    assert fl.calls == [("futures_klines", "AAA", "2021-01")]
    assert (tmp_path / rel_t5c).read_bytes() == t5c_payload.replace(b"\n", b"\r\n")
    assert not (tmp_path / rel_t5c).with_suffix(".json").exists()
    assert (tmp_path / rel_f).read_bytes() == f_crlf
    assert (tmp_path / rel_fj).read_bytes() == fj_payload
    data = {"from_manifest": True, "symbols": ["AAA"], "kinds": ["futures_klines"], "t5d": True}
    assert launcher.verify_task_data(tmp_path, manifest, data) == []


def test_materialize_t5d_falls_back_to_dataload_json(tmp_path):
    """В t5d .json есть и у месяцев dataload (daily_fallback/daily_tried):
    если fima_loader дал другие байты, materialize_t5d пробует dataload и
    сохраняет его .json с пересчитанным по CRLF sha256_csv."""
    import io

    rel_csv = _rel("futures_klines", "1000BTTCUSDT", "2022-01", "csv")
    rel_json = _rel("futures_klines", "1000BTTCUSDT", "2022-01", "json")
    good_csv_lf = b"open_time,close\n1,2\n"
    good_csv = good_csv_lf.replace(b"\n", b"\r\n")
    meta = {
        "kind": "futures_klines", "symbol": "1000BTTCUSDT", "month": "2022-01", "rows": 1,
        "sources": [{"file": "2022-01 monthly", "sha256_zip": "0" * 64}],
        "gaps": [], "missing_minutes": 0, "daily_fallback": False, "daily_tried": True,
        "sha256_csv": _sha(good_csv),
    }
    good_json = json.dumps(meta, ensure_ascii=False, indent=1).encode("utf-8").replace(b"\n", b"\r\n")
    manifest = {rel_csv: _sha(good_csv), rel_json: _sha(good_json)}
    fl = FakeLoader(b"wrong fima csv\n", sidecar=b'{"kind": "futures_klines"}\n')
    dl = FakeLoader(good_csv_lf, sidecar=json.dumps(dict(meta, sha256_csv=_sha(good_csv_lf)), ensure_ascii=False, indent=1).encode("utf-8"))
    log = io.StringIO()
    bad = launcher.materialize_t5d(dl, fl, tmp_path, sorted(manifest), manifest, log)
    assert bad == []
    assert fl.calls == [("futures_klines", "1000BTTCUSDT", "2022-01")]
    assert dl.calls == [("futures_klines", "1000BTTCUSDT", "2022-01")]
    assert (tmp_path / rel_csv).read_bytes() == good_csv
    assert (tmp_path / rel_json).read_bytes() == good_json
    assert "t5d fima mismatch" in log.getvalue()
    data = {"from_manifest": True, "symbols": ["1000BTTCUSDT"], "kinds": ["futures_klines"], "t5d": True}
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
