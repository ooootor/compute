import os
import re
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


def tracked_files():
    out = subprocess.check_output(["git", "ls-files"], cwd=ROOT, text=True)
    return [ROOT / line for line in out.splitlines() if line.strip()]


def test_no_core_dir():
    assert not (ROOT / ".core").exists()


def test_no_private_keys_or_tokens():
    patterns = [
        re.compile(r"AGE-SECRET-KEY-"),
        re.compile(r"BEGIN [A-Z ]*PRIVATE KEY"),
        re.compile(r"gh[pousr]_[A-Za-z0-9]{20,}"),
        re.compile(r"github_pat_[A-Za-z0-9_]{20,}"),
    ]
    bad = []
    for path in tracked_files():
        if path.resolve() == Path(__file__).resolve():
            continue  # the patterns themselves live here
        if path.suffix in {".age", ".key", ".pem"}:
            bad.append(str(path.relative_to(ROOT)))
            continue
        try:
            text = path.read_text(encoding="utf-8", errors="ignore")
        except OSError:
            continue
        if any(p.search(text) for p in patterns):
            bad.append(str(path.relative_to(ROOT)))
    assert not bad, bad


def test_requirements_are_hash_pinned():
    text = (ROOT / "requirements.lock").read_text(encoding="utf-8")
    for line in text.splitlines():
        line = line.strip()
        if not line or line.startswith("#"):
            continue
        assert "--hash=sha256:" in line, line


def test_data_hash_ignores_line_endings(tmp_path):
    import sys

    sys.path.insert(0, str(ROOT))
    import launcher

    crlf = tmp_path / "crlf.csv"
    lf = tmp_path / "lf.csv"
    crlf.write_bytes(b"open_time,close\r\n1,2\r\n")
    lf.write_bytes(b"open_time,close\n1,2\n")
    assert launcher.sha256_file_normalized(crlf) == launcher.sha256_file_normalized(lf)


def test_data_hash_detects_content_changes(tmp_path):
    import sys

    sys.path.insert(0, str(ROOT))
    import launcher

    a = tmp_path / "a.csv"
    b = tmp_path / "b.csv"
    a.write_bytes(b"open_time,close\n1,2\n")
    b.write_bytes(b"open_time,close\n1,3\n")
    assert launcher.sha256_file_normalized(a) != launcher.sha256_file_normalized(b)


def test_to_crlf_matches_local_byte_sizes(tmp_path):
    import sys

    sys.path.insert(0, str(ROOT))
    import launcher

    root = tmp_path / "data"
    sub = root / "binance" / "futures_um" / "futures_klines" / "ADAUSDT"
    sub.mkdir(parents=True)
    f = sub / "ADAUSDT-futures_klines-2024-01.csv"
    f.write_bytes(b"open_time,close\n1,2\n3,4\n")
    launcher.to_crlf(root)
    got = f.read_bytes()
    assert got == b"open_time,close\r\n1,2\r\n3,4\r\n"
    # каждый перевод строки занимает на байт больше; у локального T5 последняя
    # строка без \n, поэтому размер = локальный + (число строк - 1)
    f.write_bytes(b"open_time,close\n1,2\n3,4")
    launcher.to_crlf(root)
    got = f.read_bytes()
    assert got == b"open_time,close\r\n1,2\r\n3,4"
    assert len(got) == len(b"open_time,close\n1,2\n3,4") + 2


def test_from_manifest_skips_absent_months():
    import sys

    sys.path.insert(0, str(ROOT))
    import launcher

    manifest = {
        "binance/futures_um/futures_klines/ADAUSDT/ADAUSDT-futures_klines-2024-01.csv": "a",
        "binance/futures_um/futures_klines/ADAUSDT/ADAUSDT-futures_klines-2024-03.csv": "b",
        "binance/futures_um/futures_klines/ATOMUSDT/ATOMUSDT-futures_klines-2024-02.csv": "c",
        "binance/futures_um/futures_mark/ADAUSDT/ADAUSDT-futures_mark-2024-01.csv": "d",
    }
    rels = launcher.task_data_rels({"from_manifest": True, "symbols": ["ADAUSDT"], "kinds": ["futures_klines"]}, manifest)
    assert rels == [
        "binance/futures_um/futures_klines/ADAUSDT/ADAUSDT-futures_klines-2024-01.csv",
        "binance/futures_um/futures_klines/ADAUSDT/ADAUSDT-futures_klines-2024-03.csv",
    ]
    rels_all = launcher.task_data_rels({"from_manifest": True}, manifest)
    assert len(rels_all) == 4


def test_materialize_renames_loader_named_file(tmp_path):
    import hashlib
    import sys
    from types import SimpleNamespace

    sys.path.insert(0, str(ROOT))
    import launcher

    rel = "binance/futures_um/futures_funding/ADAUSDT/ADAUSDT-fundingRate-2020-01.csv"
    want = hashlib.sha256(b"calc_time,rate\n").hexdigest()
    d = tmp_path / rel
    d.parent.mkdir(parents=True)
    # загрузчик положил тот же файл под другим именем
    (d.parent / "ADAUSDT-futures_funding-2020-01.csv").write_bytes(b"calc_time,rate\n")
    fake = SimpleNamespace(KINDS={}, VISION="", USER_AGENT="")
    bad = launcher.materialize_manifest(fake, tmp_path, [rel], {rel: want}, open(os.devnull, "w"))
    assert bad == []
    assert d.is_file()


def test_materialize_reports_file_it_cannot_reproduce(tmp_path):
    import sys
    from types import SimpleNamespace

    sys.path.insert(0, str(ROOT))
    import launcher

    rel = "binance/futures_um/futures_mark/ANTUSDT/ANTUSDT-futures_mark-2024-03.csv"
    d = tmp_path / rel
    d.parent.mkdir(parents=True)
    d.write_bytes(b"not the manifest bytes\n")

    class Broken:
        KINDS = {"futures_mark": ("futures_um", "x/{sym}/{date}.zip", True)}
        VISION = "https://example.invalid"
        USER_AGENT = "x"

    bad = launcher.materialize_manifest(Broken, tmp_path, [rel], {rel: "0" * 64}, open(os.devnull, "w"))
    assert bad == [rel]


def test_workflows_are_manual_only():
    wf = ROOT / ".github" / "workflows"
    for path in wf.glob("*.yml"):
        text = path.read_text(encoding="utf-8")
        assert "pull_request_target" not in text, path.name
        assert "schedule:" not in text, path.name


def test_known_hosts_is_pinned():
    lines = [
        line
        for line in (ROOT / "known_hosts").read_text(encoding="utf-8").splitlines()
        if line.strip() and not line.startswith("#")
    ]
    assert lines
    assert all(line.startswith("github.com ") for line in lines)


def test_launcher_help():
    proc = subprocess.run(
        [sys.executable, str(ROOT / "launcher.py"), "--help"],
        cwd=ROOT,
        capture_output=True,
        text=True,
    )
    assert proc.returncode == 0
    assert "--task" in proc.stdout
