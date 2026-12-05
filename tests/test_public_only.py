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
