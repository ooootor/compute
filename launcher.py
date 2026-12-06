#!/usr/bin/env python3
"""Numbered task runner.

Task definitions are read from a private checkout.  Nothing about the task
(except its number and opaque run id) is written to the console.  All engine
output goes to a log file which is packed and encrypted together with the
results before it leaves the machine.
"""
from __future__ import annotations

import argparse
import contextlib
import hashlib
import json
import os
import shutil
import subprocess
import sys
import tarfile
import traceback
from pathlib import Path

HERE = Path(__file__).resolve().parent


def sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def sha256_file_normalized(path: Path) -> str:
    # Data gate compares content: CRLF (Windows) and LF (Linux) are the same CSV.
    # A lone CR is normalized too.
    data = path.read_bytes().replace(b"\r\n", b"\n").replace(b"\r", b"\n")
    return hashlib.sha256(data).hexdigest()


def read_manifest(path: Path) -> dict[str, str]:
    out: dict[str, str] = {}
    for line in path.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if not line:
            continue
        digest, rel = line.split(None, 1)
        out[rel.strip()] = digest.lower()
    return out


def expected_rel(kind: str, symbol: str, month: str) -> str:
    market = "spot" if kind.startswith("spot_") else "futures_um"
    return f"binance/{market}/{kind}/{symbol}/{symbol}-{kind}-{month}.csv"


def task_data_rels(data: dict, manifest: dict[str, str]) -> list[str]:
    """Files a task needs.  With from_manifest the manifest is the source of
    truth: late-listed symbols simply have no rows for the missing months, so
    the Cartesian product symbols x months is not used."""
    if data.get("from_manifest"):
        symbols = set(data.get("symbols") or [])
        kinds = set(data.get("kinds") or [])
        rels = []
        for rel in manifest:
            parts = rel.split("/")
            if len(parts) != 5 or parts[0] != "binance":
                continue
            kind, symbol = parts[2], parts[3]
            if symbols and symbol not in symbols:
                continue
            if kinds and kind not in kinds:
                continue
            rels.append(rel)
        return sorted(rels)
    return [
        expected_rel(kind, symbol, month)
        for symbol in data.get("symbols", [])
        for kind in data.get("kinds", [])
        for month in data.get("months", [])
    ]


def verify_task_data(root: Path, manifest: dict[str, str], data: dict) -> list[str]:
    bad: list[str] = []
    for rel in task_data_rels(data, manifest):
        want = manifest.get(rel)
        if want is None:
            bad.append(f"{rel}: not in manifest")
            continue
        path = root / rel
        if not path.is_file():
            bad.append(f"{rel}: missing")
            continue
        got = sha256_file_normalized(path)
        if got != want:
            bad.append(f"{rel}: sha256 mismatch (got {got[:16]} want {want[:16]})")
    return bad


def to_crlf(root: Path) -> None:
    """Cloud loader writes LF; local T5 is CRLF and the engine's cache validity
    check compares file sizes, so the downloaded chunk must be byte-identical
    to the local set before the engine runs."""
    for path in root.rglob("*.csv"):
        data = path.read_bytes()
        data = data.replace(b"\r\n", b"\n").replace(b"\r", b"\n").replace(b"\n", b"\r\n")
        path.write_bytes(data)


def download_task_data(core: Path, data: dict, work: Path, logf, manifest: dict[str, str] | None = None) -> Path:
    sys.path.insert(0, str(core / "tools" / "loader"))
    import dataload  # type: ignore

    out = work / "data"
    with contextlib.redirect_stdout(logf), contextlib.redirect_stderr(logf):
        if data.get("from_manifest"):
            if manifest is None:
                raise RuntimeError("from_manifest needs a manifest")
            for rel in task_data_rels(data, manifest):
                parts = rel.split("/")
                kind, symbol = parts[2], parts[3]
                month = parts[4][-11:-4]
                result = dataload.load_month(kind, symbol, month, out)
                if result.get("status") not in ("ok", "cached"):
                    raise RuntimeError(f"data unavailable: {kind}/{month}")
        else:
            for symbol in data.get("symbols", []):
                for kind in data.get("kinds", []):
                    for month in data.get("months", []):
                        result = dataload.load_month(kind, symbol, month, out)
                        if result.get("status") not in ("ok", "cached"):
                            raise RuntimeError(f"data unavailable: {kind}/{month}")
        if data.get("crlf"):
            to_crlf(out)
    return out


def make_universe(task: dict, work: Path) -> Path:
    rows = task.get("universe") or []
    path = work / "universe.csv"
    lines = ["symbol,start,end"]
    lines += [f'{r["symbol"]},{r["start"]},{r["end"]}' for r in rows]
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")
    return path


def run_engine(core: Path, task: dict, work: Path, data_root: Path, logf) -> int:
    module = task["module"]
    argv: list[str] = list(task.get("args") or [])
    if task.get("universe"):
        argv += ["--universe", str(work / "universe.csv")]
    if task.get("data"):
        argv += ["--data", str(data_root)]
    outdir = work / "out"
    outdir.mkdir(parents=True, exist_ok=True)
    if task.get("report"):
        argv += ["--out", str(outdir / task["report"])]
    if task.get("cache"):
        cache_dir = outdir / task["cache"]
        cache_dir.mkdir(parents=True, exist_ok=True)
        argv += ["--cache", str(cache_dir)]
    if task.get("trades"):
        argv += ["--trades-out", str(outdir / task["trades"])]

    code = (
        "import sys; sys.path[:0]=[%r,%r]; import %s; "
        "raise SystemExit(%s.main(sys.argv[1:]))"
        % (str(core), str(core / "core"), module, module)
    )
    logf.write("$ " + " ".join([module] + argv) + "\n")
    logf.flush()
    timeout = task.get("timeout_min")
    try:
        proc = subprocess.run(
            [sys.executable, "-c", code, *argv],
            cwd=str(core),
            stdout=logf,
            stderr=subprocess.STDOUT,
            timeout=(timeout * 60 if timeout else None),
        )
        return proc.returncode
    except subprocess.TimeoutExpired:
        logf.write("timeout\n")
        logf.flush()
        return 124


def write_data_manifest(outdir: Path, data_root: Path, data: dict, manifest: dict[str, str]) -> None:
    lines = []
    for rel in task_data_rels(data, manifest):
        path = data_root / rel
        if path.is_file():
            lines.append(f"{sha256_file_normalized(path)}  {rel}")
    (outdir / "data_manifest.txt").write_text("\n".join(lines) + "\n", encoding="utf-8")


def artifact_id(task_id: str) -> str:
    return task_id[1:] if task_id.startswith("t") and task_id[1:].isdigit() else task_id


def package(work: Path, task: dict, recipients: Path, age_bin: str, engine_rc: int, log_path: Path) -> Path:
    pid = artifact_id(str(task["id"]))
    outdir = work / "out"
    result = {
        "task": task["id"],
        "engine_rc": engine_rc,
        "files": {},
    }
    for path in sorted(outdir.rglob("*")):
        if path.is_file() and path.suffix != ".age" and path.name != "result.json":
            result["files"][str(path.relative_to(outdir))] = {
                "sha256": sha256_file(path),
                "size": path.stat().st_size,
            }
    (outdir / "result.json").write_text(
        json.dumps(result, ensure_ascii=False, indent=1), encoding="utf-8"
    )

    tar_path = work / f"p{pid}.tar.gz"
    with tarfile.open(tar_path, "w:gz") as tar:
        tar.add(outdir, arcname="out")
        tar.add(log_path, arcname="run.log")

    enc_path = work / f"p{pid}.tar.age"
    with open(log_path, "a", encoding="utf-8") as logf:
        subprocess.run(
            [age_bin, "-R", str(recipients), "-o", str(enc_path), str(tar_path)],
            stdout=logf,
            stderr=logf,
            check=True,
        )
    tar_path.unlink()
    return enc_path


def run_task(args) -> int:
    core = Path(args.core).resolve()
    work = Path(args.work).resolve()
    work.mkdir(parents=True, exist_ok=True)
    log_path = work / "run.log"
    task = None
    engine_rc = 1
    ok = False

    with open(log_path, "a", encoding="utf-8", errors="replace") as logf:
        try:
            spec = json.loads((core / "runs" / args.run_id / "tasks.json").read_text(encoding="utf-8"))
            if args.task not in spec.get("tasks", {}):
                raise KeyError("unknown task")
            task = dict(spec["tasks"][args.task])
            task["id"] = args.task
            recipients = Path(args.recipients).resolve()
            if not recipients.is_file():
                raise FileNotFoundError("recipients")

            data_root = None
            if task.get("data"):
                manifest = read_manifest(core / task["manifest"])
                if args.data_root:
                    data_root = Path(args.data_root).resolve()
                else:
                    data_root = download_task_data(core, task["data"], work, logf, manifest)
                bad = verify_task_data(data_root, manifest, task["data"])
                (work / "out").mkdir(parents=True, exist_ok=True)
                write_data_manifest(work / "out", data_root, task["data"], manifest)
                if bad:
                    logf.write("data verification failed:\n" + "\n".join(bad) + "\n")
                    logf.flush()
                    engine_rc = 2
                else:
                    logf.write("data verification ok\n")
                    logf.flush()

            if task.get("universe"):
                make_universe(task, work)
            if engine_rc == 2:
                ok = False
            else:
                if task.get("data") and data_root is None:
                    raise RuntimeError("data root")
                engine_rc = run_engine(core, task, work, data_root, logf)
                ok_rc = task.get("ok_rc", [0])
                out_file = work / "out" / task.get("report", "") if task.get("report") else None
                ok = engine_rc in ok_rc and (out_file is None or out_file.is_file())
            if task.get("data") and data_root is not None:
                write_data_manifest(work / "out", data_root, task["data"], read_manifest(core / task["manifest"]))
        except Exception:
            traceback.print_exc(file=logf)
            logf.flush()
            ok = False
            engine_rc = engine_rc if engine_rc != 0 else 1

    # Always package what exists, so a failed run can still be diagnosed from the
    # encrypted artifact.  The console gets one line only.
    try:
        package(work, task or {"id": args.task}, Path(args.recipients).resolve(), args.age, engine_rc, log_path)
    except Exception:
        with open(log_path, "a", encoding="utf-8") as logf:
            traceback.print_exc(file=logf)
        ok = False

    if ok:
        print(f"{args.task} ok rc={engine_rc}", flush=True)
        return 0
    print(f"{args.task} fail rc={engine_rc}", flush=True)
    return 1


def collect(args) -> int:
    in_dir = Path(args.in_dir).resolve()
    out_dir = Path(args.out).resolve()
    out_dir.mkdir(parents=True, exist_ok=True)
    recipients = Path(args.recipients).resolve()
    files = sorted(in_dir.rglob("*.age"))
    lines = []
    for path in files:
        lines.append(f"{sha256_file(path)}  {path.name}  {path.stat().st_size}")
    manifest = out_dir / "manifest.txt"
    manifest.write_text("\n".join(lines) + ("\n" if lines else ""), encoding="utf-8")

    tar_path = out_dir / "summary.tar.gz"
    with tarfile.open(tar_path, "w:gz") as tar:
        tar.add(manifest, arcname="manifest.txt")
    enc_path = out_dir / "summary.tar.age"
    subprocess.run([args.age, "-R", str(recipients), "-o", str(enc_path), str(tar_path)], check=True)
    tar_path.unlink()
    print(f"collect ok {len(files)}", flush=True)
    return 0


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(add_help=True)
    parser.add_argument("--task")
    parser.add_argument("--run-id")
    parser.add_argument("--core")
    parser.add_argument("--work")
    parser.add_argument("--data-root", default=None)
    parser.add_argument("--recipients", default=str(HERE / "recipients.txt"))
    parser.add_argument("--age", default=os.environ.get("AGE_BIN") or shutil.which("age") or "age")
    parser.add_argument("--collect", action="store_true")
    parser.add_argument("--in", dest="in_dir")
    parser.add_argument("--out", dest="out")
    a = parser.parse_args(argv)

    if a.collect:
        if not a.in_dir or not a.out:
            parser.error("collect needs --in and --out")
        return collect(a)
    if not (a.task and a.run_id and a.core and a.work):
        parser.error("task needs --task --run-id --core --work")
    return run_task(a)


if __name__ == "__main__":
    raise SystemExit(main())
