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
import io
import json
import os
import shutil
import subprocess
import sys
import tarfile
import traceback
import urllib.request
import zipfile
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
    raw = bool(data.get("raw_sha256") or data.get("t5d") or data.get("t5k"))
    expected = task_data_rels(data, manifest)
    for rel in expected:
        want = manifest.get(rel)
        if want is None:
            bad.append(f"{rel}: not in manifest")
            continue
        path = root / rel
        if not path.is_file():
            bad.append(f"{rel}: missing")
            continue
        got = sha256_file(path) if raw else sha256_file_normalized(path)
        if got != want:
            bad.append(f"{rel}: sha256 mismatch (got {got[:16]} want {want[:16]})")
    if data.get("t5d") or data.get("t5k"):
        allowed = set(expected)
        for path in sorted(root.rglob("*")):
            if path.is_file():
                rel = path.relative_to(root).as_posix()
                if rel not in allowed:
                    bad.append(f"{rel}: extra file")
    return bad


def to_crlf_file(path: Path) -> None:
    data = path.read_bytes()
    data = data.replace(b"\r\n", b"\n").replace(b"\r", b"\n").replace(b"\n", b"\r\n")
    path.write_bytes(data)


def to_crlf(root: Path) -> None:
    """Cloud loader writes LF; local T5 is CRLF and the engine's cache validity
    check compares file sizes, so the downloaded chunk must be byte-identical
    to the local set before the engine runs."""
    for path in root.rglob("*.csv"):
        to_crlf_file(path)


def raw_csv_bytes(dataload, kind: str, symbol: str, month: str) -> bytes:
    """CSV из того же архива data.binance.vision, без нормализации.

    Локальный набор T5 хранит часть файлов (mark price) в исходном виде
    Binance — с 12 колонками; загрузчик их нормализует и теряет колонки.
    Кэш сверяет файлы с манифестом, поэтому для таких файлов нужен исходник.
    """
    template = dataload.KINDS[kind][1]
    url = f"{dataload.VISION}/{template.format(period='monthly', sym=symbol, date=month)}"
    request = urllib.request.Request(url, headers={"User-Agent": dataload.USER_AGENT})
    with urllib.request.urlopen(request, timeout=120) as response:
        blob = response.read()
    with zipfile.ZipFile(io.BytesIO(blob)) as archive:
        return archive.read(archive.namelist()[0])


def materialize_manifest(dataload, root: Path, rels: list[str], manifest: dict[str, str], logf) -> list[str]:
    """Приводит скачанные файлы к путям и содержимому манифеста.

    Загрузчик пишет файлы под своими именами (funding: `-futures_funding-`,
    в старых наборах `-fundingRate-`) и в нормализованном виде.  Здесь файл
    переименовывается в путь из манифеста; если после этого sha256 не совпал,
    берётся исходный CSV из архива.  Возвращает список нерешённых путей.
    """
    bad: list[str] = []
    for rel in rels:
        want = manifest[rel]
        path = root / rel
        if path.is_file() and sha256_file_normalized(path) == want:
            continue
        month = path.name[-11:-4]
        renamed = False
        for candidate in sorted(path.parent.glob(f"*{month}*.csv")):
            if candidate == path:
                continue
            if sha256_file_normalized(candidate) == want:
                candidate.replace(path)
                renamed = True
                break
        if renamed:
            continue
        parts = rel.split("/")
        kind, symbol = parts[2], parts[3]
        try:
            data = raw_csv_bytes(dataload, kind, symbol, month)
        except Exception as exc:  # сеть/архив: файл останется в списке ошибок
            logf.write(f"raw fetch failed: {rel}: {exc}\n")
            bad.append(rel)
            continue
        if hashlib.sha256(data.replace(b"\r\n", b"\n").replace(b"\r", b"\n")).hexdigest() == want:
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_bytes(data)
        else:
            bad.append(rel)
    return bad


def materialize_t5d(dataload, fima_loader, root: Path, rels: list[str], manifest: dict[str, str], logf) -> list[str]:
    """t5d: файлы набора — сырые байты из манифеста, два загрузчика.

    В t5d .json-метаданные есть у месяцев обоих загрузчиков: fima_loader (нет
    поля daily_fallback) и dataload (есть daily_fallback/daily_tried). Поэтому
    месяц с .json сначала собирается fima_loader, при несовпадении сырых
    sha256 — dataload (и наоборот для месяца без .json). Оба пишут LF, затем
    CSV переводится в CRLF, в .json пересчитывается sha256_csv по CRLF-байтам
    CSV и переносы ставятся CRLF; лишние файлы удаляются."""
    need: dict[tuple[str, str, str], dict[str, str | None]] = {}
    for rel in rels:
        parts = rel.split("/")
        if len(parts) != 5:
            continue
        kind, symbol, name = parts[2], parts[3], parts[4]
        month = name.rsplit(".", 1)[0][-7:]
        key = (kind, symbol, month)
        slot = need.setdefault(key, {"csv": None, "json": None})
        if name.lower().endswith(".csv"):
            slot["csv"] = rel
        elif name.lower().endswith(".json"):
            slot["json"] = rel

    bad: list[str] = []
    for (kind, symbol, month), slot in sorted(need.items()):
        csv_rel = slot["csv"]
        json_rel = slot["json"]
        if csv_rel is None:
            continue
        expected = [r for r in (csv_rel, json_rel) if r]
        candidates = [(fima_loader, "fima"), (dataload, "dataload")] if json_rel else [(dataload, "dataload"), (fima_loader, "fima")]
        csv_path = root / csv_rel
        sidecar = csv_path.with_suffix(".json")
        matched = False
        for loader, label in candidates:
            for p in (csv_path, sidecar):
                if p.is_file():
                    p.unlink()
            try:
                result = loader.load_month(kind, symbol, month, root)
            except Exception as exc:
                logf.write(f"t5d {label} failed: {csv_rel}: {exc}\n")
                continue
            if result.get("status") not in ("ok", "cached"):
                logf.write(f"t5d {label} status {result.get('status')}: {csv_rel}\n")
                continue
            if not csv_path.is_file():
                logf.write(f"t5d {label} did not write: {csv_rel}\n")
                continue
            to_crlf_file(csv_path)
            if json_rel is not None:
                if not sidecar.is_file():
                    logf.write(f"t5d {label} json sidecar missing: {json_rel}\n")
                    continue
                meta = json.loads(sidecar.read_text(encoding="utf-8"))
                meta["sha256_csv"] = hashlib.sha256(csv_path.read_bytes()).hexdigest()
                sidecar.write_bytes(
                    json.dumps(meta, ensure_ascii=False, indent=1).encode("utf-8").replace(b"\n", b"\r\n")
                )
            elif sidecar.is_file():
                sidecar.unlink()
            if all((root / rel).is_file() and hashlib.sha256((root / rel).read_bytes()).hexdigest() == manifest[rel]
                   for rel in expected):
                matched = True
                break
            logf.write(f"t5d {label} mismatch: {csv_rel}\n")
        if not matched:
            logf.write(f"t5d unresolved: {csv_rel}\n")
            bad.extend(expected)

    allowed = set(rels)
    for path in sorted(root.rglob("*")):
        if path.is_file():
            rel = path.relative_to(root).as_posix()
            if rel not in allowed:
                logf.write(f"t5d removed extra file: {rel}\n")
                path.unlink()
    for rel in rels:
        if manifest.get(rel) is not None and not (root / rel).is_file():
            logf.write(f"t5d missing after materialize: {rel}\n")
            bad.append(rel)
    return sorted(set(bad))


def run_day_fill(core: Path, root: Path, logf) -> int:
    """t5k: дозаполнение суток Last/Mark из дневных архивов Binance (fima_day_fill.py без --check)."""
    script = core / "spec" / "bt" / "audits" / "Проверка_полноты_данных_19" / "fima_day_fill.py"
    report = root.parent / "out" / "dayfill_report.csv"
    report.parent.mkdir(parents=True, exist_ok=True)
    proc = subprocess.run(
        [sys.executable, "-X", "utf8", str(script), "--data", str(root), "--kinds", "last,mark", "--report", str(report)],
        cwd=str(core),
        stdout=logf,
        stderr=subprocess.STDOUT,
    )
    logf.write(f"day_fill rc={proc.returncode}\n")
    logf.flush()
    return proc.returncode


def materialize_t5k(dataload, fima_loader, core: Path, root: Path, rels: list[str], manifest: dict[str, str], logf) -> list[str]:
    """t5k: как t5d (два загрузчика, сырые байты, CRLF) плюс дозаполнение суток.

    Месяцы, которых дозаполнение не касается, совпадают с t5d и сверяются с манифестом сразу.
    Месяцы с добавленными минутами сверяются после fima_day_fill.py --kinds last,mark, когда
    в каталоге уже есть файлы обоих видов (Last и Mark): дозаполнение идёт одним проходом после загрузки.
    """
    need: dict[tuple[str, str, str], dict[str, str | None]] = {}
    for rel in rels:
        parts = rel.split("/")
        if len(parts) != 5:
            continue
        kind, symbol, name = parts[2], parts[3], parts[4]
        month = name.rsplit(".", 1)[0][-7:]
        slot = need.setdefault((kind, symbol, month), {"csv": None, "json": None})
        if name.lower().endswith(".csv"):
            slot["csv"] = rel
        elif name.lower().endswith(".json"):
            slot["json"] = rel

    def matches(expected: list[str]) -> bool:
        return all(
            (root / rel).is_file() and hashlib.sha256((root / rel).read_bytes()).hexdigest() == manifest[rel]
            for rel in expected
        )

    def load_candidate(loader, kind: str, symbol: str, month: str, csv_rel: str, json_rel: str | None):
        csv_path = root / csv_rel
        sidecar = csv_path.with_suffix(".json")
        for q in (csv_path, sidecar):
            if q.is_file():
                q.unlink()
        result = loader.load_month(kind, symbol, month, root)
        if result.get("status") not in ("ok", "cached"):
            return False
        if not csv_path.is_file():
            return False
        to_crlf_file(csv_path)
        if json_rel is not None:
            if not sidecar.is_file():
                return False
            meta = json.loads(sidecar.read_text(encoding="utf-8"))
            meta["sha256_csv"] = hashlib.sha256(csv_path.read_bytes()).hexdigest()
            sidecar.write_bytes(
                json.dumps(meta, ensure_ascii=False, indent=1).encode("utf-8").replace(b"\n", b"\r\n")
            )
        elif sidecar.is_file():
            sidecar.unlink()
        return True

    bad: list[str] = []
    pending: list[dict] = []
    for (kind, symbol, month), slot in sorted(need.items()):
        csv_rel = slot["csv"]
        json_rel = slot["json"]
        if csv_rel is None:
            continue
        expected = [r for r in (csv_rel, json_rel) if r]
        candidates = [(fima_loader, "fima"), (dataload, "dataload")] if json_rel else [(dataload, "dataload"), (fima_loader, "fima")]
        if kind in ("futures_klines", "futures_mark"):
            loader, label = candidates[0]
            try:
                ok_load = load_candidate(loader, kind, symbol, month, csv_rel, json_rel)
            except Exception as exc:
                logf.write(f"t5k {label} failed: {csv_rel}: {exc}\n")
                ok_load = False
            if ok_load and matches(expected):
                continue
            logf.write(f"t5k {label} mismatch (deferred to day_fill): {csv_rel}\n")
            pending.append({"kind": kind, "symbol": symbol, "month": month, "csv_rel": csv_rel, "json_rel": json_rel,
                            "expected": expected, "alts": candidates[1:]})
            continue
        matched = False
        for loader, label in candidates:
            try:
                ok_load = load_candidate(loader, kind, symbol, month, csv_rel, json_rel)
            except Exception as exc:
                logf.write(f"t5k {label} failed: {csv_rel}: {exc}\n")
                continue
            if ok_load and matches(expected):
                matched = True
                break
            logf.write(f"t5k {label} mismatch: {csv_rel}\n")
            if ok_load and matches(expected):
                matched = True
                break
        if not matched:
            logf.write(f"t5k unresolved: {csv_rel}\n")
            bad.extend(expected)

    if pending:
        run_day_fill(core, root, logf)
        rest = []
        for item in pending:
            if matches(item["expected"]):
                continue
            rest.append(item)
        for item in rest:
            ok = False
            for loader, label in item["alts"]:
                try:
                    ok_load = load_candidate(loader, item["kind"], item["symbol"], item["month"], item["csv_rel"], item["json_rel"])
                except Exception as exc:
                    logf.write(f"t5k {label} failed: {item['csv_rel']}: {exc}\n")
                    continue
                if not ok_load:
                    logf.write(f"t5k {label} status not ok: {item['csv_rel']}\n")
                    continue
                run_day_fill(core, root, logf)
                if matches(item["expected"]):
                    ok = True
                    break
                logf.write(f"t5k {label} mismatch: {item['csv_rel']}\n")
            if not ok:
                logf.write(f"t5k unresolved: {item['csv_rel']}\n")
                bad.extend(item["expected"])

    allowed = set(rels)
    for path in sorted(root.rglob("*")):
        if path.is_file():
            rel = path.relative_to(root).as_posix()
            if rel not in allowed:
                logf.write(f"t5k removed extra file: {rel}\n")
                path.unlink()
    for rel in rels:
        if manifest.get(rel) is not None and not (root / rel).is_file():
            logf.write(f"t5k missing after materialize: {rel}\n")
            bad.append(rel)
    return sorted(set(bad))

def download_task_data(core: Path, data: dict, work: Path, logf, manifest: dict[str, str] | None = None) -> Path:
    sys.path.insert(0, str(core / "tools" / "loader"))
    import dataload  # type: ignore

    out = work / "data"
    with contextlib.redirect_stdout(logf), contextlib.redirect_stderr(logf):
        if data.get("t5d") or data.get("t5k"):
            if manifest is None:
                raise RuntimeError("t5d/t5k needs a manifest")
            import fima_loader  # type: ignore
            rels = task_data_rels(data, manifest)
            if data.get("t5k"):
                unresolved = materialize_t5k(dataload, fima_loader, core, out, rels, manifest, logf)
            else:
                unresolved = materialize_t5d(dataload, fima_loader, out, rels, manifest, logf)
            if unresolved:
                logf.write("t5d/t5k manifest unresolved:\n" + "\n".join(unresolved) + "\n")
        elif data.get("from_manifest"):
            if manifest is None:
                raise RuntimeError("from_manifest needs a manifest")
            rels = task_data_rels(data, manifest)
            for rel in rels:
                parts = rel.split("/")
                kind, symbol = parts[2], parts[3]
                month = parts[4][-11:-4]
                result = dataload.load_month(kind, symbol, month, out)
                if result.get("status") not in ("ok", "cached"):
                    raise RuntimeError(f"data unavailable: {kind}/{month}")
            unresolved = materialize_manifest(dataload, out, rels, manifest, logf)
            if unresolved:
                logf.write("manifest mismatch after raw fallback:\n" + "\n".join(unresolved) + "\n")
        else:
            for symbol in data.get("symbols", []):
                for kind in data.get("kinds", []):
                    for month in data.get("months", []):
                        result = dataload.load_month(kind, symbol, month, out)
                        if result.get("status") not in ("ok", "cached"):
                            raise RuntimeError(f"data unavailable: {kind}/{month}")
        if data.get("crlf") and not data.get("t5d") and not data.get("t5k"):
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
    raw = bool(data.get("raw_sha256") or data.get("t5d") or data.get("t5k"))
    lines = []
    for rel in task_data_rels(data, manifest):
        path = data_root / rel
        if path.is_file():
            digest = sha256_file(path) if raw else sha256_file_normalized(path)
            lines.append(f"{digest}  {rel}")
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
