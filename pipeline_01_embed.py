#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
pipeline_01_embed.py
====================
Stage 1 — register and embed all tracks.

Order of the stages: Download → Embed → [import into Rekordbox] → Cluster → Tag & Sync.

Stages:
  1.0 DB path reconcile — rows whose file moved (e.g. .mp3 replaced by .flac) are
                re-pointed; rows of files that were removed are pruned.
  1  Register — every file in the library folder (paths.audio) without a music.db row:
                metadata, BPM (70-180, else discarded) and key, in parallel.
  2  Scan     — every library file without embeddings: the full Essentia model stack.
                Commits every --commit-every tracks; errors are logged.
  2b Re-score — rows scored by an older version of this stage
                (tracks.features_version < vibe.FEATURES_VERSION) get effnet + heads
                re-run; MAEST genre scores are kept. Progress is saved as it goes.
  3  Ledger   — every library file has a ledger entry (a minimal one if needed).
  3.5 Tags    — MP3s without artist/title/genre tags get them.

Features version 2 (see vibe.py): effnet gets 16 kHz audio, each head's column is
picked by class NAME from its .json, and mean + 90th percentile over frames are stored.

JOIN KEY: file path. No Spotify IDs anywhere in this file.

MODELS (all in TRAINED_DIR, all expect 16 kHz input):
  discogs-effnet-bs64-1.pb              backbone embeddings (n_frames × 1280)
  discogs-maest-30s-pw-519l-2.pb        genre classification (3 × 30s windows)
  voice_instrumental-discogs-effnet-1   vocals probability
  danceability-discogs-effnet-1         danceability score
  timbre-discogs-effnet-1               timbre score (bright)
  mood_aggressive/happy/relaxed/        binary mood models (positive class;
    sad/acoustic/party                    party_score = mood_party since v2)
  mtg_jamendo_moodtheme                 multi-label mood/theme (blob, mean + p90)
  mtg_jamendo_instrument                multi-label instrument (blob)
"""

import shutil
import os, json, logging
from pathlib import Path
from datetime import datetime
from concurrent.futures import ProcessPoolExecutor, as_completed
import sqlite3
import gc
import numpy as np
from tqdm import tqdm
from mutagen import File as MutagenFile
from mutagen.easyid3 import EasyID3
from mutagen.id3 import ID3NoHeaderError

# Canonical path handling — single source of truth (see dj_paths.py)
from dj_paths import to_key as _norm, to_path, to_win, atomic_write_json, db_relink_track, progress
from config import load, resolve_model_dir
from vibe import FEATURES_VERSION, V2_TRACK_COLUMNS, V2_META_COLUMNS

os.environ["TF_CPP_MIN_LOG_LEVEL"] = "3"
import essentia.standard as es
from essentia.standard import (
    TensorflowPredictMAEST,
    TensorflowPredictEffnetDiscogs,
    TensorflowPredict2D,
)
from essentia import EssentiaLogger
EssentiaLogger().warningActive = False

import argparse
_parser = argparse.ArgumentParser(description="DJ Pipeline - Embed & register tracks")
_parser.add_argument("--commit-every", type=int, default=10, help="Commit to DB every N tracks (default: 10)")
_parser.add_argument("--debug", nargs="?", const=1, default=None, type=int, metavar="N", help="Process N tracks only (default: 1)")
_parser.add_argument("--workers", type=int, default=None, metavar="N", help="Stage-1 workers (default: config or cpu-4)")
_parser.add_argument("--no-interactive", action="store_true")
_parser.add_argument("--no-relink", action="store_true",
                     help="Skip the DB path reconcile (rows whose file moved / changed extension)")
_parser.add_argument("--relink-dry-run", action="store_true",
                     help="Report what the DB path reconcile would change, change nothing")
_args = _parser.parse_args()

# ══════════════════════════════════════════════════════════════════════════════
# CONFIG
# ══════════════════════════════════════════════════════════════════════════════
# ── Load config — single source of truth (config.py / config.json) ────────────
cfg = load()

NEW_AUDIO   = cfg.paths.audio
NEW_DB      = cfg.paths.music_db
LOG_DIR     = cfg.paths.logs
LEDGER      = cfg.paths.ledger
TMP_DIR     = cfg.paths.tmp
BIN_DIR     = cfg.paths.bin
BIN_DIR.mkdir(parents=True, exist_ok=True)

# Essentia models: configured dir, else the repo-bundled models/ (shipped via git).
TRAINED_DIR = resolve_model_dir(cfg.embed.model_dir)

COMMIT_EVERY = _args.commit_every
MAX_WORKERS  = _args.workers or (cfg.embed.workers or max(1, os.cpu_count() - 4))
DEBUG_LIMIT  = _args.debug

AUDIO_EXTS   = {f".{e.lower().lstrip('.')}" for e in cfg.download.accepted_formats}
AUDIO_SR     = 44100          # BPM/key extractors (Stage 1) are built for 44.1 kHz
MODEL_SR     = 16000          # every Essentia TF model here (effnet, heads, MAEST)
MAEST_SR     = MODEL_SR
MAEST_RUNS   = 3
BPM_MIN      = 70
BPM_MAX      = 180

# mood_party used to be loaded twice (as "party" too) and party_score read its
# "non_party" column; party_score is now the same positive score as mood_party.
MODEL_FILES = {
    "effnet":          "discogs-effnet-bs64-1.pb",
    "maest":           "discogs-maest-30s-pw-519l-2.pb",
    "vocals":          "voice_instrumental-discogs-effnet-1.pb",
    "danceability":    "danceability-discogs-effnet-1.pb",
    "timbre":          "timbre-discogs-effnet-1.pb",
    "moodtheme":       "mtg_jamendo_moodtheme-discogs-effnet-1.pb",
    "instrument":      "mtg_jamendo_instrument-discogs-effnet-1.pb",
    "mood_aggressive": "mood_aggressive-discogs-effnet-1.pb",
    "mood_happy":      "mood_happy-discogs-effnet-1.pb",
    "mood_relaxed":    "mood_relaxed-discogs-effnet-1.pb",
    "mood_sad":        "mood_sad-discogs-effnet-1.pb",
    "mood_acoustic":   "mood_acoustic-discogs-effnet-1.pb",
    "mood_party":      "mood_party-discogs-effnet-1.pb",
}

LABEL_FILES = {
    "maest":      "discogs-maest-30s-pw-519l-2.json",
    "instrument": "mtg_jamendo_instrument-discogs-effnet-1.json",
    "moodtheme":  "mtg_jamendo_moodtheme-discogs-effnet-1.json",
}

# Binary effnet heads: model key -> (class whose probability we store, mean
# column, p90 column). The column index is looked up by this NAME in the model's
# .json -- class order differs per model (aggressive/happy/acoustic list the
# positive class first, party/relaxed/sad second), which is how four columns
# ended up inverted when the index was hard-coded.
HEADS = {
    "danceability":    ("danceable",  "danceability",    "danceability_p90"),
    "mood_party":      ("party",      "mood_party",      "mood_party_p90"),
    "mood_aggressive": ("aggressive", "mood_aggressive", "mood_aggressive_p90"),
    "mood_happy":      ("happy",      "mood_happy",      "mood_happy_p90"),
    "mood_relaxed":    ("relaxed",    "mood_relaxed",    "mood_relaxed_p90"),
    "mood_sad":        ("sad",        "mood_sad",        "mood_sad_p90"),
    "mood_acoustic":   ("acoustic",   "mood_acoustic",   "mood_acoustic_p90"),
    "vocals":          ("voice",      "vocals_prob",     "vocals_p90"),
    "timbre":          ("bright",     "timbre",          None),
}
# timbre ships without a .json; this is its published class order (index 0 is
# what the old code stored).
HEAD_CLASS_FALLBACK = {"timbre": ["bright", "dark"]}
# Without these a re-score can't produce a vibe, so it isn't attempted.
CORE_HEADS = ("mood_party", "mood_aggressive")

# ── Init ──────────────────────────────────────────────────────────────────────
LOG_DIR.mkdir(parents=True, exist_ok=True)
TMP_DIR.mkdir(parents=True, exist_ok=True)
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s  %(levelname)s  %(message)s",
    handlers=[
        logging.FileHandler(LOG_DIR / "pipeline_01.log", encoding="utf-8"),
        logging.StreamHandler(),
    ],
)

# ── Init ──────────────────────────────────────────────────────────────────────
def log_err(path, stage, err):
    logging.error(f"[{stage}] {Path(path).name}: {err}")

print("=== Pipeline 01: Embed ===")

missing = [k for k, f in MODEL_FILES.items() if not (TRAINED_DIR / f).exists()]
if missing:
    print(f"  !! Missing models: {missing}")
else:
    print("  ✓ All model files present.")

print(f"  CPU workers: {MAX_WORKERS}")

def save_ledger(ledger: dict):
    atomic_write_json(LEDGER, ledger)


# ══════════════════════════════════════════════════════════════════════════════
# DB HELPERS
# ══════════════════════════════════════════════════════════════════════════════
DB_SCHEMA = """
CREATE TABLE IF NOT EXISTS tracks (
    path              TEXT PRIMARY KEY,
    filename          TEXT,
    extension         TEXT,
    artist            TEXT,
    title             TEXT,
    genre             TEXT,
    bpm               REAL,
    key               TEXT,
    vocals_prob       REAL CHECK (vocals_prob >= 0.0 AND vocals_prob <= 1.0),
    duration          REAL,
    duration_time     TEXT,
    size              REAL,
    bitrate           INTEGER,
    sample_rate       INTEGER,
    channels          INTEGER,
    rating            REAL CHECK (rating >= 0 AND rating <= 5),
    danceability      REAL,
    party_score       REAL,
    timbre            REAL,
    mood_aggressive   REAL,
    mood_happy        REAL,
    mood_relaxed      REAL,
    mood_sad          REAL,
    mood_acoustic     REAL,
    mood_party        REAL,
    date_added        TEXT DEFAULT (datetime('now'))
);
CREATE TABLE IF NOT EXISTS track_metadata (
    track_path    TEXT PRIMARY KEY,
    genre_scores  BLOB,
    embeddings    BLOB,
    moodtheme     BLOB,
    instrument    BLOB,
    FOREIGN KEY(track_path) REFERENCES tracks(path)
);
CREATE INDEX IF NOT EXISTS idx_tracks_path   ON tracks(path);
CREATE INDEX IF NOT EXISTS idx_metadata_path ON track_metadata(track_path);
"""

def _open_db(path: Path) -> sqlite3.Connection:
    path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(path)
    conn.executescript(DB_SCHEMA)
    # Features v2 columns (vibe.py), added to a database made before they existed.
    # features_version stays NULL on old rows: that marks them for the re-score (2b).
    existing = {r[1] for r in conn.execute("PRAGMA table_info(tracks)").fetchall()}
    for col, typ in V2_TRACK_COLUMNS.items():
        if col not in existing:
            conn.execute(f"ALTER TABLE tracks ADD COLUMN {col} {typ}")
    existing_m = {r[1] for r in conn.execute("PRAGMA table_info(track_metadata)").fetchall()}
    for col, typ in V2_META_COLUMNS.items():
        if col not in existing_m:
            conn.execute(f"ALTER TABLE track_metadata ADD COLUMN {col} {typ}")
    conn.commit()
    return conn

def _insert(cn, table, cols, vals):
    cn.execute(f"INSERT OR IGNORE INTO {table} ({','.join(cols)}) "
               f"VALUES ({','.join(['?'] * len(cols))})", vals)

def _update(cn, table, set_clause, where_clause, vals):
    cn.execute(f"UPDATE {table} SET {set_clause} WHERE {where_clause}", vals)

def load_ledger() -> dict:
    if not LEDGER.exists():
        return {}
    with open(LEDGER, encoding="utf-8-sig") as f:
        raw = json.load(f)
    return {_norm(k): v for k, v in raw.items()}


_AUDIO_KEY = _norm(str(NEW_AUDIO)).rstrip("/")


def _in_library(path_str) -> bool:
    """File directly in the library folder (cfg.paths.audio): the only one STACKS manages."""
    return _norm(str(path_str)).rsplit("/", 1)[0] == _AUDIO_KEY

def _seed_entry(path_str, artist, title, source, dur_ms=None, size_bytes=None) -> dict:
    """Minimal ledger entry in the SAME canonical schema as
    pipeline_00_download.make_entry(). Keep these fields in sync with pipe00.
    Fingerprint is left None — fingerprinting is a pipe00 ingestion concern."""
    p = to_path(path_str)
    return {
        "path":              str(p),
        "path_win":          to_win(p),
        "artist":            artist or "",
        "title":             title or "",
        "duration_ms":       dur_ms,
        "size_bytes":        size_bytes,
        "fingerprint":       None,
        "size_suspicious":   False,
        "source":            source,
        "original_source":   source,
        "spotify_track_id":  None,
        "_spotify_id":       None,
        "spotify_playlists": [],
        "spot":              None,
        "validated":         None,
        "validated_at":      None,
        "last_sync":         None,
        "likely_dup_of":     None,
    }
# ══════════════════════════════════════════════════════════════════════════════
# Stage 1: Register — BPM, key, metadata for unregistered tracks
# ══════════════════════════════════════════════════════════════════════════════
"""
Walk the library audio dir (paths.audio). First, Stage 1.0 repairs DB rows whose file moved.
For each file not yet in the DB:
  - Extract metadata (duration, bitrate, sample rate, channels, size, ID3 tags)
  - Extract BPM (70-180 range) and key in parallel via ProcessPoolExecutor
  - INSERT OR IGNORE into music.db (no tag writes)
"""
print("\n── Stage 1: Register ──")
progress(1, "Registering new files")

conn_new = _open_db(NEW_DB)


# ── Stage 1.0: DB path reconcile ──────────────────────────────────────────────
def _reconcile_db_paths(conn, dry_run: bool = False) -> dict:
    """Repair `tracks` rows whose file is no longer at the stored path.

    A file leaves its path while its song stays when an upgrade replaced `x.mp3` with
    `x.flac`. For each row with no file, look in the library folder for a file with the
    same name (ignoring extension and punctuation):
      * that file already has its own row  -> the old row is a stale duplicate: delete it
      * that file has no row               -> re-point the row (embeddings stay attached)
      * no such file anywhere              -> the file was binned or deleted: when it has no
                                              ledger entry either and its folder is there
                                              (drive mounted), delete the row ('pruned');
                                              otherwise leave it and report it
    """
    import re, unicodedata
    stats = {"missing": 0, "moved": 0, "merged": 0, "absent": 0, "pruned": 0}
    try:
        _ledger_keys = set(load_ledger().keys()) if LEDGER.exists() else None
    except Exception:                         # noqa: BLE001 -- unreadable ledger: prune nothing
        _ledger_keys = None
    if not _ledger_keys:                      # no / empty ledger: can't tell what was removed
        _ledger_keys = None
    rows = [r[0] for r in conn.execute("SELECT path FROM tracks").fetchall()]
    missing = [p for p in rows if not to_path(p).exists()]
    stats["missing"] = len(missing)
    if not missing:
        return stats

    def _key(stem: str) -> str:
        return re.sub(r"[^a-z0-9]+", "", unicodedata.normalize("NFKD", stem).lower())

    index: dict = {}
    if NEW_AUDIO.exists():
        for f in NEW_AUDIO.iterdir():
            if f.is_file() and f.suffix.lower() in AUDIO_EXTS:
                index.setdefault(_key(f.stem), []).append(f)
    ext_rank = {".flac": 0, ".wav": 1, ".aiff": 2, ".mp3": 3}

    plan, prune = [], []
    for p in missing:
        old = to_path(p)
        cands = [f for f in index.get(_key(old.stem), []) if f != old]
        if not cands:
            if _ledger_keys is not None and _norm(p) not in _ledger_keys and old.parent.is_dir():
                prune.append(p)
                logging.info(f"DB row of a removed file, pruned: {p}")
            else:
                stats["absent"] += 1
                logging.info(f"DB row without file (no replacement found): {p}")
            continue
        cands.sort(key=lambda f: (f.parent != old.parent, ext_rank.get(f.suffix.lower(), 9)))
        plan.append((p, cands[0]))

    registered = set(rows)
    for p, new in plan:
        stats["merged" if str(new) in registered else "moved"] += 1
    stats["pruned"] = len(prune)

    if dry_run:
        for p, new in plan[:15]:
            print(f"    would re-point  {Path(p).name}  ->  {new.name}")
        for p in prune[:15]:
            print(f"    would remove    {Path(p).name}")
        return stats

    if plan or prune:
        bdir = cfg.paths.backups / "music_db"
        bdir.mkdir(parents=True, exist_ok=True)
        shutil.copy2(str(NEW_DB), str(bdir / f"{NEW_DB.stem}_pre_relink_{datetime.now():%Y%m%d_%H%M%S}.db"))
        with conn:
            for p, new in plan:
                db_relink_track(conn, p, new)
            for p in prune:
                conn.execute("DELETE FROM track_metadata WHERE track_path=?", (p,))
                conn.execute("DELETE FROM tracks WHERE path=?", (p,))
    return stats


if _args.no_relink:
    print("\n── Stage 1.0: DB path reconcile ── skipped (--no-relink)")
else:
    print("\n── Stage 1.0: DB path reconcile ──")
    _rc = _reconcile_db_paths(conn_new, dry_run=_args.relink_dry_run)
    print(f"  DB rows without a file:  {_rc['missing']}")
    print(f"    re-pointed to the new file (e.g. .mp3 -> .flac):  {_rc['moved']}")
    print(f"    stale duplicates removed (file already has a row): {_rc['merged']}")
    print(f"    removed: files no longer in the library (binned/deleted): {_rc['pruned']}")
    print(f"    no file anywhere (left in place, ignored downstream): {_rc['absent']}"
          + ("   [dry run - nothing changed]" if _args.relink_dry_run else ""))

# Registered paths (single DB)
reg_new = {r[0] for r in conn_new.execute("SELECT path FROM tracks").fetchall()}
registered = reg_new
_display_registered = reg_new

# Collect audio files to process (single library)
audio_dirs = [NEW_AUDIO]

all_audio = []
for audio_dir in audio_dirs:
    if audio_dir.exists():
        all_audio.extend(
            p for p in audio_dir.iterdir()
            if p.suffix.lower() in AUDIO_EXTS
        )

new_files = [p for p in all_audio if str(p) not in registered]

if DEBUG_LIMIT:
    new_files = new_files[:DEBUG_LIMIT]

print(f"  Audio dirs scanned:  {[str(d) for d in audio_dirs]}")
print(f"  Total audio files:   {len(all_audio)}")
print(f"  Already registered:  {len(_display_registered)}")
print(f"  New to register:     {len(new_files)}")


# ── DB backup ─────────────────────────────────────────────────────────────────
_ts_db = datetime.now().strftime("%Y%m%d_%H%M%S")

if NEW_DB.exists():
    _dst_dir = cfg.paths.backups / "music_db"
    _dst_dir.mkdir(parents=True, exist_ok=True)
    shutil.copy2(str(NEW_DB), str(_dst_dir / f"{NEW_DB.stem}_{_ts_db}.db"))
    print(f"  DB backed up → {_dst_dir}")
    # Rotate — keep last 10
    _old = sorted(_dst_dir.glob(f"{NEW_DB.stem}_*.db"), key=lambda f: f.stat().st_mtime)
    for _f in _old[:-10]:
        _f.unlink()

def _extract_meta(path: Path) -> dict:
    """
    CPU-bound worker — no shared state, no DB access.
    Extracts metadata, BPM (70-180), and key for a single audio file.
    Safe to run in ProcessPoolExecutor.
    """
    r = {
        "path":      str(path),
        "filename":  path.name,
        "extension": path.suffix,
        "date_added": datetime.now().isoformat(),
    }

    # File metadata
    try:
        info           = MutagenFile(path).info
        r["duration"]      = info.length
        r["duration_time"] = f"{int(info.length // 60):02d}:{int(info.length % 60):02d}"
        r["bitrate"]       = getattr(info, "bitrate",     None)
        r["sample_rate"]   = getattr(info, "sample_rate", None)
        r["channels"]      = getattr(info, "channels",    None)
    except Exception:
        r.update(duration=None, duration_time=None,
                 bitrate=None, sample_rate=None, channels=None)

    r["size"] = path.stat().st_size / (1024 * 1024)

    # ID3 tags
    r.update(artist=None, title=None)
    if path.suffix.lower() == ".mp3":
        try:
            tags             = EasyID3(path)
            r["artist"]      = ", ".join(tags.get("artist", [])) or None
            r["title"]       = " ".join(tags.get("title",  [])) or None
        except Exception:
            pass

    # Fallback artist/title from filename
    parts       = path.stem.split(" - ", 1)
    r["artist"] = r["artist"] or (parts[0].strip() if len(parts) > 1 else None)
    r["title"]  = r["title"]  or parts[-1].strip()

    # BPM + Key — single audio load
    try:
        audio = es.MonoLoader(filename=str(path), sampleRate=AUDIO_SR)()
    except Exception:
        audio = None

    try:
        bpm, *_  = es.RhythmExtractor2013(method="multifeature")(audio)
        bpm_val  = round(float(bpm), 2)
        r["bpm"] = bpm_val if BPM_MIN <= bpm_val <= BPM_MAX else None
    except Exception:
        r["bpm"] = None

    try:
        key, scale, strength = es.KeyExtractor()(audio)
        r["key"] = f"{key}{'m' if scale == 'minor' else ''}" if strength >= 0.2 else None
    except Exception:
        r["key"] = None

    del audio

    return r

if new_files:
    screened = new_files              # Download's accept_file gate keeps corrupt files out
    track_rows = []
    with ProcessPoolExecutor(max_workers=MAX_WORKERS) as pool:
        futures = {pool.submit(_extract_meta, p): p for p in screened}
        total_f  = len(futures)
        done_f   = 0
        last_pct = -1
        for fut in tqdm(as_completed(futures), total=total_f, desc="  BPM/Key"):
            done_f += 1
            progress(2 + 8 * done_f / max(1, total_f), "Reading BPM and key")
            pct = done_f * 100 // total_f
            if pct // 5 > last_pct // 5:
                last_pct = pct
                tqdm.write(f"  BPM/Key: {done_f}/{total_f} ({pct}%)")
            try:
                r = fut.result()
                track_rows.append(r)
            except Exception as e:
                for pid, proc in pool._processes.items():
                    if proc.exitcode is not None and proc.exitcode != 0:
                        code = proc.exitcode
                        reason = 'segfault' if code == -11 else 'OOM' if code == -9 else f'code {code}'
                        logging.error(f"Worker PID {pid} exited: {reason}")
                log_err(futures[fut], "REGISTER", e)

    insert_cols = [
        "path", "filename", "extension", "artist", "title",
        "bpm", "key", "duration", "duration_time", "size",
        "bitrate", "sample_rate", "channels",
        "date_added",
    ]
    for r in track_rows:
        _insert(conn_new, "tracks", insert_cols, [r.get(c) for c in insert_cols])
    conn_new.commit()

    print(f"  Registered: {len(track_rows)}")
else:
    print("  Nothing new to register.")


# ══════════════════════════════════════════════════════════════════════════════
# Stage 2: Scan — Essentia models
# ══════════════════════════════════════════════════════════════════════════════
"""
For each file in the library folder: already embedded → skip, else run the full
Essentia model stack.

TF models run sequentially (cannot safely share GPU across processes).
Commits every COMMIT_EVERY tracks. All errors logged.
"""
print("\n── Stage 2: Scan ──")
progress(10, "Analysing audio")

MODEL_OUTPUTS = {
    # Binary classification — single label, softmax
    "vocals":          "model/Softmax",
    "danceability":    "model/Softmax",
    "timbre":          "model/Softmax",
    "mood_aggressive": "model/Softmax",
    "mood_happy":      "model/Softmax",
    "mood_relaxed":    "model/Softmax",
    "mood_sad":        "model/Softmax",
    "mood_acoustic":   "model/Softmax",
    "mood_party":      "model/Softmax",
    # Multi-label classification — sigmoid
    "moodtheme":       "model/Sigmoid",
    "instrument":      "model/Sigmoid",
}

# What's already scanned in new DB
scanned_new = {
    r[0] for r in conn_new.execute(
        "SELECT track_path FROM track_metadata WHERE embeddings IS NOT NULL"
    ).fetchall()
}

# Sort new audio into buckets
new_audio_files = [
    p for p in NEW_AUDIO.iterdir()
    if p.suffix.lower() in AUDIO_EXTS
]

to_scan = [p for p in new_audio_files if str(p) not in scanned_new]

if DEBUG_LIMIT:
    to_scan    = to_scan[:DEBUG_LIMIT]

print(f"  New audio files:      {len(new_audio_files)}")
print(f"  Already embedded:     {len(scanned_new)}")
print(f"  Scan fresh:           {len(to_scan)}")

# Tracks whose scores come from older embed code (features_version < current):
# re-scored in Stage 2b. Rows without a file can't be re-scored; they're left as
# they are (and stay excluded from vibe tags).
# A track whose re-score failed is marked features_version = -FEATURES_VERSION
# ("tried with this version, couldn't") and not retried every run.
_failed_mark = -FEATURES_VERSION
_outdated = [
    r[0] for r in conn_new.execute(
        "SELECT t.path FROM tracks t JOIN track_metadata tm ON t.path = tm.track_path "
        "WHERE tm.embeddings IS NOT NULL AND COALESCE(t.features_version, 0) < ? "
        "AND COALESCE(t.features_version, 0) != ? ORDER BY t.date_added DESC, t.path",
        (FEATURES_VERSION, _failed_mark)).fetchall()
]
to_rescore = [p for p in _outdated if _in_library(p) and to_path(p).exists()]   # DB path strings
_rescore_no_file = len(_outdated) - len(to_rescore)
_rescore_total = len(to_rescore)
if DEBUG_LIMIT:
    to_rescore = to_rescore[:DEBUG_LIMIT]
print(f"  Re-score (old model scores): {_rescore_total}"
      + (f"  (this run: {len(to_rescore)})" if len(to_rescore) != _rescore_total else "")
      + (f"  [{_rescore_no_file} more have no file]" if _rescore_no_file else ""))


# ── Load models ───────────────────────────────────────────────────────────────
EFFNET = MAEST = None
DS: dict = {}          # model key -> TensorflowPredict2D
HEAD_COL: dict = {}    # binary head key -> column index of its HEADS class
maest_classes: list = []


def _load_models(need_maest: bool):
    """Load effnet + downstream heads, and MAEST only when there are fresh scans
    (a re-score keeps the stored genre scores)."""
    global EFFNET, MAEST, maest_classes
    print("\n  Loading models...")
    _mj = TRAINED_DIR / LABEL_FILES["maest"]
    maest_classes = json.loads(_mj.read_text(encoding="utf-8"))["classes"] if _mj.exists() else []

    EFFNET = TensorflowPredictEffnetDiscogs(
        graphFilename=str(TRAINED_DIR / MODEL_FILES["effnet"]),
        output="PartitionedCall:1",
    ) if "effnet" not in missing else None

    if need_maest:
        MAEST = TensorflowPredictMAEST(
            graphFilename=str(TRAINED_DIR / MODEL_FILES["maest"]),
            output="PartitionedCall/Identity_13",
        ) if "maest" not in missing else None

    for key in MODEL_OUTPUTS:
        if key not in missing:
            try:
                DS[key] = TensorflowPredict2D(
                    graphFilename=str(TRAINED_DIR / MODEL_FILES[key]),
                    output=MODEL_OUTPUTS[key],
                )
                print(f"  ✓ {key}")
            except RuntimeError as e:
                print(f"  ✗ {key} — {MODEL_OUTPUTS[key]} invalid, trying Sigmoid...")
                try:
                    DS[key] = TensorflowPredict2D(
                        graphFilename=str(TRAINED_DIR / MODEL_FILES[key]),
                        output="model/Sigmoid",
                    )
                    print(f"  ✓ {key} (Sigmoid)")
                except RuntimeError as e2:
                    print(f"  ✗ {key} FAILED: {e2}")

    # Which output column holds the class we store -- by name, never by position.
    for key, (cls_name, _col, _p90) in HEADS.items():
        if key not in DS:
            continue
        classes = None
        jf = TRAINED_DIR / MODEL_FILES[key].replace(".pb", ".json")
        if jf.exists():
            try:
                classes = json.loads(jf.read_text(encoding="utf-8"))["classes"]
            except (OSError, ValueError, KeyError):
                classes = None
        classes = classes or HEAD_CLASS_FALLBACK.get(key)
        if not classes or cls_name not in classes:
            print(f"  ✗ {key}: can't tell which output is '{cls_name}' (no class list) — not used")
            del DS[key]
            continue
        HEAD_COL[key] = classes.index(cls_name)

    print(f"  Loaded {len(DS)} downstream models.")


def _genre_scores(audio_16k):
    """Run MAEST on up to MAEST_RUNS × 30s windows, average results."""
    if MAEST is None:
        return None
    W = 30 * MAEST_SR
    L = len(audio_16k)
    if L < W:
        return None
    if L >= MAEST_RUNS * W:
        segs = [
            audio_16k[
                int(L * k / (MAEST_RUNS + 1)) - W // 2:
                int(L * k / (MAEST_RUNS + 1)) - W // 2 + W
            ]
            for k in range(1, MAEST_RUNS + 1)
        ]
        preds = np.stack([MAEST(s) for s in segs])
    else:
        preds = MAEST(audio_16k[:W])[np.newaxis]
    return preds.mean(axis=0).squeeze().astype(np.float32)


# Score columns written for every scored track (scan and re-score alike).
SCORE_COLS = ([col for (_c, col, _p) in HEADS.values()] + ["party_score"]
              + [p90 for (_c, _col, p90) in HEADS.values() if p90])


def _score(emb) -> dict:
    """Heads on effnet frames: mean + p90 of each binary head's named class,
    moodtheme mean + p90, instrument mean. Missing/failed heads stay None."""
    out = {}
    for key, (_cls, col, p90_col) in HEADS.items():
        if key not in HEAD_COL:
            continue
        try:
            fr = DS[key](emb)[:, HEAD_COL[key]]
            out[col] = float(fr.mean())
            if p90_col:
                out[p90_col] = float(np.percentile(fr, 90))
        except Exception as e:
            logging.warning(f"[SCORE] {key}: {e}")
    if out.get("mood_party") is not None:
        out["party_score"] = out["mood_party"]   # one model, one meaning (see MODEL_FILES)
    for k in ("moodtheme", "instrument"):
        if k in DS:
            try:
                fr = DS[k](emb)
                out[k] = fr.mean(axis=0).astype(np.float32)
                if k == "moodtheme":
                    out["moodtheme_p90"] = np.percentile(fr, 90, axis=0).astype(np.float32)
            except Exception as e:
                logging.warning(f"[SCORE] {k}: {e}")
    # Only a score set that can drive vibe tags counts as current; otherwise the
    # track stays outdated and is retried next run.
    out["features_version"] = (FEATURES_VERSION
                               if all(out.get(HEADS[k][1]) is not None for k in CORE_HEADS)
                               else None)
    return out


def _blob(a):
    return a.astype(np.float32).tobytes() if a is not None else None


def _fmt_dur(seconds: float) -> str:
    m = max(1, int(round(seconds / 60)))
    h, m = divmod(m, 60)
    return f"{h} h {m:02d} min" if h else f"{m} min"


if to_scan or to_rescore:
    _load_models(need_maest=bool(to_scan))


if to_scan:
    def _flush(batch_tracks, batch_meta):
        """Write a batch of scan results to music.db."""
        scalar_cols = SCORE_COLS + ["genre", "features_version"]
        for r in batch_tracks:
            _update(
                conn_new, "tracks",
                ", ".join(f"{c}=?" for c in scalar_cols),
                "path=?",
                [r.get(c) for c in scalar_cols] + [r["path"]],
            )
        meta_cols = ["track_path", "genre_scores", "embeddings", "moodtheme",
                     "moodtheme_p90", "instrument"]
        for m in batch_meta:
            _insert(conn_new, "track_metadata", meta_cols,
                    [m["path"], m["gs"], m["emb"], m["mt"], m["mt90"], m["inst"]])
        conn_new.commit()

    # ── Scan loop ─────────────────────────────────────────────────────────────
    bt, bm, errors = [], [], 0

    _scan_total = len(to_scan)
    _milestone  = max(1, _scan_total // 20)
    for i, path in enumerate(tqdm(to_scan, desc="  Scanning"), 1):
        progress(10 + 75 * (i - 1) / max(1, _scan_total), f"Analysing audio {i}/{_scan_total}")
        if i == 1 or i % _milestone == 0 or i == _scan_total:
            tqdm.write(f"  [{i:>4}/{_scan_total}]  {path.name}")
        try:
            if EFFNET is None:
                raise RuntimeError("effnet model missing — cannot scan")

            # One 16 kHz load feeds effnet and MAEST: both were trained on 16 kHz.
            a16 = es.MonoLoader(filename=str(path), sampleRate=MODEL_SR,
                                resampleQuality=4)()
            emb = EFFNET(a16)
            gs  = _genre_scores(a16)
            ds  = _score(emb)

            # Top genre from MAEST
            top_genre = None
            if gs is not None and maest_classes:
                top_genre = maest_classes[int(np.argmax(gs))]\
                            .replace("---", " - ").title()
            bt.append({"path": str(path), "genre": top_genre,
                       **{c: ds.get(c) for c in SCORE_COLS},
                       "features_version": ds["features_version"]})
            bm.append({
                "path": str(path),
                "gs":   _blob(gs),
                "emb":  emb.mean(axis=0).astype(np.float32).tobytes(),
                "mt":   _blob(ds.get("moodtheme")),
                "mt90": _blob(ds.get("moodtheme_p90")),
                "inst": _blob(ds.get("instrument")),
            })
            del a16, emb, gs, ds
            gc.collect()
        except Exception as e:
            errors += 1
            log_err(path, "SCAN", e)
            tqdm.write(f"  ERR {path.name}: {e}")
            continue

        if i % COMMIT_EVERY == 0:
            _flush(bt, bm)
            bt.clear()
            bm.clear()

    if bt:
        _flush(bt, bm)

    print(f"  Scanned:  {len(to_scan) - errors}")
    print(f"  Errors:   {errors}  → {LOG_DIR / 'pipeline_01.log'}")


# ══════════════════════════════════════════════════════════════════════════════
# Stage 2b: Re-score tracks scored by older embed code
# ══════════════════════════════════════════════════════════════════════════════
"""
Rows scored by an older version of this stage (features_version < FEATURES_VERSION)
get effnet + heads re-run: new embeddings, mood/party/... mean + p90, moodtheme,
instrument. MAEST genre scores and the genre column are kept. Saved every
COMMIT_EVERY tracks, so an interrupted run loses at most that many.
"""
if _rescore_total:
    print(f"\n── Stage 2b: Re-score ({_rescore_total} tracks scored by an older version) ──")

_core_ok = EFFNET is not None and all(k in HEAD_COL for k in CORE_HEADS)
if to_rescore and not _core_ok:
    print("  !! effnet or the party/aggressive models are missing — re-scoring skipped.")
elif to_rescore:
    import time as _time
    _n = len(to_rescore)
    print(f"  Progress is saved every {COMMIT_EVERY} tracks — stopping is safe, "
          f"the rest continues on the next Embed run.")

    _rs_cols = SCORE_COLS + ["features_version"]

    def _rescore_flush(batch):
        for r in batch:
            if not r.get("features_version"):
                # A core head failed: keep ALL old values (embedding included, so it stays
                # in the old space with its version) and just mark it tried.
                conn_new.execute("UPDATE tracks SET features_version=? WHERE path=?",
                                 (_failed_mark, r["path"]))
                continue
            conn_new.execute(
                f"UPDATE tracks SET {', '.join(c + '=?' for c in _rs_cols)} WHERE path=?",
                [r.get(c) for c in _rs_cols] + [r["path"]])
            conn_new.execute(
                "UPDATE track_metadata SET embeddings=?, moodtheme=?, moodtheme_p90=?, "
                "instrument=? WHERE track_path=?",
                [r["emb"], _blob(r.get("moodtheme")), _blob(r.get("moodtheme_p90")),
                 _blob(r.get("instrument")), r["path"]])
        conn_new.commit()

    _batch, _rs_err, _rs_ok = [], 0, 0
    _t0 = _time.time()
    _milestone = max(1, _n // 20)
    for i, db_path in enumerate(tqdm(to_rescore, desc="  Re-scoring"), 1):
        progress(85 + 10 * (i - 1) / max(1, _n), f"Re-scoring {i}/{_n}")
        try:
            a16 = es.MonoLoader(filename=str(to_path(db_path)), sampleRate=MODEL_SR,
                                resampleQuality=4)()
            emb = EFFNET(a16)
            ds  = _score(emb)
            ds["path"] = db_path
            ds["emb"]  = emb.mean(axis=0).astype(np.float32).tobytes()
            _batch.append(ds)
            if ds["features_version"]:
                _rs_ok += 1
            del a16, emb
        except Exception as e:
            _rs_err += 1
            log_err(db_path, "RESCORE", e)
            tqdm.write(f"  ERR {Path(db_path).name}: {e}")
            # Keep the old scores, but remember it was tried (not retried every run).
            conn_new.execute("UPDATE tracks SET features_version=? WHERE path=?", (_failed_mark, db_path))
        if len(_batch) >= COMMIT_EVERY:
            _rescore_flush(_batch)
            _batch.clear()
            gc.collect()
        if i % _milestone == 0 or i == _n:
            _el = _time.time() - _t0
            _left = _el / i * (_n - i)
            tqdm.write(f"  Re-scored {i}/{_n} ({i * 100 // _n}%)"
                       + (f" — about {_fmt_dur(_left)} left" if i < _n else "")
                       + f"  [{_el / i:.1f} s/track]")
    if _batch:
        _rescore_flush(_batch)
    conn_new.commit()                                # failure marks too

    _left_total = _rescore_total - _rs_ok - _rs_err
    print(f"  Re-scored: {_rs_ok}   Errors: {_rs_err}"
          + (f"   Still to do: {_left_total} (next Embed run)" if _left_total else ""))


# ══════════════════════════════════════════════════════════════════════════════
# Stage 3: Ledger confirmation
# ══════════════════════════════════════════════════════════════════════════════
"""
Confirms that every library track in music.db has a ledger entry; one that
somehow has none gets a minimal one so Tag & Sync can handle it.
Spotify playlist fields left empty; pipeline_03 fills them on first sync.
No Spotify IDs here — path is the join key.
"""

print("\n── Stage 3: Ledger sync ──")
progress(95, "Updating the ledger")

if LEDGER.exists():
    with open(LEDGER, encoding="utf-8-sig") as f:
        ledger = json.load(f)
else:
    ledger = {}

all_db_paths = {r[0] for r in conn_new.execute("SELECT path FROM tracks").fetchall() if _in_library(r[0])}
new_entries  = 0
skipped_missing = 0

for path_str in all_db_paths:
    nk = _norm(path_str)
    if nk not in ledger:
        # A DB row whose file is gone must not become a ledger entry: pipeline_00's
        # reconcile deletes such "ghost" entries again, and this stage re-seeded
        # them on every run (300 of them, forever).
        if not to_path(path_str).exists():
            skipped_missing += 1
            continue
        row = conn_new.execute(
            "SELECT artist, title, duration, size FROM tracks WHERE path=?", (path_str,)
        ).fetchone()
        # A DB track with no ledger entry shouldn't happen in a healthy pipeline
        # (pipe00 creates the entry on ingest). Defensive fallback only.
        logging.warning(f"DB track missing from ledger, seeding 'unknown': {nk}")
        src    = "unknown"
        dur_ms = int(row[2] * 1000)        if row and row[2] else None
        size_b = int(row[3] * 1024 * 1024) if row and row[3] else None   # DB stores size in MB
        ledger[nk] = _seed_entry(path_str,
                                 row[0] if row else None,
                                 row[1] if row else None,
                                 src, dur_ms=dur_ms, size_bytes=size_b)
        new_entries += 1

_ts = datetime.now().strftime("%Y%m%d_%H%M%S")
_backup_dir = cfg.paths.backups
_backup_dir.mkdir(parents=True, exist_ok=True)
if LEDGER.exists():
    shutil.copy2(str(LEDGER), str(_backup_dir / f"sync_ledger_{_ts}.json"))
save_ledger(ledger)

print(f"  Ledger entries total:  {len(ledger)}")
print(f"  New entries seeded:    {new_entries}")
if skipped_missing:
    print(f"  Skipped (DB row has no file on disk): {skipped_missing}")


# ══════════════════════════════════════════════════════════════════════════════
# Stage 3.5: Tag enrichment (MP3 only)
# ══════════════════════════════════════════════════════════════════════════════
"""
For each .mp3 in NEW_AUDIO:
  - artist / title: write from Spotify ledger if the file has no embedded tags
  - genre: write MAEST top genre (strip leading "Foo - " category prefix)
Leaves .flac, .wav and all other formats untouched.
"""

print("\n── Stage 3.5: Tag enrichment (MP3 only) ──")

def _enrich_mp3_tags(path: Path, artist: str | None, title: str | None, genre: str | None):
    try:
        try:
            tags = EasyID3(path)
        except ID3NoHeaderError:
            EasyID3().save(path)
            tags = EasyID3(path)
        if artist:
            tags["artist"] = [artist]
        if title:
            tags["title"] = [title]
        if genre:
            tags["genre"] = [genre]
        tags.save(v2_version=3)   # ID3v2.3 — RB expects this over v2.4
    except Exception as e:
        logging.warning(f"Tag enrichment failed for {path.name}: {e}")

_tag_updated = 0
_tag_skipped = 0

for _ap in sorted(NEW_AUDIO.iterdir()):
    if not _ap.is_file() or _ap.suffix.lower() != ".mp3":
        continue

    _path_str = str(_ap)
    _nk       = _norm(_path_str)

    # Genre from DB — strip leading category ("Electronic - House" → "House")
    _row      = conn_new.execute("SELECT genre FROM tracks WHERE path=?", (_path_str,)).fetchone()
    _db_genre = _row[0] if _row else None
    _genre    = _db_genre.split(" - ", 1)[-1] if _db_genre and " - " in _db_genre else _db_genre

    # Spotify artist/title from ledger (only write if file tags are absent)
    _le       = ledger.get(_nk, {})
    _sp_artist = _le.get("artist") or None
    _sp_title  = _le.get("title")  or None

    # Read current embedded tags
    _write_artist = _write_title = None
    _write_genre  = _genre
    try:
        _existing = EasyID3(_ap)
        if _sp_artist and not (", ".join(_existing.get("artist", [])) or None):
            _write_artist = _sp_artist
        if _sp_title and not (" ".join(_existing.get("title", [])) or None):
            _write_title = _sp_title
        # Genre already in the file? Don't rewrite the tags (and the file's mtime)
        # on every run -- this used to touch all ~500 mp3s each time.
        if _genre and _existing.get("genre", []) == [_genre]:
            _write_genre = None
    except ID3NoHeaderError:
        _write_artist = _sp_artist
        _write_title  = _sp_title

    if _write_artist or _write_title or _write_genre:
        _enrich_mp3_tags(_ap, _write_artist, _write_title, _write_genre)
        _tag_updated += 1
    else:
        _tag_skipped += 1

print(f"  MP3s enriched: {_tag_updated}")
print(f"  Skipped:       {_tag_skipped}")


# ── Stats summary ─────────────────────────────────────────────────────────────
print("\n── DB Stats ──")

total     = conn_new.execute("SELECT COUNT(*) FROM tracks").fetchone()[0]
has_embed = conn_new.execute(
    "SELECT COUNT(*) FROM track_metadata WHERE embeddings IS NOT NULL"
).fetchone()[0]
has_bpm   = conn_new.execute("SELECT COUNT(*) FROM tracks WHERE bpm IS NOT NULL").fetchone()[0]
has_key   = conn_new.execute("SELECT COUNT(*) FROM tracks WHERE key IS NOT NULL").fetchone()[0]
has_genre = conn_new.execute("SELECT COUNT(*) FROM tracks WHERE genre IS NOT NULL").fetchone()[0]
on_disk   = sum(1 for r in conn_new.execute("SELECT path FROM tracks").fetchall()
                if to_path(r[0]).exists())

print(f"  Total registered:   {total}")
print(f"  Files on disk:      {on_disk}")
print(f"  Missing from disk:  {total - on_disk}")
print(f"  Has embeddings:     {has_embed}")
print(f"  Has BPM:            {has_bpm}")
print(f"  Has key:            {has_key}")
print(f"  Has genre:          {has_genre}")

conn_new.close()

from collections import Counter

with open(LEDGER, encoding="utf-8") as f:
    ledger = json.load(f)

print('═══ LEDGER ═══')
print(f'Total entries:        {len(ledger)}')
fields = ['artist','title','duration_ms','source','_spotify_id','spotify_playlists','spot','path']
for field in fields:
    filled = sum(1 for v in ledger.values() if v.get(field))
    print(f'  {field:<22} {filled:>4}/{len(ledger)}')
sources = Counter(v.get('source') for v in ledger.values())
print(f'\nSources: {dict(sources)}')
missing_disk = [k for k,v in ledger.items() if v.get('path') and not to_path(v['path']).exists()]
print(f'Ledger paths missing from disk: {len(missing_disk)}')

conn = sqlite3.connect(NEW_DB)
print('\n═══ DATABASE ═══')
total     = conn.execute('SELECT COUNT(*) FROM tracks').fetchone()[0]
has_bpm   = conn.execute('SELECT COUNT(*) FROM tracks WHERE bpm IS NOT NULL').fetchone()[0]
has_key   = conn.execute('SELECT COUNT(*) FROM tracks WHERE key IS NOT NULL').fetchone()[0]
has_genre = conn.execute('SELECT COUNT(*) FROM tracks WHERE genre IS NOT NULL').fetchone()[0]
has_embed = conn.execute('SELECT COUNT(*) FROM track_metadata WHERE embeddings IS NOT NULL').fetchone()[0]
no_meta   = conn.execute('''SELECT COUNT(*) FROM tracks t
                            LEFT JOIN track_metadata tm ON t.path = tm.track_path
                            WHERE tm.track_path IS NULL''').fetchone()[0]
on_disk   = sum(1 for r in conn.execute('SELECT path FROM tracks').fetchall()
                if to_path(r[0]).exists())

print(f'Total registered:     {total}')
print(f'Files on disk:        {on_disk}')
print(f'Missing from disk:    {total - on_disk}')
print(f'Has BPM:              {has_bpm}')
print(f'Has key:              {has_key}')
print(f'Has genre:            {has_genre}')
print(f'Has embeddings:       {has_embed}')
print(f'No metadata at all:   {no_meta}')
result = conn.execute('PRAGMA integrity_check').fetchone()[0]
print(f'DB integrity:         {result}')

print('\n═══ CROSS-CHECK ═══')
db_keys     = {_norm(r[0]) for r in conn.execute('SELECT path FROM tracks').fetchall()}
ledger_keys = {_norm(v['path']) for v in ledger.values() if v.get('path')}
in_db_not_ledger = db_keys - ledger_keys
in_ledger_not_db = ledger_keys - db_keys
print(f'In DB but not ledger: {len(in_db_not_ledger)}')
print(f'In ledger but not DB: {len(in_ledger_not_db)}')
for k in list(in_ledger_not_db)[:5]: print(f'  {Path(k).name}')
for k in list(in_db_not_ledger)[:5]: print(f'  {Path(k).name}')
conn.close()

print("\n✓ Pipeline 01 complete.")
print("  Next: Cluster & Generate Playlists.")

