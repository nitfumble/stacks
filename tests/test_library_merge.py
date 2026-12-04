"""library_merge.py: ledger merge, the upgrade stage's files, folder guards, STACKS'
own downloads and the import cache. Pure parts only.
    python tests/test_library_merge.py
"""
import json
import sys
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

import library_merge as lm  # noqa: E402


def test_merge_takes_spotify_identity_and_unions_lists():
    keep = {"artist": "raxon", "title": "flow motion", "source": "manual", "spotify_playlists": ["A"],
            "flag": "needs_review"}
    lose = {"artist": "Raxon", "title": "Flow Motion", "_spotify_id": "01b", "spot": ["Flag - Favorite"],
            "spotify_playlists": ["B", "A"]}
    m = lm.merge_entry(keep, lose, "/x/Raxon - Flow Motion.mp3")
    assert m["_spotify_id"] == "01b" and m["spot"] == ["Flag - Favorite"]
    assert (m["artist"], m["title"]) == ("Raxon", "Flow Motion")
    assert m["spotify_playlists"] == ["A", "B"] and "flag" not in m
    assert m["merged_from"] == ["/x/Raxon - Flow Motion.mp3"]


def test_upgrade_stage_files():
    with tempfile.TemporaryDirectory() as t:
        Path(t, "slsk_blacklist.json").write_text(json.dumps(
            [r"nuter77/E:\Genres\ATB\203-killer_(edit).mp3"]), encoding="utf-8")
        Path(t, "slsk_hold.json").write_text(json.dumps(
            {"Kaval - Grime Era": {"slsk_filename": "03-kaval-grime_era-tr.mp3"}}), encoding="utf-8")
        got = lm.upgrade_stage_files(t)
    assert got == {"203-killer_(edit).mp3": "rejected", "03-kaval-grime_era-tr.mp3": "hold"}, got


def test_in_folder_only_own_audio():
    root = "/mnt/e/Lib/audio"
    mine = {"path": "/mnt/e/Lib/audio/Carlita, Andre Zimmer - Raf.mp3"}
    other = {"path": "/mnt/e/Elsewhere/audio/Carlita, Andre Zimmer - Raf.mp3"}
    assert lm.in_folder(mine, "x", root)
    assert not lm.in_folder(other, "x", root)
    assert lm.in_folder({}, "e:/lib/audio/a - b.mp3", root)
    assert not lm.in_folder({"path": "/mnt/e/Lib/audio/sub/a.mp3"}, "x", root)


def test_holder_of_and_rekey():
    src = "/mnt/e/Lib/source/soulseek/01-Muziek/Carlita, Andre Zimmer - Raf (Original Mix).mp3"
    ledger = {"e:/lib/audio/raf.mp3": {"slsk_file": src}, "e:/lib/audio/other.mp3": {}}
    assert lm.holder_of(ledger, src) == "e:/lib/audio/raf.mp3"
    assert lm.holder_of(ledger, "E:\\Lib\\source\\soulseek\\01-Muziek\\"
                                "Carlita, Andre Zimmer - Raf (Original Mix).mp3") == "e:/lib/audio/raf.mp3"
    assert lm.holder_of(ledger, "/mnt/e/x/other.mp3") is None
    assert lm.rekey_ok(ledger, "e:/m/raf.mp3", "e:/lib/audio/new.mp3")
    assert lm.rekey_ok(ledger, "e:/lib/audio/raf.mp3", "e:/lib/audio/raf.mp3")
    assert not lm.rekey_ok(ledger, "e:/m/raf.mp3", "e:/lib/audio/raf.mp3")   # never overwrite


def test_record_downloads():
    with tempfile.TemporaryDirectory() as t:
        assert lm.stacks_downloads(t) == set()                      # no file yet: none
        lm.record_download(t, "E - F.MP3")
        lm.record_download(t, "a - b.flac")
        assert lm.stacks_downloads(t) == {"e - f.mp3", "a - b.flac"}


def test_import_cache_follows_the_target_audio():
    seen = {"key": "raf", "why": "same_audio", "fp": "OLD"}
    assert lm.cache_still_valid(seen, {"fingerprint": "OLD"})
    assert not lm.cache_still_valid(seen, {"fingerprint": "NEW"})
    assert not lm.cache_still_valid(seen, None)
    assert lm.cache_still_valid({"key": "x"}, {"fingerprint": "A"})   # no fp stored


if __name__ == "__main__":
    failed = 0
    for name, fn in sorted(globals().items()):
        if name.startswith("test_") and callable(fn):
            try:
                fn()
                print(f"  ok    {name}")
            except AssertionError as e:
                failed += 1
                print(f"  FAIL  {name}  {e}")
    print("\nFAILED" if failed else "\nall passed")
    sys.exit(1 if failed else 0)
