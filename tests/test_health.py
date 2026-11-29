"""Mount probes of the preflights (pipelines/commons/health.py): an unmounted disk must never look healthy."""
from __future__ import annotations

from pathlib import Path

from pipelines.commons import health

FSTAB = """\
# /etc/fstab
UUID=abc /               ext4  defaults 0 1
UUID=def /mnt/datalake   ext4  defaults,nofail 0 2  # datalake
UUID=EEC /mnt/hdd1tb     ntfs3 rw,nofail 0 0
/swap.img none swap sw 0 0
"""


def write_fstab(tmp_path: Path) -> Path:
    p = tmp_path / "fstab"
    p.write_text(FSTAB)
    return p


def test_fstab_mountpoint_picks_the_deepest_declared_mount(tmp_path):
    fstab = write_fstab(tmp_path)
    assert health.fstab_mountpoint(Path("/mnt/hdd1tb/lambda-dump/landing"), fstab) == "/mnt/hdd1tb"
    assert health.fstab_mountpoint(Path("/mnt/datalake"), fstab) == "/mnt/datalake"
    assert health.fstab_mountpoint(Path("/srv/scratch"), fstab) is None          # "/" never counts
    assert health.fstab_mountpoint(Path("/mnt/hdd1tbx/a"), fstab) is None        # prefix of a name is not a parent
    assert health.fstab_mountpoint(Path("/x"), tmp_path / "missing") is None


def test_mount_unit_matches_systemd_escaping():
    assert health.mount_unit("/mnt/hdd1tb") == "mnt-hdd1tb.mount"
    assert health.mount_unit("/mnt/lambda-dump") == "mnt-lambda\\x2ddump.mount"


def test_unmounted_disk_fails_with_a_hint(monkeypatch):
    # the declared disk is absent: the path falls through to /
    monkeypatch.setattr(health, "fstab_mountpoint", lambda p: "/mnt/not-mounted-disk")
    d = health.mount_probe(Path("/mnt/not-mounted-disk/landing"))
    assert d["_ok"] is False and d["mountpoint"] == "/" and d["expected_mount"] == "/mnt/not-mounted-disk"
    assert "mnt-not\\x2dmounted\\x2ddisk.mount" in d["hint"]


def test_path_on_its_declared_mount_is_ok(monkeypatch):
    monkeypatch.setattr(health, "fstab_mountpoint", lambda p: "/")    # "/" stands in for a mounted disk here
    d = health.mount_probe(Path("/"))
    assert d["_ok"] is True and "hint" not in d


def test_free_probe_reports_the_filesystem_it_measured(tmp_path):
    d = health.free_probe(tmp_path / "does" / "not" / "exist", 0)
    assert d["_ok"] is True and d["mountpoint"].startswith("/")
