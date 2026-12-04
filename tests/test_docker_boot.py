import os
import stat
from unittest.mock import patch

import pytest

import docker_boot


def test_prepares_existing_db_and_journal_without_replacing_contents(tmp_path):
    mount = tmp_path / "mount"
    mount.mkdir(mode=0o500)
    for name in ("gallyam.sqlite3", "gallyam.sqlite3-wal", "keep.txt"):
        item = mount / name
        mount.chmod(0o700)
        item.write_text(name)
        item.chmod(0o400)
    mount.chmod(0o500)
    docker_boot.prepare_mounted_db(mount, "gallyam.sqlite3", os.getuid(), os.getgid())
    assert stat.S_IMODE(mount.stat().st_mode) == 0o700
    for name in ("gallyam.sqlite3", "gallyam.sqlite3-wal"):
        assert (mount / name).read_text() == name
        assert stat.S_IMODE((mount / name).stat().st_mode) == 0o600
    assert stat.S_IMODE((mount / "keep.txt").stat().st_mode) == 0o400
    assert not (mount / "gallyam.sqlite3-shm").exists()


@pytest.mark.parametrize("kind", ["symlink", "hardlink"])
def test_does_not_change_permissions_via_file_links(tmp_path, kind):
    mount = tmp_path / "mount"
    mount.mkdir()
    target = tmp_path / "unrelated"
    target.write_text("unchanged")
    link = mount / "gallyam.sqlite3"
    if kind == "symlink":
        link.symlink_to(target)
    else:
        os.link(target, link)
    with pytest.raises(ValueError, match="без ссылок"):
        docker_boot.prepare_mounted_db(mount, link.name, os.getuid(), os.getgid())
    assert target.read_text() == "unchanged"


def test_boot_drops_root_before_launch(monkeypatch):
    monkeypatch.setenv("DATA_DIR", "/app/data")
    monkeypatch.delenv("DB_PATH", raising=False)
    uid = iter([0, 10001])
    monkeypatch.setattr(os, "geteuid", lambda: next(uid))
    with patch.object(docker_boot, "prepare_mounted_db") as prep, patch.object(os, "access", return_value=True), \
         patch.object(os, "setgroups") as group, patch.object(os, "setgid") as gid, \
         patch.object(os, "setuid") as drop, patch.object(os, "execv") as start:
        docker_boot.run()
    prep.assert_called_once_with(docker_boot.MOUNT, "gallyam.sqlite3", 10001, 10001)
    group.assert_called_once_with([])
    gid.assert_called_once_with(10001)
    drop.assert_called_once_with(10001)
    start.assert_called_once()
