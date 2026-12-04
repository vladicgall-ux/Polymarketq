"""Initialize the mounted SQLite directory, then run the bot without root."""
from contextlib import ExitStack
import os
from pathlib import Path
import stat
import sys

MOUNT = Path("/app/data")
DB_NAME = "gallyam.sqlite3"
UID = GID = 10001
SUFFIXES = ("", "-journal", "-wal", "-shm")


def prepare_mounted_db(mount, db_name, uid, gid):
    if Path(db_name).name != db_name or db_name in ("", ".", ".."):
        raise ValueError("Invalid SQLite file name")
    with ExitStack() as stack:
        directory = os.open(mount, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
        stack.callback(os.close, directory)
        handles = [(directory, os.fstat(directory), stat.S_IRWXU)]
        for suffix in SUFFIXES:
            name = db_name + suffix
            try:
                # Reject special files before opening; verify the descriptor again for races.
                entry = os.stat(name, dir_fd=directory, follow_symlinks=False)
            except FileNotFoundError:
                continue
            if not stat.S_ISREG(entry.st_mode) or entry.st_nlink != 1:
                raise ValueError(f"{name}: ожидается обычный SQLite-файл без ссылок")
            fd = os.open(name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=directory)
            stack.callback(os.close, fd)
            metadata = os.fstat(fd)
            if not stat.S_ISREG(metadata.st_mode) or metadata.st_nlink != 1:
                raise ValueError(f"{name}: ожидается обычный SQLite-файл без ссылок")
            handles.append((fd, metadata, stat.S_IRUSR | stat.S_IWUSR))
        for fd, metadata, required in handles:
            if (metadata.st_uid, metadata.st_gid) != (uid, gid):
                os.fchown(fd, uid, gid)
            mode = stat.S_IMODE(metadata.st_mode) & 0o777
            if mode != stat.S_IMODE(metadata.st_mode) or (mode & required) != required:
                os.fchmod(fd, mode | required)


def configured_path():
    value = os.getenv("DB_PATH", "").strip()
    if not value or value == "data/gallyam.sqlite3":
        value = str(Path(os.getenv("DATA_DIR", "").strip() or MOUNT) / DB_NAME)
    return Path(os.path.abspath(value))


def run():
    path = configured_path()
    try:
        if os.geteuid() == 0:
            # Touch only the managed volume and the configured, direct SQLite filename.
            if path.parent == MOUNT:
                prepare_mounted_db(MOUNT, path.name, UID, GID)
            os.setgroups([])
            os.setgid(GID)
            os.setuid(UID)
        if os.geteuid() == 0:
            raise PermissionError("Не удалось сбросить root-права")
        if path.parent == MOUNT and (not os.access(MOUNT, os.W_OK | os.X_OK)
                                     or (path.exists() and not os.access(path, os.R_OK | os.W_OK))):
            raise PermissionError(f"Нет прав чтения/записи для UID {os.geteuid()}")
    except (OSError, ValueError) as exc:
        print(f"SQLite: не удалось подготовить {path}: {exc}. "
              "Проверьте, что Bothost смонтировал /app/data для записи.", file=sys.stderr, flush=True)
        return 1
    os.execv(sys.executable, [sys.executable, "-m", "app.main"])
    return 1  # exec does not return on success


if __name__ == "__main__":
    sys.exit(run())
