"""Produce a temporary, paginated preview without sending course material to a third party."""
import os
from pathlib import Path
import signal
import stat
import subprocess
import sys
import tempfile
from threading import BoundedSemaphore

_SLOT = BoundedSemaphore(1)
_LIMIT = 24 * 1024 * 1024
_WORKER = Path(__file__).with_name("office_worker.py").resolve()


def office_pdf(name: str, body: bytes) -> bytes | None:
    ext = Path(name).suffix.lower()
    if ext not in {".pptx", ".docx", ".ppt", ".doc", ".odp", ".odt"} or not 0 < len(body) <= _LIMIT:
        return None
    if not body.startswith((b"PK\x03\x04", b"\xd0\xcf\x11\xe0\xa1\xb1\x1a\xe1")):
        return None
    if sys.platform != "linux" or not Path("/usr/bin/soffice").is_file() or not _SLOT.acquire(timeout=2):
        return None
    try:
        import pwd
        account = pwd.getpwnam("e3preview")
        with tempfile.TemporaryDirectory(prefix="office-") as folder:
            work = Path(folder)
            source = work / ("source" + ext)
            source.write_bytes(body)
            os.chown(source, account.pw_uid, account.pw_gid)
            os.chown(work, account.pw_uid, account.pw_gid)
            env = {"PATH": "/usr/bin:/bin", "HOME": folder, "TMPDIR": folder,
                   "LANG": "C.UTF-8", "SAL_USE_VCLPLUGIN": "svp"}
            with subprocess.Popen(
                ["/usr/bin/python3", "-I", str(_WORKER), source.name], cwd=work, env=env,
                user=account.pw_uid, group=account.pw_gid, extra_groups=[], start_new_session=True,
                stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
            ) as proc:
                try:
                    if proc.wait(timeout=18):
                        return None
                finally:
                    if proc.returncode is None:
                        os.killpg(proc.pid, signal.SIGKILL)
            result = work / "source.pdf"
            info = result.lstat()
            if not stat.S_ISREG(info.st_mode) or not 0 < info.st_size <= _LIMIT:
                return None
            with open(result, "rb", opener=lambda path, flags: os.open(path, flags | os.O_NOFOLLOW)) as output:
                data = output.read(_LIMIT + 1)
            return data if data.startswith(b"%PDF-") and len(data) <= _LIMIT else None
    except (OSError, KeyError, subprocess.SubprocessError):
        return None
    finally:
        _SLOT.release()
