"""Linux-only, unprivileged conversion process. Fail closed if isolation is unavailable."""
import ctypes
import errno
import os
from pathlib import Path
import resource
import socket
import struct
import sys

import seccomp


def restrict_files(work):
    # Linux Landlock V1 filesystem rights, plus REFER and TRUNCATE when supported.
    # The Docker image targets Linux amd64 and arm64, which share these syscall numbers.
    if os.uname().machine not in {"x86_64", "aarch64"}:
        raise RuntimeError("Unsupported architecture")
    libc = ctypes.CDLL(None, use_errno=True)

    def check(value):
        if value < 0:
            raise OSError(ctypes.get_errno(), "Cannot restrict document conversion")
        return value

    check(libc.prctl(38, 1, 0, 0, 0))  # PR_SET_NO_NEW_PRIVS
    create, add, restrict = 444, 445, 446
    abi = check(libc.syscall(create, 0, 0, 1))
    rights = (1 << (15 if abi >= 3 else 14 if abi >= 2 else 13)) - 1
    rules = check(libc.syscall(create, struct.pack("Q", rights), 8, 0))
    execute, write, read, listing = 1, 2, 4, 8

    def allow(path, mask):
        if not os.path.exists(path):
            return
        fd = os.open(path, os.O_PATH | os.O_CLOEXEC)
        try:
            check(libc.syscall(add, rules, 1, struct.pack("Qi", mask, fd), 0))
        finally:
            os.close(fd)

    for path in ("/usr/bin", "/usr/lib", "/usr/lib64", "/lib64"):
        allow(path, execute | read | listing)
    for path in ("/usr/share", "/etc/fonts", "/etc/libreoffice", "/var/cache/fontconfig"):
        allow(path, read | listing)
    for path in ("/etc/ld.so.cache", "/etc/localtime", "/etc/passwd", "/dev/urandom", "/proc/meminfo"):
        allow(path, read)
    allow("/dev/null", read | write)
    allow("/tmp", (1 << 9) | (1 << 5))  # SingleOfficeIPC socket creation and unlink in sticky /tmp
    allow(work, rights & ~execute)
    check(libc.syscall(restrict, rules, 0))
    os.close(rules)


def run():
    work = Path.cwd()
    if not os.getuid() or not work.name.startswith("office-"):
        raise RuntimeError("Expected an isolated working directory")
    for limit, maximum in ((resource.RLIMIT_AS, 1400 * 1024**2), (resource.RLIMIT_FSIZE, 32 * 1024**2),
                           (resource.RLIMIT_CPU, 14), (resource.RLIMIT_NOFILE, 256),
                           (resource.RLIMIT_NPROC, 64), (resource.RLIMIT_CORE, 0)):
        resource.setrlimit(limit, (maximum, maximum))
    restrict_files(work)
    policy = seccomp.SyscallFilter(defaction=seccomp.ALLOW)
    deny = seccomp.ERRNO(errno.EPERM)
    policy.add_rule(deny, "socket", seccomp.Arg(0, seccomp.NE, socket.AF_UNIX))
    for call in ("connect", "ptrace", "process_vm_readv", "process_vm_writev", "setsid", "setpgid"):
        policy.add_rule(deny, call)
    policy.load()
    profile = work / "profile"
    user = profile / "user"
    user.mkdir(parents=True)
    (user / "registrymodifications.xcu").write_text(
        '<oor:items xmlns:oor="http://openoffice.org/2001/registry">'
        '<item oor:path="/org.openoffice.Office.Common/Security/Scripting">'
        '<prop oor:name="MacroSecurityLevel" oor:op="fuse"><value>3</value></prop>'
        '<prop oor:name="DisableMacrosExecution" oor:op="fuse"><value>true</value></prop>'
        '</item></oor:items>', encoding="utf-8")
    os.execv("/usr/bin/soffice", ["soffice", "-env:UserInstallation=" + profile.as_uri(),
                                 "--headless", "--nologo", "--norestore", "--nodefault", "--nolockcheck",
                                 "--convert-to", "pdf", "--outdir", str(work), sys.argv[1]])


if __name__ == "__main__":
    run()
