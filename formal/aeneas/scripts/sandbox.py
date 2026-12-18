"""Isolated checkouts for extraction and proof-maintenance experiments."""

from contextlib import contextmanager
from pathlib import Path
import shutil
import subprocess
import tempfile

from extract import HERE, ROOT


@contextmanager
def experiment_checkout(configuration, prefix="aeneas-experiment-", keep=False):
    """Overlay the pinned inputs and local experiment, without touching the user's checkout."""
    (HERE / ".lake/packages").mkdir(parents=True, exist_ok=True)
    parent = Path.home() / ".worktrees/delta-kernel-rs"
    parent.mkdir(parents=True, exist_ok=True)
    temporary = Path(tempfile.mkdtemp(prefix=prefix, dir=parent))
    checkout = temporary / "checkout"
    subprocess.run(["git", "worktree", "add", "--detach", str(checkout), "HEAD"],
                   cwd=ROOT, check=True, capture_output=True)
    try:
        changed = subprocess.check_output(
            ["git", "diff", "HEAD", "--no-renames", "--name-only", "-z"], cwd=ROOT
        ).decode().split("\0")
        for relative in sorted(set(filter(None, changed)) | set(configuration[0]["source_sha256"])):
            source = ROOT / relative
            target = checkout / relative
            if source.is_file():
                target.parent.mkdir(parents=True, exist_ok=True)
                shutil.copy2(source, target)
            elif target.exists():
                target.unlink()
        local = checkout / "formal/aeneas"
        shutil.copytree(HERE, local, dirs_exist_ok=True,
                        ignore=shutil.ignore_patterns("build", ".lake", "toolchain", "__pycache__"))
        (local / "toolchain").mkdir(exist_ok=True)
        (local / "toolchain/aeneas").symlink_to((HERE / "toolchain/aeneas").resolve())
        (local / ".lake").mkdir(exist_ok=True)
        (local / ".lake/packages").symlink_to((HERE / ".lake/packages").resolve())
        yield checkout, local
    finally:
        if keep:
            print("Retained experiment checkout: " + str(checkout), flush=True)
        else:
            subprocess.run(["git", "worktree", "remove", "--force", str(checkout)],
                           cwd=ROOT, check=True, capture_output=True)
            shutil.rmtree(temporary)
