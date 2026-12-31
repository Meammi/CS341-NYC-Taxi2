"""Build the Lambda archive from an explicit allowlist, including Linux wheels."""
from pathlib import Path
import subprocess
import tempfile
import zipfile

root = Path(__file__).resolve().parents[1]
with tempfile.TemporaryDirectory() as work:
    subprocess.run(["uv", "pip", "install", "--target", work, "--only-binary", ":all:",
                    "--python-version", "3.12", "--python-platform", "x86_64-manylinux_2_28",
                    "pyarrow==20.0.0", "numpy==2.2.6"], check=True)
    with zipfile.ZipFile(root / "infra/package.zip", "w", zipfile.ZIP_DEFLATED) as z:
        for path in Path(work).rglob("*"):
            rel = path.relative_to(work)
            if (path.is_file() and rel.parts[0].startswith(("numpy", "pyarrow"))
                    and not {"tests", "__pycache__"}.intersection(rel.parts)):
                z.write(path, rel.as_posix())
        for name in ["batch.py", "rules.py", "pipeline.py"]:
            z.write(root / "src" / name, name)
        if sum(f.file_size for f in z.infolist()) >= 250 * 1024**2:
            raise ValueError("Lambda package too large")
