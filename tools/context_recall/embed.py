"""Use the exact offline encoder embedded in the CueMesh server binary."""

from importlib.util import module_from_spec, spec_from_file_location
from pathlib import Path

_PATH = Path(__file__).resolve().parents[2] / "crates/cuemesh-server/src/local_recall/embed.py"
_spec = spec_from_file_location("cuemesh_local_encoder", _PATH)
_worker = module_from_spec(_spec)
_spec.loader.exec_module(_worker)

ASSETS, DIM, REVISION = _worker.ASSETS, _worker.DIM, _worker.REVISION
MAX_CHARS, MAX_TOKENS = _worker.MAX_CHARS, _worker.MAX_TOKENS
MAX_LINE, MAX_TEXTS = _worker.MAX_LINE, _worker.MAX_TEXTS
Encoder, verified_bytes = _worker.Encoder, _worker.verified_bytes
serve, respond = _worker.serve, _worker.respond
np, ort = _worker.np, _worker.ort

if __name__ == "__main__":
    raise SystemExit(_worker.main())
