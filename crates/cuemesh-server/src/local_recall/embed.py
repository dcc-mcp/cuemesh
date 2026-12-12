"""Pinned, offline E5 encoder and one-request-per-line stdio worker."""

import argparse
import hashlib
import json
import os
from pathlib import Path
import sys
from typing import BinaryIO

# Set before loading native libraries in this process. No persistent settings.
for _var in ("OMP_NUM_THREADS", "OPENBLAS_NUM_THREADS", "MKL_NUM_THREADS", "RAYON_NUM_THREADS"):
    os.environ[_var] = "1"
os.environ["TOKENIZERS_PARALLELISM"] = "false"

import numpy as np
import onnxruntime as ort
from tokenizers import Tokenizer

REVISION = "761b726dd34fb83930e26aab4e9ac3899aa1fa78"
ASSETS = {
    "tokenizer.json": (17_082_730, "0b44a9d7b51c3c62626640cda0e2c2f70fdacdc25bbbd68038369d14ebdf4c39"),
    "onnx/model_quantized.onnx": (118_308_185, "f80102d3f2a1229f387d3c81909990d8945513e347b0eab049f7de3c6f98c193"),
}
DIM = 384
MAX_TOKENS = 512
MAX_TEXTS = 64
MAX_CHARS = 16_384
MAX_LINE = 1 << 20


def verified_bytes(root: Path, name: str) -> bytes:
    size, digest = ASSETS[name]
    path = root / name
    if path.stat().st_size != size:
        raise ValueError("asset size mismatch")
    data = path.read_bytes()
    if hashlib.sha256(data).hexdigest() != digest:
        raise ValueError("asset digest mismatch")
    return data


class Encoder:
    """Masked mean followed by L2 normalization. Each text is its own int8 batch."""

    def __init__(self, model_dir: Path):
        ort.disable_telemetry_events()
        self.tokenizer = Tokenizer.from_buffer(verified_bytes(model_dir, "tokenizer.json"))
        self.tokenizer.enable_truncation(max_length=MAX_TOKENS, direction="right")
        options = ort.SessionOptions()
        options.execution_mode = ort.ExecutionMode.ORT_SEQUENTIAL
        options.intra_op_num_threads = 2
        options.inter_op_num_threads = 1
        options.log_severity_level = 4
        options.add_session_config_entry("session.intra_op.allow_spinning", "0")
        self.session = ort.InferenceSession(
            verified_bytes(model_dir, "onnx/model_quantized.onnx"),
            sess_options=options,
            providers=["CPUExecutionProvider"],
        )
        if self.session.get_providers() != ["CPUExecutionProvider"]:
            raise RuntimeError("unexpected execution provider")

    def _one(self, text: str) -> np.ndarray:
        tokens = self.tokenizer.encode(text)
        mask = np.asarray([tokens.attention_mask], dtype=np.int64)
        inputs = {
            "input_ids": np.asarray([tokens.ids], dtype=np.int64),
            "token_type_ids": np.asarray([tokens.type_ids], dtype=np.int64),
            "attention_mask": mask,
        }
        hidden, = self.session.run(["last_hidden_state"], inputs)
        vector = hidden[0, mask[0] != 0].mean(axis=0, dtype=np.float32)
        norm = np.linalg.norm(vector)
        if vector.shape != (DIM,) or not np.isfinite(norm) or norm <= 0:
            raise RuntimeError("invalid model output")
        return vector / norm

    def encode(self, mode: str, texts: list[str]) -> np.ndarray:
        if mode not in ("query", "passage") or not isinstance(texts, list) or len(texts) > MAX_TEXTS:
            raise ValueError("invalid request")
        for text in texts:
            if not isinstance(text, str) or len(text) > MAX_CHARS or not text.strip():
                raise ValueError("invalid text")
            text.encode("utf-8")  # Reject unpaired JSON surrogates before native tokenization.
        if not texts:
            return np.empty((0, DIM), dtype=np.float32)
        # Dynamic quantization can otherwise depend on the other items in a request.
        return np.stack([self._one(f"{mode}: {text}") for text in texts])


def respond(encoder: Encoder, line: bytes) -> dict:
    try:
        request = json.loads(line.decode("utf-8"))
        if not isinstance(request, dict) or request.keys() != {"mode", "texts"}:
            raise ValueError("invalid request")
        return {"vectors": encoder.encode(request["mode"], request["texts"]).tolist()}
    except (ValueError, RecursionError):
        return {"error": "invalid_request"}
    except Exception:
        # Native diagnostics and exception strings may include user input.
        return {"error": "inference_failed"}


def serve(encoder: Encoder, source: BinaryIO, sink: BinaryIO) -> None:
    while line := source.readline(MAX_LINE + 1):
        if len(line) > MAX_LINE:
            while line and not line.endswith(b"\n"):
                line = source.readline(MAX_LINE + 1)
            response = {"error": "line_too_long"}
        else:
            response = respond(encoder, line)
        sink.write(json.dumps(response, separators=(",", ":"), allow_nan=False).encode("ascii") + b"\n")
        sink.flush()


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--model-dir", required=True, type=Path)
    parser.add_argument("--stdio", required=True, action="store_true")
    args = parser.parse_args()
    try:
        encoder = Encoder(args.model_dir)
    except Exception:
        print("Cannot initialize pinned CPU encoder. Check local files and dependencies.", file=sys.stderr)
        return 1
    try:
        serve(encoder, sys.stdin.buffer, sys.stdout.buffer)
    except BrokenPipeError:
        return 0
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
