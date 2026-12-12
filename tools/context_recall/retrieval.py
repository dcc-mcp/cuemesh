"""Small-scope SQLite retrieval baselines for the synthetic benchmark."""

from collections import Counter
from pathlib import Path
import re
import sqlite3
import unicodedata

from corpus import Record, Scope
from embed import DIM, np

FTS = "fts5"
DENSE = "cosine"
HYBRID = "rrf_id"
METHODS = (FTS, DENSE, HYBRID)
DEPTH = 50
RRF_K = 60
CACHE_KIB = 8192
_WORDS = re.compile(r"[a-z0-9]+|[\u3400-\u9fff]+")
_IDENTIFIERS = re.compile(r"[a-z0-9]+(?:[._-][a-z0-9]+)*")


def normalize(text: str) -> str:
    return unicodedata.normalize("NFKC", text).casefold()


def identifiers(text: str) -> list[str]:
    # Keep whole shot/ticket/version tokens. A bare frame number is not an ID.
    words = _IDENTIFIERS.findall(normalize(text))
    return sorted({word for word in words if re.search("[0-9]", word)
                   and (re.search("[a-z]", word) or "." in word)})


def terms(text: str, *, query: bool = False) -> list[str]:
    result = []
    for word in _WORDS.findall(normalize(text)):
        if word.isascii():
            result.append(word)
            continue
        if not query or len(word) == 1:
            result.extend(word)
        result.extend(word[i:i + 2] for i in range(len(word) - 1))
    return result


def fuse(lexical: list[str], dense: list[str], exact: dict[str, int], depth: int = DEPTH) -> list[str]:
    scores = Counter()
    for ranking in (lexical, dense):
        for rank, ref in enumerate(ranking, 1):
            scores[ref] += 1 / (RRF_K + rank)
    candidates = scores.keys() | exact.keys()
    return sorted(candidates, key=lambda ref: (-exact.get(ref, 0), -scores[ref], ref))[:depth]


def connect(path: Path) -> sqlite3.Connection:
    db = sqlite3.connect(path)
    db.execute("PRAGMA journal_mode=DELETE")
    db.execute("PRAGMA synchronous=FULL")
    db.execute(f"PRAGMA cache_size=-{CACHE_KIB}")
    db.execute("PRAGMA temp_store=MEMORY")
    db.execute("PRAGMA threads=0")
    return db


def create(db: sqlite3.Connection, method: str) -> None:
    if method not in METHODS:
        raise ValueError("unknown method")
    db.executescript("""
        CREATE TABLE docs (
            seq INTEGER PRIMARY KEY, ref TEXT UNIQUE NOT NULL, kind TEXT NOT NULL,
            owner TEXT NOT NULL, client TEXT NOT NULL, context TEXT NOT NULL,
            instance TEXT NOT NULL, summary TEXT NOT NULL
        ) STRICT;
        CREATE INDEX scope ON docs(owner, client, context, instance);
    """)
    if method != DENSE:
        db.execute("CREATE VIRTUAL TABLE lexical USING fts5(terms, tokenize='unicode61', content='')")
    if method != FTS:
        db.execute(f"""CREATE TABLE vectors (
            seq INTEGER PRIMARY KEY, embedding BLOB NOT NULL CHECK(length(embedding)={DIM * 4})
        ) STRICT""")
    if method == HYBRID:
        db.execute("""CREATE TABLE ids (
            token TEXT NOT NULL, seq INTEGER NOT NULL, PRIMARY KEY(token, seq)
        ) WITHOUT ROWID""")


def insert(db: sqlite3.Connection, method: str, doc: Record, vector: np.ndarray | None) -> None:
    seq = db.execute(
        "INSERT INTO docs(ref,kind,owner,client,context,instance,summary) VALUES (?,?,?,?,?,?,?)",
        (doc.ref, doc.kind, doc.owner, doc.client, doc.context, doc.instance, doc.text),
    ).lastrowid
    if method != DENSE:
        db.execute("INSERT INTO lexical(rowid,terms) VALUES (?,?)", (seq, " ".join(terms(doc.text))))
    if method != FTS:
        if vector is None or vector.shape != (DIM,) or not np.isclose(np.linalg.norm(vector), 1.0):
            raise ValueError("expected one unit vector")
        db.execute("INSERT INTO vectors VALUES (?,?)", (seq, vector.astype("<f4", copy=False).tobytes()))
    if method == HYBRID:
        db.executemany("INSERT INTO ids VALUES (?,?)", [(token, seq) for token in identifiers(doc.text)])


class Search:
    """The caller supplies an already authorized scope. Results contain references only."""

    def __init__(self, db: sqlite3.Connection, scope: Scope, depth: int = DEPTH):
        self.db = db
        self.depth = depth
        self.args = (scope.owner, scope.client, scope.context, *scope.instances)
        if not all(self.args):
            raise ValueError("empty scope key")
        marks = ",".join("?" for _ in scope.instances) or "NULL"
        self.where = f"d.owner=? AND d.client=? AND d.context=? AND d.instance IN ({marks})"

    def lexical(self, query: str) -> list[str]:
        match = " OR ".join(f'"{t}"' for t in dict.fromkeys(terms(query, query=True)))
        if not match:
            return []
        rows = self.db.execute(f"""
            SELECT d.ref FROM lexical JOIN docs d ON d.seq=lexical.rowid
            WHERE {self.where} AND lexical MATCH ?
            ORDER BY bm25(lexical), d.ref LIMIT ?
        """, (*self.args, match, self.depth))
        return [ref for ref, in rows]

    def cosine(self, vector: np.ndarray) -> list[str]:
        # Include scoped SQLite reads and matrix assembly in every timed search.
        rows = self.db.execute(f"""
            SELECT d.ref,v.embedding FROM docs d JOIN vectors v ON v.seq=d.seq
            WHERE {self.where}
        """, self.args).fetchall()
        if not rows:
            return []
        refs, blobs = zip(*rows)
        matrix = np.frombuffer(b"".join(blobs), dtype="<f4").reshape(-1, DIM)
        # Sort scores and refs only. SQL ORDER BY would also sort 1536-byte blobs.
        order = np.lexsort((refs, -(matrix @ vector)))[:self.depth]
        return [refs[i] for i in order]

    def exact(self, query: str) -> dict[str, int]:
        keys = identifiers(query)
        if not keys:
            return {}
        marks = ",".join("?" for _ in keys)
        rows = self.db.execute(f"""
            SELECT d.ref, count(*) FROM ids JOIN docs d ON d.seq=ids.seq
            WHERE {self.where} AND ids.token IN ({marks}) GROUP BY d.ref
        """, (*self.args, *keys))
        return dict(rows)

    def rank(self, method: str, query: str, vector: np.ndarray | None = None) -> list[str]:
        if method == FTS:
            return self.lexical(query)
        if vector is None:
            raise ValueError("missing query vector")
        if method == DENSE:
            return self.cosine(vector)
        if method == HYBRID:
            return fuse(self.lexical(query), self.cosine(vector), self.exact(query), self.depth)
        raise ValueError("unknown method")
