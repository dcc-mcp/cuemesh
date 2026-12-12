"""Scoped text-first retrieval. The caller supplies a lazy query encoder."""

from collections.abc import Callable
import sqlite3

from corpus import Scope
from embed import np
from retrieval import DENSE, HYBRID, Search, fuse, identifiers, terms

ON_DEMAND = "on_demand"
ON_DEMAND_RRF = "on_demand_rrf"
FALLBACKS = {ON_DEMAND: DENSE, ON_DEMAND_RRF: HYBRID}


def strong_text(query: str, summaries: list[str]) -> bool:
    """A BM25 leader must cover enough terms and beat every other top-five hit."""
    wanted = {t for t in terms(query, query=True) if len(t) >= 2}
    if not wanted or not summaries:
        return False
    coverage = [len(wanted.intersection(terms(text))) for text in summaries]
    first = coverage[0]
    return (first >= min(2, len(wanted)) and 2 * first >= len(wanted)
            and first > max(coverage[1:], default=0))


class OnDemandSearch(Search):
    """Use the hybrid database. No query labels, embeddings or worker at construction."""

    def __init__(self, db: sqlite3.Connection, scope: Scope):
        super().__init__(db, scope)
        self.has_grants = bool(scope.instances)

    def _summaries(self, refs: list[str]) -> list[str]:
        if not refs:
            return []
        marks = ",".join("?" for _ in refs)
        rows = self.db.execute(f"""
            SELECT d.ref, d.summary FROM docs d
            WHERE {self.where} AND d.ref IN ({marks})
        """, (*self.args, *refs))
        texts = dict(rows)
        return [texts[ref] for ref in refs]

    def recall(self, query: str, encode: Callable[[str], np.ndarray],
               *, fallback: str = DENSE) -> tuple[str, list[str]]:
        if fallback not in (DENSE, HYBRID):
            raise ValueError("unknown fallback")
        if not self.has_grants or not query.strip():
            return "empty", []

        # A literal record reference is only useful after all four scope checks.
        direct = self.db.execute(
            f"SELECT d.ref FROM docs d WHERE {self.where} AND d.ref=?",
            (*self.args, query.strip()),
        ).fetchone()
        if direct:
            return "reference", [direct[0]]

        keys = identifiers(query)
        exact = self.exact(query) if keys else {}
        full = [ref for ref, count in exact.items() if count == len(keys)]
        lexical = self.lexical(query)
        if len(full) == 1:
            # Pin the unique complete ID match, then fill from text only.
            return "id", fuse(lexical, [], exact, self.depth)
        if not keys and strong_text(query, self._summaries(lexical[:5])):
            return "text", lexical

        # Ambiguous/partial IDs cannot suppress semantic search. Both fallback
        # experiments use the same gate and keep the original exact-ID priority.
        dense = self.cosine(encode(query))
        if fallback == HYBRID:
            return "semantic", fuse(lexical, dense, exact, self.depth)
        return "semantic", fuse([], dense, exact, self.depth) if exact else dense
