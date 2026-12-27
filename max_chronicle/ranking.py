"""One scale of relevance for everything recall returns.

An event and a note are judged the same way, so they can stand in one list:
closeness of meaning (cosine, 0 to 1) plus what share of the query's words the
record holds, rare words counting for more, plus a little for how much it dwells
on them (BM25). The sum is comparable between records, queries and surfaces,
which ranks (RRF) are not: it also says whether the best hit is a strong one.

The weights were chosen on 54 golden questions and 56 real searches of agents;
between 0.2 and 0.35 for coverage the results barely move.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Callable, Iterable

from .lexical import Term, coverage, padded_text, term_weights

COVERAGE_WEIGHT = 0.3
WORD_SCORE_WEIGHT = 0.05
# In a project scope its own note stands before an equally close shared one,
# however much more that one dwells on the words.
OWN_PROJECT_BONUS = 0.06
# A record found by its words alone must hold this share of the query, or one
# common word would bring in half the memory.
MIN_COVERAGE = 1 / 3
# Meaning and words together: from here on a hit is a confident match. Measured:
# 5 to 15% of useful answers fall below it, and most of the searches for
# something the memory does not hold.
CONFIDENT_EVIDENCE = 0.82
WORD_CANDIDATES = 300  # records holding a query word that are read and judged, best BM25 first


@dataclass
class Candidate:
    """A record that may answer the query, with what speaks for it."""

    key: str
    at: str  # breaks ties: the newer first
    similarity: float | None = None
    covered: float = 0.0
    words: list[str] = field(default_factory=list)
    score: float = 0.0

    @property
    def evidence(self) -> float:
        return self.covered + (self.similarity or 0.0)

    def channels(self) -> dict[str, Any]:
        return {"vector_similarity": self.similarity, "coverage": round(self.covered, 3), "words": self.words}


def judge(
    *,
    forms: list[Term],
    frequencies: list[int],
    total: int,
    times: dict[str, str],
    word_scores: dict[str, float],
    text_of: Callable[[str], Iterable[str | None]],
    similarities: dict[str, float],
    floor: float,
    weight_of: Callable[[str], float] = lambda key: 1.0,
    bonus_of: Callable[[str], float] = lambda key: 0.0,
    meaning_known: bool = True,
) -> list[Candidate]:
    """Every record worth returning, best first.

    A record comes in by holding enough of the query's words or by a similarity
    of at least *floor*. *meaning_known* is False when the query has no vector;
    a record that merely has none yet (recorded a second ago) is then not held
    back: its words stand in for its meaning.
    """
    weights = term_weights(frequencies, total) if forms else []
    best_word_score = max(word_scores.values(), default=0.0) or 1.0
    judged = []
    for key in {*word_scores, *(key for key, value in similarities.items() if value >= floor)}:
        covered, words = coverage(forms, weights, padded_text(*text_of(key))) if key in word_scores else (0.0, [])
        similarity = similarities.get(key)
        if covered < MIN_COVERAGE and (similarity is None or similarity < floor):
            continue
        meaning = similarity if similarity is not None else floor * covered if meaning_known else 0.0
        score = (meaning + COVERAGE_WEIGHT * covered
                 + WORD_SCORE_WEIGHT * word_scores.get(key, 0.0) / best_word_score + bonus_of(key)) * weight_of(key)
        judged.append(Candidate(key, times[key], similarity, covered, words, score))
    judged.sort(key=lambda item: item.key)
    judged.sort(key=lambda item: item.at, reverse=True)
    judged.sort(key=lambda item: round(item.score, 6), reverse=True)
    return judged


def is_confident(candidate: Candidate, *, floor: float | None) -> bool:
    """Whether a hit is a strong match. Without a *floor* the model's similarity says nothing: only words count."""
    if floor is None:
        return candidate.covered >= CONFIDENT_EVIDENCE
    return candidate.evidence >= floor
