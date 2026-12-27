"""Lexical query building shared by event and fact search.

Agents ask with a bag of words ("deploy rollback staging certificate expired"), people
with a question; neither expects every word to be in the answer. A query is
looked up as any of its terms, and a record is judged by the share of the query
it holds, a rare term counting for more than a common one. Queries keep every
Unicode letter, fold ё into е (the index is folded the same way by migration
0011), and drop function words.
"""

from __future__ import annotations

from dataclasses import dataclass
import math
import re
import unicodedata

# Letters, digits, and the joiners that keep "gpt-image-2" or "v0.11.0" whole.
_TERM = re.compile(r"[\w$+.\-]+")
_EDGE_JOINERS = "$+.-_"
STEM_MIN_LENGTH = 4  # shorter words must match whole
STEM_SUFFIX_LENGTH = 2  # letters a Russian or Ukrainian inflection may change at the end
_ENGLISH_ENDINGS = ("ing", "ies", "ed", "es", "s", "y", "e")
STEM_FLOOR = 4
# What the words of a compound name ("ACME_fall_5looks") are worth when the
# text holds them apart instead of the name itself.
PARTS_WEIGHT = 0.7
# A word as FTS5's unicode61 tokenizer sees one: letters and digits only, so
# "_", "-", and "." separate words ("gpt_image_2" is gpt, image, 2).
_INDEX_WORD = re.compile(r"[^\W_]+")
# What the index does to text, done to queries too: the triggers of migration
# 0011 fold ё into е; unicode61 treats ς as σ and drops the combining marks
# U+0300-U+036F, so a decomposed ё or й loses its mark on both sides.
_FOLD = {ord("ё"): "е", ord("ς"): "σ", **dict.fromkeys(range(0x300, 0x370))}


def _latin_bases() -> dict[int, str]:
    """unicode61's remove_diacritics=1: a Latin letter with one accent is its base."""
    table = {}
    for code in (*range(0xC0, 0x250), *range(0x1E00, 0x1F00)):
        parts = unicodedata.normalize("NFD", chr(code))
        if len(parts) == 2 and parts[0].isascii() and parts[0].isalpha():
            table[code] = parts[0].lower()
    return table


# A letter with two accents (ệ) or of another script (й) stays as written.
_LATIN_BASES = _latin_bases()

# Negations (not, no, не, нет, ни) and "may" stay searchable: they change what a
# question asks, and May is a month.
STOPWORDS = frozenset(
    """
    a an the and or but if of to in on at for from by with about as into onto than then so
    is are was were be been being do does did done have has had it its this that these those
    there here what which who whom whose when where why how we you they he she i me my our
    your their us them can could should would will shall might must any all some
    up out over after before again just also only very still now yet
    и в во что он на я с со как а то все она так его но да ты к у же вы за бы по только
    ее мне было вот от меня еще о об из ему теперь когда даже ну ли если уже или быть
    был была были будет него до вас нибудь опять уж вам ведь там потом себя ничего ей может
    они тут где есть надо ней для мы тебя их чем сам чтоб без чего раз тоже себе под ж тогда
    кто это этот этого эта эти этой этом эту того тем том тот какой какая какие каким какую каких
    каком какого как почему зачем куда сколько сейчас можно нужно при после над через про
    всего всех них нас им ним нее
    і й та з із зі що це ці цей ця чи для від як коли де чому який яка які якою яким якому
    хто його їх ми ви вони він вона але або ще вже тут там було був була були є бути мене
    мені нам вам про по за до на у в
    """.split()
)


def fold(text: str) -> str:
    """Lowercase text as the full-text indexes store it (not casefold: ß stays ß)."""
    return text.lower().translate(_FOLD)


def query_terms(query: str) -> list[str]:
    """Content terms of a query, folded, without function words or repeats.

    A query made only of function words ("что это?") keeps them all instead of
    matching nothing.
    """
    words: list[str] = []
    for raw in _TERM.findall(fold(query)):
        word = raw.strip(_EDGE_JOINERS)
        if len(word) >= 2 and word not in words:
            words.append(word)
    return [word for word in words if word not in STOPWORDS] or words


def index_words(text: str) -> list[str]:
    """The words of ``text`` as the full-text index holds them (unicode61)."""
    return _INDEX_WORD.findall(fold(text).translate(_LATIN_BASES))


def _phrase(term: str) -> str:
    return '"' + term.replace('"', '""') + '"'


def _stem(word: str) -> tuple[str, bool]:
    """The word as it is looked up, and whether it matches as a prefix (an inflected word does)."""
    if not word.isalpha() or len(word) < STEM_MIN_LENGTH:
        return word, False
    if word.isascii():  # English adds an ending more than it changes one: "station" is not "static"
        for ending in _ENGLISH_ENDINGS:
            if word.endswith(ending) and len(word) - len(ending) >= STEM_FLOOR:
                return word[: -len(ending)], True
        return word, True
    return word[: max(STEM_FLOOR, len(word) - STEM_SUFFIX_LENGTH)], True


def strict_query(terms: list[str]) -> str:
    """FTS5 MATCH text requiring every term."""
    return " AND ".join(_phrase(term) for term in terms) if terms else '""'


@dataclass(frozen=True)
class Term:
    """One query term: how the index is asked for it, and how a text is checked for it."""

    text: str
    whole: str  # what a padded text holds when it has the term
    parts: tuple[str, ...]  # the same for the words of a compound name
    expression: str  # FTS5 expression for the term itself
    part_expressions: tuple[str, ...]

    def found_in(self, padded: str) -> float:
        """1 when the text holds the term, a share of it when it holds some words of a compound name."""
        if self.whole in padded:
            return 1.0
        if not self.parts:
            return 0.0
        return PARTS_WEIGHT * sum(part in padded for part in self.parts) / len(self.parts)


def query_forms(query: str) -> list[Term]:
    """The content terms of *query*, ready to be looked up and checked."""
    forms = []
    for text in query_terms(query):
        words = index_words(text)
        if not words:
            continue
        looked_up = [_stem(word) for word in words if len(word) > 1 or len(words) == 1]
        patterns = tuple(f" {word}" if prefix else f" {word} " for word, prefix in looked_up)
        expressions = tuple(_phrase(word) + ("*" if prefix else "") for word, prefix in looked_up)
        if len(words) == 1:
            forms.append(Term(text, patterns[0], (), expressions[0], ()))
        else:
            forms.append(Term(text, f" {' '.join(words)} ", patterns, _phrase(" ".join(words)), expressions))
    return forms


def any_query(forms: list[Term]) -> str:
    """FTS5 MATCH text accepting any term, or any word of a compound name."""
    return " OR ".join(expression for form in forms for expression in (form.expression, *form.part_expressions))


def padded_text(*parts: str | None) -> str:
    """The words of *parts* as the index holds them, a space around each: what ``Term.found_in`` reads."""
    return f" {' '.join(index_words(' '.join(part for part in parts if part)))} "


def term_weights(frequencies: list[int], total: int) -> list[float]:
    """How much each term tells: a rare one much, one that every record holds next to nothing."""
    return [math.log(1 + total / (1 + frequency)) for frequency in frequencies]


def coverage(forms: list[Term], weights: list[float], padded: str) -> tuple[float, list[str]]:
    """The weighted share of the query *padded* holds (0 to 1), and which terms it holds whole."""
    if not forms:
        return 0.0, []
    shares = [form.found_in(padded) for form in forms]
    held = sum(share * weight for share, weight in zip(shares, weights))
    return held / sum(weights), [form.text for form, share in zip(forms, shares) if share == 1.0]


def excerpt(forms: list[Term], weights: list[float], text: str | None, limit: int) -> tuple[str | None, bool]:
    """The stretch of *text* that holds most of the query, on one line; and whether it was cut.

    A text without any of the words gives its beginning.
    """
    if not text:
        return None, False
    flat = " ".join(text.split())
    if len(flat) <= limit:
        return flat, False
    words = [(match.start(), match.end()) for match in re.finditer(r"\S+", flat)]
    room = limit - 2  # an ellipsis at either end
    best, run = 0.0, [0]
    step = max(len(words) // 60, 1)  # a long record is read in strides
    for first in range(0, len(words), step):
        start = words[first][0]
        held, _ = coverage(forms, weights, padded_text(flat[start:start + room]))
        if held > best + 1e-9:
            best, run = held, [start]
        elif best and held > best - 1e-9:
            run.append(start)
    best_at = run[len(run) // 2]  # the words in the middle of the stretch, not at its edge
    if best_at and len(flat) - best_at < room:  # no half-empty window at the end
        best_at = next((start for start, _ in words if start >= len(flat) - room), best_at)
    end = best_at + room
    if end < len(flat):
        end = max((stop for _, stop in words if best_at < stop <= end), default=end)
    return ("…" if best_at else "") + flat[best_at:end].rstrip() + ("…" if end < len(flat) else ""), True
