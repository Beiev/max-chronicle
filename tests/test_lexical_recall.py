"""Lexical recall for natural questions: function words, ё, Unicode letters, stems."""

from __future__ import annotations

from contextlib import closing
from dataclasses import replace
from pathlib import Path
import shutil

import pytest

from max_chronicle import embeddings, service
from max_chronicle.config import MIGRATIONS_DIR, default_config
from max_chronicle.db import apply_migrations, connect
from max_chronicle.lexical import (
    any_query,
    coverage,
    excerpt,
    padded_text,
    query_forms,
    query_terms,
    strict_query,
    term_weights,
)
from max_chronicle.store import config_from_manifest, search_events


@pytest.mark.parametrize(
    ("query", "terms"),
    [
        ("Почему отказались от Kubernetes?", ["отказались", "kubernetes"]),
        ("отчёт за июль", ["отчет", "июль"]),
        ("Звіт про тестування відео", ["звіт", "тестування", "відео"]),
        ("why did we drop gpt-image-2?", ["drop", "gpt-image-2"]),
        ("v0.11.0 release notes, release", ["v0.11.0", "release", "notes"]),
        ("почему не работает бэкап?", ["не", "работает", "бэкап"]),
        ("what did we decide in May?", ["decide", "may"]),
        ("Е\u0308лка в холле", ["елка", "холле"]),
        ("отчёт за маи\u0306", ["отчет", "маи"]),
        ("Straße plan", ["straße", "plan"]),
        ("что это?", ["что", "это"]),
    ],
    ids=[
        "ru-question",
        "yo",
        "uk",
        "en-question",
        "joiners",
        "negation",
        "month",
        "decomposed-yo",
        "decomposed-short-i",
        "sharp-s",
        "only-function-words",
    ],
)
def test_query_terms_keep_content_words_only(query: str, terms: list[str]) -> None:
    assert query_terms(query) == terms


def test_strict_needs_every_term_and_any_matches_stems_and_parts_of_a_name() -> None:
    terms = ["отказались", "api", "gpt-image-2"]

    assert strict_query(terms) == '"отказались" AND "api" AND "gpt-image-2"'
    assert any_query(query_forms(" ".join(terms))) == '"отказали"* OR "api" OR "gpt image 2" OR "gpt" OR "imag"*'
    assert any_query(query_forms("station rendering deliveries")) == '"station"* OR "render"* OR "deliver"*'


def _covered(query: str, text: str) -> float:
    forms = query_forms(query)
    return coverage(forms, [1.0] * len(forms), padded_text(text))[0]


def test_coverage_is_the_share_of_the_query_a_text_holds() -> None:
    query = "какой фреймворк выбрали для внутреннего API"  # 4 terms

    assert _covered(query, "Выбрали FastAPI для внутреннего API вместо Flask.") == 0.75
    assert _covered(query, "Выбрали Linear для задач.") == 0.25
    assert _covered("найм брак", "Нанимаем после брака: наймем двоих.") == 1.0  # a four-letter word inflects too
    assert _covered("the only", "") == 0.0


def test_a_rare_word_counts_for_more_than_a_common_one() -> None:
    forms = query_forms("deploy quasar")
    weights = term_weights([900, 1], 1000)

    assert coverage(forms, weights, padded_text("deploy"))[0] < 0.2 < 0.8 < coverage(forms, weights, padded_text("quasar"))[0]


def test_words_of_a_compound_name_count_in_part() -> None:
    assert _covered("ACME_fall_5looks", "the ACME_fall_5looks order") == 1.0
    assert 0.4 < _covered("ACME_fall_5looks", "five ACME creatives for fall") < 0.7


def test_coverage_reads_words_as_the_index_does() -> None:
    assert _covered("dropped gpt_image_2", "We dropped gpt-image-2 in July.") == 1.0
    assert _covered("cafe menu", "Café menu updated.") == 1.0
    assert _covered("straße plan", "Straße plan approved.") == 1.0
    assert _covered("viet", "Việt budget") == 0.0  # two accents stay


def test_an_excerpt_shows_the_passage_that_answers() -> None:
    text = "Opening words about nothing much. " * 20 + "The vacancy for QC pays 300 a month. " + "Closing words. " * 20
    forms = query_forms("vacancy QC")

    passage, was_cut = excerpt(forms, [1.0, 1.0], text, 120)

    assert "vacancy for QC pays" in passage and was_cut and len(passage) <= 120
    assert passage.startswith("…") and passage.endswith("…")
    assert excerpt(forms, [1.0, 1.0], "Short  text\nhere", 120) == ("Short text here", False)
    assert excerpt(forms, [1.0, 1.0], "word " * 60, 40)[0].startswith("word word")  # nothing found: the beginning
    assert excerpt(forms, [1.0, 1.0], None, 40) == (None, False)


@pytest.fixture()
def lexical_only(monkeypatch):
    monkeypatch.setenv("CHRONICLE_FEATURE_EVENT_EMBEDDINGS", "0")
    monkeypatch.setattr(embeddings, "embed_text", lambda *args, **kwargs: None)


def _record(manifest: dict, text: str, **fields) -> str:
    return service.record_event(
        manifest, {"agent": "agent-a", "project": "chronicle", "text": text, **fields}
    )["id"]


def _found(manifest: dict, query: str, **options) -> list[str]:
    return [hit["id"] for hit in search_events(config_from_manifest(manifest), query=query, **options)]


def test_either_spelling_finds_ye_and_yo(loaded_manifest, lexical_only) -> None:
    report = _record(loaded_manifest, "Отчёт за июль отправлен заказчику.")
    backups = _record(loaded_manifest, "Еще раз проверили бэкапы.")

    assert _found(loaded_manifest, "отчет") == [report]
    assert _found(loaded_manifest, "ещё раз бэкапы") == [backups]


def test_project_and_domain_slugs_are_not_searchable_text(loaded_manifest, lexical_only) -> None:
    _record(loaded_manifest, "Chose SQLite for the local store.", domain="global")

    assert _found(loaded_manifest, "chronicle") == []
    assert _found(loaded_manifest, "global") == []


def test_a_decomposed_query_finds_decomposed_text(loaded_manifest, lexical_only) -> None:
    event_id = _record(loaded_manifest, "Отчёт за маи\u0306 отправлен.")

    assert _found(loaded_manifest, "маи\u0306") == [event_id]


def test_folding_survives_an_update(loaded_manifest, lexical_only) -> None:
    event_id = _record(loaded_manifest, "Placeholder")
    config = config_from_manifest(loaded_manifest)
    with closing(connect(config.db_path)) as connection, connection:
        connection.execute("UPDATE events SET text = 'Ёлка стоит в холле' WHERE id = ?", (event_id,))

    assert _found(loaded_manifest, "елка холле") == [event_id]


def test_fact_values_are_folded_too(loaded_manifest, lexical_only) -> None:
    event_id = _record(
        loaded_manifest,
        "Reporting decided.",
        task_id="ship",
        fact={"slot": "reporting", "value": "Отчётность ведём в SQLite", "kind": "decision"},
    )

    found = service.query_memory(loaded_manifest, query="отчетность")

    assert [hit["event_id"] for hit in found["results"]] == [event_id]


def test_a_bag_of_keywords_finds_a_record_that_holds_some_of_them(loaded_manifest, lexical_only) -> None:
    _record(loaded_manifest, "Rendered the clips for the client.")
    hiring = _record(loaded_manifest, "Вакансия контролёра качества (QC): отсмотр роликов, найм до 15 декабря.")

    found = service.query_memory(loaded_manifest, query="QA QC вакансия отсмотр роликов брак найм")

    assert [hit["event_id"] for hit in found["results"]] == [hiring]
    assert found["results"][0]["channels"]["words"] == ["qc", "вакансия", "отсмотр", "роликов", "найм"]


def test_one_common_word_is_not_an_answer(loaded_manifest, lexical_only) -> None:
    for number in range(6):
        _record(loaded_manifest, f"Выбрали вариант {number}.")

    assert service.query_memory(loaded_manifest, query="какую базу данных выбрали для аналитики")["results"] == []


def test_the_record_that_holds_most_of_the_query_comes_first(loaded_manifest, lexical_only) -> None:
    for number in range(20):
        _record(loaded_manifest, f"Alpha note {number}." if number % 2 else f"Beta note {number}.")
    for number in range(6):
        _record(loaded_manifest, f"Gamma gamma gamma, sample {number}.")
    target = _record(loaded_manifest, "Alpha and gamma agree with beta.")

    found = service.query_memory(loaded_manifest, query="alpha beta gamma", limit=1)

    assert [hit["event_id"] for hit in found["results"]] == [target]


CHECKPOINT = {"goal": "Ship the player", "completed": ["Wired the zeppelin decoder"],
              "open_questions": ["Кто платит за хостинг?"], "next_steps": ["Ask about the quokka licence"]}


def test_what_a_checkpoint_says_can_be_found(loaded_manifest, lexical_only) -> None:
    event_id = _record(loaded_manifest, "Handoff.", task_id="player", checkpoint=CHECKPOINT)

    for query in ("zeppelin decoder", "хостинг платит", "quokka licence"):
        assert [hit["event_id"] for hit in service.query_memory(loaded_manifest, query=query)["results"]] == [event_id]
    assert service.query_memory(loaded_manifest, query="next_steps completed")["results"] == []  # field names are not text


def test_a_fact_is_found_by_its_slot(loaded_manifest, lexical_only) -> None:
    event_id = _record(loaded_manifest, "Decided.", fact={"slot": "backup.retention", "value": "7 daily", "kind": "decision"})
    _record(loaded_manifest, "Backup of the retention report.")

    hit = service.query_memory(loaded_manifest, query="backup.retention")["results"][0]

    assert hit["event_id"] == event_id and [fact["slot"] for fact in hit["facts"]] == ["backup.retention"]


def test_the_checkpoint_index_covers_old_rows_and_goes_back(loaded_manifest, lexical_only) -> None:
    event_id = _record(loaded_manifest, "Handoff ёлка.", task_id="player", checkpoint=CHECKPOINT)
    config = config_from_manifest(loaded_manifest)
    down = (Path(MIGRATIONS_DIR) / "down" / "0019_checkpoint_fulltext.sql").read_text(encoding="utf-8")
    up = (Path(MIGRATIONS_DIR) / "0019_checkpoint_fulltext.sql").read_text(encoding="utf-8")

    def matches(connection, words: str) -> list[str]:
        return [row[0] for row in connection.execute("SELECT event_id FROM events_fts WHERE events_fts MATCH ?", (words,))]

    with closing(connect(config.db_path)) as connection, connection:
        connection.executescript(down)
        assert matches(connection, "zeppelin") == [] and matches(connection, "елка") == [event_id]
        connection.execute("UPDATE events SET text = 'Handoff пёс' WHERE id = ?", (event_id,))
        assert matches(connection, "пес") == [event_id]  # the triggers went back too
        connection.executescript(up)
        assert matches(connection, "zeppelin") == [event_id] and matches(connection, "пес") == [event_id]


def test_the_migration_refolds_existing_rows(tmp_path) -> None:
    older = tmp_path / "migrations-v10"
    older.mkdir()
    for path in sorted(MIGRATIONS_DIR.glob("*.sql")):
        if int(path.name[:4]) <= 10:
            shutil.copy2(path, older / path.name)
    db_path = tmp_path / "chronicle.db"
    with closing(connect(db_path)) as connection:
        apply_migrations(connection, replace(default_config(db_path), migrations_dir=older))
        connection.execute(
            """INSERT INTO events(id, occurred_at_utc, timezone, recorded_at_utc, event_type, title, text)
            VALUES ('e1', '2026-07-31T16:00:00Z', 'UTC', '2026-07-31T16:00:00Z', 'decision', 'chronicle',
                    'Отчёт за июль отправлен.')"""
        )
        connection.commit()
        config = replace(default_config(db_path), migrations_dir=Path(MIGRATIONS_DIR))
        apply_migrations(connection, config)
        rows = connection.execute("SELECT event_id FROM events_fts WHERE events_fts MATCH '\"отчет\"'").fetchall()

    assert [row[0] for row in rows] == ["e1"]
