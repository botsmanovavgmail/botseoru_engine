from __future__ import annotations

import csv
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from common.database import connect, initialize_database
from scripts.collectors import wordstat_collector
from scripts.importers.wordstat_importer import import_csv
from common.rate_limit import reserve_api_request
from common.config import DEFAULT_PHRASES_PER_TOPIC
from scripts.planners.semantic_expansion_queue import enqueue_candidates
from tests.queue_journal_test_utils import LocalQueueJournal


HEADERS = [
    "Базовый запрос",
    "Поисковая фраза",
    "Количество показов (в месяц)",
]


class WordstatImporterTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.db = self.root / "registry.sqlite"
        self.csv = self.root / "wordstat.csv"
        initialize_database(self.db)

    def write_csv(self, rows):
        with self.csv.open("w", encoding="utf-8-sig", newline="") as handle:
            writer = csv.writer(handle, delimiter=";")
            writer.writerow(HEADERS)
            writer.writerows(rows)

    def test_region_ids_are_validated_before_import_collection_or_queueing(self):
        from common.config import canonical_region_id

        self.assertEqual(canonical_region_id("225"), "225")
        self.assertEqual(canonical_region_id(225), "225")
        for invalid in ("", " 225", "225 ", "0225", "-1", "2.25"):
            with self.subTest(region_id=invalid):
                with self.assertRaises(ValueError):
                    canonical_region_id(invalid)
                with self.assertRaises(ValueError):
                    import_csv(self.csv, self.db, region_id=invalid)
                with self.assertRaises(ValueError):
                    wordstat_collector.collect(
                        ["SEO"], invalid, 10, self.root / "out.csv",
                        before_request=lambda: None,
                        on_request_reserved=lambda request_id, requested_at: None,
                    )
                with self.assertRaises(ValueError):
                    enqueue_candidates(self.db, region_id=invalid)

    def test_import_is_idempotent_for_same_file_and_run(self):
        self.write_csv([["SEO", "SEO аудит", "120"]])
        first = import_csv(self.csv, self.db)
        second = import_csv(self.csv, self.db)
        self.assertEqual(first[0], second[0])
        self.assertEqual(first[1:], (1, 0))
        self.assertEqual(second[1:], (0, 0))
        with connect(self.db) as db:
            self.assertEqual(db.execute("SELECT COUNT(*) FROM keyword_observations").fetchone()[0], 1)
            self.assertEqual(db.execute("SELECT status FROM pipeline_runs").fetchone()[0], "succeeded")

    def test_same_query_from_two_base_phrases_keeps_both_observations(self):
        self.write_csv([
            ["SEO", "SEO аудит", "120"],
            ["СЕО", " seo   АУДИТ ", "250"],
        ])
        _, imported, skipped = import_csv(self.csv, self.db, run_id="DUPLICATE-TEST")
        self.assertEqual((imported, skipped), (2, 0))
        with connect(self.db) as db:
            self.assertEqual(db.execute("SELECT COUNT(*) FROM keywords").fetchone()[0], 1)
            rows = db.execute(
                "SELECT base_phrase, impressions FROM keyword_observations ORDER BY base_phrase"
            ).fetchall()
            self.assertEqual([(r["base_phrase"], r["impressions"]) for r in rows], [("SEO", 120), ("СЕО", 250)])

    def test_succeeded_run_retry_accepts_case_variant_identical_duplicate(self):
        self.write_csv([
            ["SEO", "SEO аудит", "120"],
            ["seo", " seo   АУДИТ ", "120"],
        ])
        first = import_csv(self.csv, self.db, region_id="225", run_id="CASE-DUPLICATE")
        second = import_csv(self.csv, self.db, region_id="225", run_id="CASE-DUPLICATE")
        self.assertEqual(first[1:], (1, 0))
        self.assertEqual(second[1:], (0, 0))
        with connect(self.db) as db:
            rows = db.execute(
                "SELECT base_phrase, impressions FROM keyword_observations WHERE run_id=?",
                ("CASE-DUPLICATE",),
            ).fetchall()
        self.assertEqual([(row["base_phrase"], row["impressions"]) for row in rows], [("SEO", 120)])

    def test_keyword_id_collision_fails_closed_without_wrong_observation_links(self):
        import scripts.importers.wordstat_importer as importer_module

        self.write_csv([
            ["SEO", "query one", "100"],
            ["SEO", "query two", "200"],
        ])
        with patch.object(importer_module, "keyword_id_for", return_value="KW-FORCED-COLLISION"):
            with self.assertRaisesRegex(ValueError, "keyword identity conflicts"):
                import_csv(self.csv, self.db, region_id="225", run_id="KEYWORD-COLLISION")
        with connect(self.db) as connection:
            self.assertEqual(
                connection.execute(
                    "SELECT COUNT(*) FROM keyword_observations WHERE run_id='KEYWORD-COLLISION'"
                ).fetchone()[0],
                0,
            )
            status = connection.execute(
                "SELECT status FROM pipeline_runs WHERE run_id='KEYWORD-COLLISION'"
            ).fetchone()["status"]
        self.assertEqual(status, "failed")

    def test_conflicting_duplicate_observation_is_rejected_without_partial_data(self):
        self.write_csv([
            ["SEO", "SEO аудит", "120"],
            ["seo", " seo   АУДИТ ", "250"],
        ])
        with self.assertRaisesRegex(ValueError, "conflicting values for one observation identity"):
            import_csv(self.csv, self.db, region_id="225", run_id="CONFLICTING-DUPLICATE")
        with connect(self.db) as db:
            self.assertEqual(
                db.execute(
                    "SELECT COUNT(*) FROM keyword_observations WHERE run_id=?",
                    ("CONFLICTING-DUPLICATE",),
                ).fetchone()[0],
                0,
            )
            status = db.execute(
                "SELECT status FROM pipeline_runs WHERE run_id=?",
                ("CONFLICTING-DUPLICATE",),
            ).fetchone()["status"]
            self.assertEqual(status, "failed")

    def test_invalid_rows_are_skipped_and_count_separators_are_supported(self):
        self.write_csv([
            ["SEO", "SEO аудит", "1 234"],
            ["SEO", "пустая частотность", "не число"],
            ["", "нет базовой темы", "10"],
        ])
        _, imported, skipped = import_csv(self.csv, self.db, run_id="ROWS-TEST")
        self.assertEqual((imported, skipped), (1, 2))
        with connect(self.db) as db:
            self.assertEqual(db.execute("SELECT impressions FROM keyword_observations").fetchone()[0], 1234)

    def test_headers_only_file_is_not_marked_as_success(self):
        self.write_csv([])
        with self.assertRaises(ValueError):
            import_csv(self.csv, self.db, run_id="EMPTY-TEST")
        with connect(self.db) as db:
            self.assertEqual(db.execute("SELECT status FROM pipeline_runs WHERE run_id='EMPTY-TEST'").fetchone()[0], "failed")


class WordstatCollectorTests(unittest.TestCase):
    def register_source_partition(self, db_path, run_id):
        from common.database import connect
        from scripts.storage.observation_catalog import register_partition
        with connect(db_path) as db:
            rows = db.execute(
                "SELECT observation_id, keyword_id, region_id FROM keyword_observations "
                "WHERE run_id=? ORDER BY observation_id",
                (run_id,),
            ).fetchall()
            register_partition(
                db, partition_id=f"partition-{run_id}", run_id=run_id,
                file_name=f"{run_id}.sqlite", schema_version=1,
                row_count=len(rows), sha256="c" * 64,
                storage_locator=f"github-release://{run_id}",
                verified_at="2026-01-01T00:00:00Z",
                observation_records=[tuple(row) for row in rows],
            )

    def enqueue_with_local_journal(self, journal, db, *args, **kwargs):
        with (
            patch(
                "scripts.storage.queue_journal_release_store.read_queue_events",
                side_effect=lambda repo, stream_id: journal.events.get(stream_id, []),
            ),
            patch(
                "scripts.storage.queue_journal_service.append_and_replay_queue_event",
                side_effect=journal.append,
            ),
        ):
            return enqueue_candidates(db, *args, **kwargs)
    def test_default_phrases_per_topic_is_api_maximum(self):
        self.assertEqual(DEFAULT_PHRASES_PER_TOPIC, 2000)


    def test_persistent_rate_limiter_enforces_hourly_budget(self):
        with tempfile.TemporaryDirectory() as temp:
            db = Path(temp) / 'rate.sqlite'
            reserve_api_request(db_path=db, max_requests_per_hour=2, min_interval_seconds=0)
            reserve_api_request(db_path=db, max_requests_per_hour=2, min_interval_seconds=0)
            with self.assertRaises(RuntimeError):
                reserve_api_request(db_path=db, max_requests_per_hour=2, min_interval_seconds=0)


    def test_expansion_queue_waits_for_parent_task_collected_outcome(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            db = root / "expansion.sqlite"
            parent_csv = root / "parent.csv"
            child_csv = root / "child.csv"

            def write(path, rows):
                with path.open("w", encoding="utf-8-sig", newline="") as handle:
                    writer = csv.writer(handle, delimiter=";")
                    writer.writerow(HEADERS)
                    writer.writerows(rows)

            write(parent_csv, [["мебель", "шкаф", "500"]])
            parent_run, _, _ = import_csv(parent_csv, db, run_id="PARENT-PENDING")
            self.register_source_partition(db, parent_run)
            journal = LocalQueueJournal()
            parent_queue = self.enqueue_with_local_journal(
                journal, db, "225", 20, 10, parent_run, apply=True,
            )
            self.assertEqual(parent_queue["new_tasks"], 1)

            write(child_csv, [["шкаф", "шкаф купе купить", "300"]])
            child_run, _, _ = import_csv(child_csv, db, run_id="CHILD-BEFORE-PARENT-COLLECTED")
            child_queue = self.enqueue_with_local_journal(
                journal, db, "225", 20, 10, child_run, apply=False,
            )
            self.assertEqual(child_queue["new_tasks"], 0)
            self.assertEqual(child_queue["candidate_rows"], 0)
            self.assertGreaterEqual(child_queue["skipped"], 1)

            with connect(db) as connection:
                self.assertEqual(
                    connection.execute(
                        "SELECT COUNT(*) FROM semantic_expansion_tasks"
                    ).fetchone()[0],
                    1,
                )

    def test_expansion_queue_is_bounded_and_preserves_multiple_parents(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            db = root / "expansion.sqlite"
            first_csv = root / "first.csv"
            second_csv = root / "second.csv"

            def write(path, rows):
                with path.open("w", encoding="utf-8-sig", newline="") as handle:
                    writer = csv.writer(handle, delimiter=";")
                    writer.writerow(HEADERS)
                    writer.writerows(rows)

            write(first_csv, [
                ["мебель", "шкаф", "500"],
                ["мебель", "стол", "100"],
                ["мебель", "мебель", "900"],
            ])
            run1, _, _ = import_csv(first_csv, db, run_id="EXPANSION-ROOT-1")
            self.register_source_partition(db, run1)
            journal = LocalQueueJournal()
            preview = self.enqueue_with_local_journal(
                journal, db, "225", 50, 1, run1, apply=False,
            )
            self.assertEqual(preview["new_tasks"], 1)
            self.assertEqual(preview["mode"], "dry_run")

            applied = self.enqueue_with_local_journal(
                journal, db, "225", 50, 1, run1, apply=True,
            )
            self.assertEqual(applied["new_tasks"], 1)
            self.assertEqual(applied["lineage_links"], 1)

            write(second_csv, [["кухня", "шкаф", "700"]])
            run2, _, _ = import_csv(second_csv, db, run_id="EXPANSION-ROOT-2")
            self.register_source_partition(db, run2)
            second = self.enqueue_with_local_journal(
                journal, db, "225", 50, 1, run2, apply=True,
            )
            self.assertEqual(second["new_tasks"], 0)
            self.assertEqual(second["lineage_links"], 1)

            with connect(db) as connection:
                self.assertEqual(connection.execute("SELECT COUNT(*) FROM semantic_expansion_tasks").fetchone()[0], 1)
                self.assertEqual(connection.execute("SELECT COUNT(*) FROM semantic_expansion_lineage").fetchone()[0], 2)
                task = connection.execute(
                    "SELECT priority, max_impressions, status FROM semantic_expansion_tasks"
                ).fetchone()
                self.assertEqual(tuple(task), (700, 700, "pending"))

    def test_persistent_rate_limiter_waits_for_minute_window(self):
        with tempfile.TemporaryDirectory() as temp:
            db = Path(temp) / "minute.sqlite"
            current_time = [100.0]
            waits = []

            def fake_sleep(seconds):
                waits.append(seconds)
                current_time[0] += seconds

            reserve_api_request(
                db_path=db, max_requests_per_minute=2,
                max_requests_per_hour=10, max_requests_per_day=20,
                min_interval_seconds=0, clock=lambda: current_time[0],
                sleep=fake_sleep,
            )
            reserve_api_request(
                db_path=db, max_requests_per_minute=2,
                max_requests_per_hour=10, max_requests_per_day=20,
                min_interval_seconds=0, clock=lambda: current_time[0],
                sleep=fake_sleep,
            )
            third = reserve_api_request(
                db_path=db, max_requests_per_minute=2,
                max_requests_per_hour=10, max_requests_per_day=20,
                min_interval_seconds=0, clock=lambda: current_time[0],
                sleep=fake_sleep,
            )
            self.assertTrue(third)
            self.assertEqual(len(waits), 1)
            self.assertGreaterEqual(waits[0], 60)
            with connect(db) as connection:
                self.assertEqual(
                    connection.execute("SELECT COUNT(*) FROM api_request_log").fetchone()[0],
                    3,
                )

    def test_parse_topics_deduplicates_case_and_whitespace(self):
        self.assertEqual(
            wordstat_collector.parse_topics(" SEO, seo audit\nSEO  "),
            ["SEO", "seo audit"],
        )

    def test_ambiguous_http_failure_is_not_retried_or_recollected(self):
        class Response:
            status_code = 503

            def raise_for_status(self):
                import requests
                raise requests.Timeout("ambiguous completion")

        class Session:
            calls = 0

            def __enter__(self):
                return self

            def __exit__(self, *_args):
                return False

            def post(self, *_args, **_kwargs):
                self.calls += 1
                return Response()

        session = Session()
        with (
            patch.object(wordstat_collector, "get_yandex_credentials", return_value=("fake", "folder")),
            patch.object(wordstat_collector.requests, "Session", return_value=session),
        ):
            with tempfile.TemporaryDirectory() as temp:
                database = Path(temp) / "rate.sqlite"
                output = Path(temp) / "wordstat.csv"
                with self.assertRaisesRegex(RuntimeError, "automatic retry is disabled"):
                    wordstat_collector.collect(
                        ["SEO"], "225", 10, output, database,
                        max_requests_per_hour=10, min_request_interval=0,
                        before_request=lambda: None,
                        on_request_reserved=lambda request_id, requested_at: None,
                    )
                self.assertEqual(session.calls, 1)
                with connect(database) as db:
                    reservation = db.execute(
                        "SELECT outcome, http_status FROM api_request_log"
                    ).fetchone()
                self.assertEqual(tuple(reservation), ("failed", 503))

    def test_missing_wordstat_count_is_rejected_instead_of_becoming_zero(self):
        class Response:
            status_code = 200

            def raise_for_status(self):
                return None

            def json(self):
                return {"results": [{"phrase": "SEO аудит"}]}

        class Session:
            def __enter__(self):
                return self

            def __exit__(self, *_args):
                return False

            def post(self, *_args, **_kwargs):
                return Response()

        with (
            patch.object(wordstat_collector, "get_yandex_credentials", return_value=("fake", "folder")),
            patch.object(wordstat_collector.requests, "Session", return_value=Session()),
        ):
            with tempfile.TemporaryDirectory() as temp:
                root = Path(temp)
                output = root / "out.csv"
                with self.assertRaisesRegex(RuntimeError, "automatic retry is disabled"):
                    wordstat_collector.collect(
                        ["SEO"], "225", 10, output, root / "rate.sqlite",
                        max_requests_per_hour=10, min_request_interval=0,
                        before_request=lambda: None,
                        on_request_reserved=lambda request_id, requested_at: None,
                    )
                with output.open("r", encoding="utf-8-sig", newline="") as stream:
                    rows = list(csv.reader(stream, delimiter=";"))
                self.assertEqual(rows, [HEADERS])

    def test_invalid_wordstat_count_is_rejected(self):
        with self.assertRaises(ValueError):
            wordstat_collector.parse_wordstat_count("-1", "SEO")
        with self.assertRaises(ValueError):
            wordstat_collector.parse_wordstat_count(True, "SEO")

    def test_malformed_api_response_fails_instead_of_succeeding_empty(self):
        class Response:
            def raise_for_status(self):
                return None

            def json(self):
                return {"unexpected": []}

        class Session:
            def __enter__(self):
                return self

            def __exit__(self, *_args):
                return False

            def post(self, *_args, **_kwargs):
                return Response()

        with (
            patch.object(wordstat_collector, "get_yandex_credentials", return_value=("fake", "folder")),
            patch.object(wordstat_collector.requests, "Session", return_value=Session()),
        ):
            with tempfile.TemporaryDirectory() as temp:
                with self.assertRaises(RuntimeError):
                    wordstat_collector.collect(["SEO"], "225", 10, Path(temp) / "out.csv", Path(temp) / "rate.sqlite", max_requests_per_hour=10, min_request_interval=0, before_request=lambda: None, on_request_reserved=lambda request_id, requested_at: None)


if __name__ == "__main__":
    unittest.main(verbosity=2)


class SemanticRelevanceTests(unittest.TestCase):
    def test_work_desk_is_kept_as_furniture_query(self):
        from scripts.planners.semantic_relevance import classify_query
        for phrase in ("рабочий стол", "рабочий стол в мастерскую", "рабочий стол для компьютера"):
            self.assertEqual(classify_query(phrase)["relevance"], "relevant")

    def test_explicit_noise_is_excluded_but_ambiguous_terms_are_reviewed(self):
        from scripts.planners.semantic_relevance import classify_query
        self.assertEqual(classify_query("обои на рабочий стол")["relevance"], "irrelevant")
        self.assertEqual(classify_query("картинки на рабочий стол")["relevance"], "irrelevant")
        self.assertEqual(classify_query("рабочий стол на компьютере")["relevance"], "irrelevant")
        self.assertEqual(classify_query("скачать рабочий стол")["relevance"], "irrelevant")
        self.assertEqual(classify_query("скачать рабочий стол бесплатно")["relevance"], "irrelevant")
        self.assertEqual(classify_query("рабочий стол бесплатные")["relevance"], "irrelevant")
        self.assertEqual(classify_query("рабочий стол хорошем качестве")["relevance"], "irrelevant")
        self.assertEqual(classify_query("рабочий стол в хорошем качестве")["relevance"], "irrelevant")
        self.assertEqual(classify_query("экран рабочего стола")["relevance"], "irrelevant")
        self.assertEqual(classify_query("обои для рабочего стола")["relevance"], "irrelevant")
        self.assertEqual(classify_query("рабочий стол для компьютера")["relevance"], "relevant")
        self.assertEqual(classify_query("многие мебели")["relevance"], "irrelevant")
        self.assertEqual(classify_query("новогодний круглый стол")["relevance"], "irrelevant")
        self.assertEqual(classify_query("паспортный стол")["relevance"], "irrelevant")
        self.assertEqual(classify_query("кухня сериал")["relevance"], "irrelevant")
        self.assertEqual(classify_query("стол")["relevance"], "uncertain")
        self.assertEqual(classify_query("праздничный стол")["relevance"], "irrelevant")
        self.assertEqual(classify_query("новогодний стол")["relevance"], "irrelevant")

    def test_commercial_modifier_does_not_make_unrelated_query_relevant(self):
        from scripts.planners.semantic_relevance import classify_query
        self.assertEqual(classify_query("купить паспортный стол")["relevance"], "irrelevant")
        self.assertEqual(classify_query("купить кухню")["relevance"], "relevant")
        self.assertEqual(classify_query("круглый стол")["relevance"], "relevant")

    def test_relevant_candidates_are_selected_after_classifying_all_rows(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            db = root / "ranking.sqlite"
            csv_path = root / "ranking.csv"
            rows = [
                ["стол", "обои на рабочий стол", "10000"],
                ["стол", "паспортный стол", "9000"],
                ["кухня", "кухня сериал", "8000"],
                ["мебель", "шкаф металлический", "100"],
                ["мебель", "рабочий стол в мастерскую", "90"],
            ]
            with csv_path.open("w", encoding="utf-8-sig", newline="") as handle:
                writer = csv.writer(handle, delimiter=";")
                writer.writerow(HEADERS)
                writer.writerows(rows)
            run_id, _, _ = import_csv(csv_path, db, run_id="FILTER-ORDER-TEST")
            result = enqueue_candidates(db, "225", 20, 2, run_id, apply=False)
            self.assertEqual(result["new_tasks"], 2)
            self.assertEqual(
                {item["phrase"] for item in result["preview"]},
                {"шкаф металлический", "рабочий стол в мастерскую"},
            )
            self.assertEqual(result["irrelevant"], 3)


class SemanticRoutingTests(unittest.TestCase):

    def test_false_positive_candidates_are_routed_correctly(self):
        from scripts.planners.semantic_relevance import classify_query
        irrelevant = ("рабочий стол windows", "обои на компьютер на рабочий стол", "пылесос для мебели")
        for phrase in irrelevant:
            self.assertEqual(classify_query(phrase)["relevance"], "irrelevant", phrase)
        self.assertEqual(classify_query("авито мебель")["relevance"], "irrelevant")
        result = classify_query("красивый рабочий стол")
        self.assertEqual(result["relevance"], "relevant")
        self.assertEqual(result["intent"], "commercial_research")

    def test_false_positive_candidates_are_not_enqueued(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            db = root / "false-positives.sqlite"
            csv_path = root / "false-positives.csv"
            rows = [
                ["стол", "рабочий стол windows", "1000"],
                ["стол", "обои на компьютер на рабочий стол", "900"],
                ["мебель", "пылесос для мебели", "800"],
                ["мебель", "авито мебель", "700"],
                ["стол", "красивый рабочий стол", "600"],
                ["мебель", "шкаф металлический", "100"],
            ]
            with csv_path.open("w", encoding="utf-8-sig", newline="") as handle:
                writer = csv.writer(handle, delimiter=";")
                writer.writerow(HEADERS)
                writer.writerows(rows)
            run_id, _, _ = import_csv(csv_path, db, run_id="FALSE-POSITIVE-ROUTING")
            result = enqueue_candidates(db, "225", 20, 10, run_id, apply=False)
            self.assertEqual({x["phrase"] for x in result["preview"]}, {"шкаф металлический", "красивый рабочий стол"})
            self.assertEqual({x["phrase"] for x in result["uncertain_preview"]}, set())
            self.assertEqual(result["irrelevant"], 4)

    def test_brands_are_separated_from_article_expansion(self):
        from scripts.planners.semantic_relevance import classify_query
        for phrase in ("много мебели", "нонтон мебель"):
            result = classify_query(phrase)
            self.assertEqual(result["segment"], "brand")
            self.assertEqual(result["relevance"], "relevant")

    def test_generic_store_navigation_is_commercial_and_bare_store_name_is_review(self):
        from scripts.planners.semantic_relevance import classify_query
        self.assertEqual(classify_query("сайт мебели")["relevance"], "relevant")
        result = classify_query("дом мебели")
        self.assertEqual(result["relevance"], "uncertain")
        self.assertEqual(result["segment"], "review")
        for phrase in ("мебель официальный каталог", "мебель сайт каталог"):
            self.assertEqual(classify_query(phrase)["relevance"], "relevant", phrase)

    def test_typo_noise_is_excluded_and_product_terms_are_preserved(self):
        from scripts.planners.semantic_relevance import classify_query
        self.assertEqual(classify_query("многом много мебели")["relevance"], "irrelevant")
        for phrase in ("рабочий стол", "рабочий стол в мастерскую", "рабочий стол для компьютера",
                       "компьютерный стол", "круглый стол", "стол письменный", "купить кухню"):
            self.assertEqual(classify_query(phrase)["relevance"], "relevant", phrase)

    def test_brand_and_review_candidates_never_enter_expansion_queue(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            db = root / "routing.sqlite"
            csv_path = root / "routing.csv"
            rows = [
                ["мебель", "много мебели", "1000"],
                ["мебель", "нонтон мебель", "900"],
                ["мебель", "сайт мебели", "800"],
                ["мебель", "дом мебели", "700"],
                ["мебель", "шкаф металлический", "100"],
            ]
            with csv_path.open("w", encoding="utf-8-sig", newline="") as handle:
                writer = csv.writer(handle, delimiter=";")
                writer.writerow(HEADERS)
                writer.writerows(rows)
            run_id, _, _ = import_csv(csv_path, db, run_id="SEGMENT-ROUTING-TEST")
            result = enqueue_candidates(db, "225", 20, 10, run_id, apply=False)
            self.assertEqual(result["brands"], 2)
            self.assertEqual({x["phrase"] for x in result["brand_preview"]}, {"много мебели", "нонтон мебель"})
            self.assertEqual({x["phrase"] for x in result["uncertain_preview"]}, {"дом мебели"})
            self.assertEqual({x["phrase"] for x in result["preview"]}, {"сайт мебели", "шкаф металлический"})

    def test_food_media_noise_and_non_furniture_queries_are_excluded(self):
        from scripts.planners.semantic_relevance import classify_query
        irrelevant = (
            "праздничный стол", "новогодний стол", "салаты на стол",
            "рецепты на праздничный стол", "что приготовить на стол",
            "скатерть на стол", "сервировка стола", "стол на день рождения",
            "диета стол", "стол 5 диета", "шведский стол",
            "русская кухня", "грузинская кухня", "молочная кухня",
            "адская кухня", "кухня 1 сезон", "кухня онлайн",
            "стол картинка", "стол 2", "стол 1 2", "кухня 3",
            "сколько столов", "сколько столов в столовой", "суть стола",
            "под столом", "смеситель для кухни", "вытяжка для кухни",
            "мойка для кухни", "раковина для кухни", "кран на кухню",
            "шторы на кухню", "дверь на кухню", "секс на кухне",
        )
        for phrase in irrelevant:
            self.assertEqual(classify_query(phrase)["relevance"], "irrelevant", phrase)

    def test_commercial_kitchen_and_table_queries_follow_owner_decisions(self):
        from scripts.planners.semantic_relevance import classify_query
        relevant = (
            "дизайн кухни", "проект кухни", "угловая кухня", "модульные кухни",
            "готовые кухни", "встроенная кухня", "кухня гарнитур",
            "кухни москва", "кухни спб", "цвет кухни",
            "интерьер кухни", "планировка кухни", "современные кухни",
            "белая кухня", "серая кухня", "кухня в хрущевке",
            "стол раздвижной", "стол раскладной",
            "стол стоя", "стоящий стол", "бильярдный стол", "высота стола",
            "цвет стола", "масса стола", "черный стол", "белый стол",
            "стол на кухню", "стол своими руками", "как сделать стол",
            "почему стол круглый", "лучший компьютер стол",
        )
        for phrase in relevant:
            self.assertEqual(classify_query(phrase)["relevance"], "relevant", phrase)
        self.assertEqual(classify_query("детский стол")["relevance"], "irrelevant")
        self.assertEqual(classify_query("маленькая кухня")["relevance"], "relevant")
        self.assertEqual(classify_query("кухня гостиная")["relevance"], "irrelevant")
        for phrase in ("недорогие кухни", "установка кухни"):
            result = classify_query(phrase)
            self.assertEqual(result["relevance"], "irrelevant", phrase)
            expected_segment = "service" if phrase == "установка кухни" else "content"
            self.assertEqual(result["segment"], expected_segment, phrase)

    def test_ambiguous_queries_remain_in_manual_review(self):
        from scripts.planners.semantic_relevance import classify_query
        for phrase in ("какой стол", "дом кухни", "два стола"):
            result = classify_query(phrase)
            self.assertEqual(result["relevance"], "uncertain", phrase)
            self.assertEqual(result["segment"], "review", phrase)
        for phrase in ("авито кухни", "кухня озон"):
            self.assertEqual(classify_query(phrase)["relevance"], "irrelevant", phrase)

    def test_software_and_digital_desktop_phrases_are_excluded(self):
        from scripts.planners.semantic_relevance import classify_query
        irrelevant = (
            "удаленный рабочий стол",
            "виртуальный рабочий стол",
            "облачный рабочий стол",
            "рабочий стол в Windows",
            "рабочий стол на Windows 11",
            "Windows 11 рабочий стол",
            "настройка удаленного доступа к рабочему столу",
            "удаленное управление рабочим столом",
            "AnyDesk",
            "TeamViewer",
            "Chrome Remote Desktop",
            "рабочий стол не загружается",
            "черный экран рабочего стола",
            "переключение рабочих столов",
            "создать виртуальный рабочий стол",
            "удалить ярлык с рабочего стола",
            "восстановить значки рабочего стола",
            "удалить удаленный рабочий стол",
            "подключение к удаленному рабочему столу",
            "настройка удалённого рабочего стола",
            "Remote Desktop",
            "RDP",
            "mstsc",
            "рабочий стол windows",
            "рабочий стол Windows 11",
            "стол windows",
            "ярлык на стол",
            "ярлык на рабочий стол",
            "значок на рабочем столе",
            "иконки рабочего стола",
            "экран рабочего стола",
            "режим рабочего стола",
            "настройка рабочего стола",
            "параметры рабочего стола",
            "персонализация рабочего стола",
            "панель задач",
            "рабочий стол 1920х1080",
            "стол 1920x1080",
            "обои на стол компьютера",
            "обои рабочий стол качество",
            "стола обои на экран",
            "стол обои на монитор",
            "мод на мебель",
            "мебель майнкрафт",
            "скачать мебель для майнкрафт",
        )
        for phrase in irrelevant:
            self.assertEqual(classify_query(phrase)["relevance"], "irrelevant", phrase)

    def test_software_filter_preserves_real_furniture_products(self):
        from scripts.planners.semantic_relevance import classify_query
        relevant = (
            "рабочий стол",
            "рабочий стол в мастерскую",
            "рабочий стол для компьютера",
            "рабочий стол в компьютерный кабинет",
            "стол для компьютера с тумбой",
            "компьютерный стол",
            "стол письменный",
            "стол компьютерный металлический",
            "стол для двух мониторов",
            "стол для геймеров",
            "стол с регулировкой высоты",
            "мебель для компьютерного кабинета",
            "офисный стол",
            "металлический рабочий стол",
        )
        for phrase in relevant:
            self.assertEqual(classify_query(phrase)["relevance"], "relevant", phrase)

    def test_seasonal_work_desk_is_classified_as_wallpaper(self):
        from scripts.planners.semantic_relevance import classify_query
        result = classify_query("новогодний рабочий стол")
        self.assertEqual(result["relevance"], "irrelevant")
        self.assertEqual(result["reason"], "desktop_wallpaper_context")


class SemanticAuditRegressionTests(unittest.TestCase):
    def test_small_kitchen_phrases_are_reviewed_without_excluding_clear_products(self):
        from scripts.planners.semantic_relevance import classify_query
        for phrase in ("маленькая кухня", "маленькие кухни", "узкая кухня"):
            self.assertEqual(classify_query(phrase)["relevance"], "relevant", phrase)
        self.assertEqual(classify_query("маленькая кухня угловая")["relevance"], "relevant")

    def test_blacklist_is_not_misread_as_black_furniture(self):
        from scripts.planners.semantic_relevance import classify_query
        for phrase in ("черных список кухня", "черный список на кухне", "черный список мебели"):
            self.assertEqual(classify_query(phrase)["relevance"], "irrelevant", phrase)
        for phrase in ("черная кухня", "черный кухонный стол", "черный стол"):
            self.assertEqual(classify_query(phrase)["relevance"], "relevant", phrase)

    def test_inflected_work_desk_and_kitchen_selection_queries_are_promoted(self):
        from scripts.planners.semantic_relevance import classify_query
        relevant = (
            "лучших рабочих столов", "рабочих столов для офиса",
            "какая кухня лучше", "какую кухню выбрать", "красивые кухни",
            "варианты кухни", "новая кухня",
            "высота кухни", "установленные кухни",
"кухни фото", "фото кухни",
        )
        for phrase in relevant:
            self.assertEqual(classify_query(phrase)["relevance"], "relevant", phrase)
        self.assertEqual(classify_query("качество кухни")["relevance"], "relevant")

    def test_food_media_measurement_and_people_queries_are_excluded(self):
        from scripts.planners.semantic_relevance import classify_query
        irrelevant = (
            "сколько грамм в столов", "столов ложка мл", "стол номер 5",
            "стол филиппин", "сидим за столом", "телефон на столе",
            "стол на 2027", "стол на 2027 год", "кухня блюда",
            "просто кухня рецепты", "кухня салатов", "кухни скачать",
            "кухня в хорошем качестве", "кухня хорошем качестве бесплатно",
            "мама на кухне", "жену на кухне", "девушка на кухне", "муж на кухне",
        )
        for phrase in irrelevant:
            self.assertEqual(classify_query(phrase)["relevance"], "irrelevant", phrase)

    def test_only_ambiguous_nonmarketplace_queries_remain_in_review(self):
        from scripts.planners.semantic_relevance import classify_query
        review = ("какой стол", "стол простой", "дом кухни", "метр кухни", "стол см")
        for phrase in review:
            result = classify_query(phrase)
            self.assertEqual(result["relevance"], "uncertain", phrase)
            self.assertEqual(result["segment"], "review", phrase)
        for phrase in ("авито кухни", "кухня озон"):
            self.assertEqual(classify_query(phrase)["relevance"], "irrelevant", phrase)
        self.assertEqual(classify_query("красивый стол")["relevance"], "relevant")
        self.assertEqual(classify_query("ремонт кухни")["relevance"], "irrelevant")

    def test_visual_product_research_and_package9_small_kitchen_review(self):
        from scripts.planners.semantic_relevance import classify_query
        relevant = (
            "фото стола", "кухни фото", "почему стол круглый", "круглый стол",
            "рабочий стол", "рабочий стол в мастерскую",
            "рабочий стол для компьютера", "компьютерный стол",
            "купить кухню", "купить стол", "дизайн кухни",
        )
        for phrase in relevant:
            self.assertEqual(classify_query(phrase)["relevance"], "relevant", phrase)
        self.assertEqual(classify_query("маленькая кухня")["relevance"], "relevant")
