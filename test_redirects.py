import unittest
from threading import Event
from unittest.mock import Mock, patch

from mwscrape.scrape import (
    CHECKPOINT_VERSION, configure_cppreference_listing, flock, read_api,
    process_pages, redirects_to, RemoteRequestAborted, RemoteRequestStop,
    resume_start_page, retry_after_hint,
)


class ResumeCheckpointTests(unittest.TestCase):
    def test_legacy_checkpoint_replays_from_start(self):
        self.assertEqual(
            resume_start_page({"last_page_name": "prefetched but unfinished"}),
            (None, True),
        )

    def test_completed_checkpoint_and_explicit_start(self):
        session = {"checkpoint_version": CHECKPOINT_VERSION,
                   "last_page_name": "completed"}
        self.assertEqual(resume_start_page(session), ("completed", False))
        self.assertEqual(resume_start_page(session, "chosen"), ("chosen", False))

    def test_parallel_checkpoint_stops_before_failed_prefetched_page(self):
        pages = [Mock(name="first"), Mock(name="second"), Mock(name="third")]
        for page, title in zip(pages, ("first", "second", "third")):
            page.name = title
        processed = []
        checkpoint = []
        later_done = Event()

        def process(page):
            if page.name == "second":
                later_done.wait(timeout=2)
                raise RuntimeError("rate limited")
            processed.append(page.name)
            if page.name == "third":
                later_done.set()

        with self.assertRaisesRegex(RuntimeError, "rate limited"):
            process_pages(pages, process, checkpoint.append, workers=3)
        self.assertIn("third", processed)
        self.assertEqual(checkpoint, ["first"])

    def test_sequential_checkpoint_after_processing(self):
        pages = [Mock(), Mock()]
        pages[0].name = "first"
        pages[1].name = "second"
        steps = []
        process_pages(pages, lambda page: steps.append("process " + page.name),
                      lambda title: steps.append("checkpoint " + title))
        self.assertEqual(steps, ["process first", "checkpoint first",
                                 "process second", "checkpoint second"])


class RemoteRequestStopTests(unittest.TestCase):
    def test_first_remote_hard_stop_prevents_later_requests(self):
        stop = RemoteRequestStop()
        stop.check()
        stop.stop(429)
        stop.stop(403)
        with self.assertRaisesRegex(RemoteRequestAborted, "HTTP 429"):
            stop.check()

    def test_parallel_workers_leave_gap_free_checkpoint_after_hard_stop(self):
        stop = RemoteRequestStop()
        triggered = Event()
        pages = [Mock() for _ in range(4)]
        for page, title in zip(pages, ("first", "second", "third", "fourth")):
            page.name = title
        checkpoint = []
        requests_after_stop = []

        def process(page):
            if page.name == "third":
                stop.stop(429)
                triggered.set()
                raise RuntimeError("HTTP 429")
            if page.name in {"first", "second"}:
                self.assertTrue(triggered.wait(2))
            if page.name != "first":
                stop.check()
            if page.name == "fourth":
                requests_after_stop.append(page.name)

        with self.assertRaises(RemoteRequestAborted):
            process_pages(pages, process, checkpoint.append, workers=3)
        self.assertEqual(checkpoint, ["first"])
        self.assertEqual(requests_after_stop, [])


class RetryAfterTests(unittest.TestCase):
    def test_seconds_and_http_date_are_normalized(self):
        self.assertEqual(retry_after_hint({"Retry-After": " 120 "}), "120 seconds")
        self.assertEqual(
            retry_after_hint({"Retry-After": "Wed, 21 Oct 2026 12:00:00 GMT"}),
            "2026-10-21T12:00:00+00:00",
        )

    def test_invalid_or_multiline_header_is_not_logged(self):
        self.assertIsNone(retry_after_hint({"Retry-After": "soon\nunsafe"}))
        self.assertIsNone(retry_after_hint({"Retry-After": "9" * 100}))


class CppreferenceListingTests(unittest.TestCase):
    def test_reorders_image_fields_without_dropping_them(self):
        pages = Mock()
        pages.args = {}
        with patch("mwscrape.scrape.mwclient.listing.List.load_chunk", return_value="chunk") as load:
            self.assertIs(configure_cppreference_listing(pages), pages)
            self.assertEqual(pages.load_chunk(), "chunk")
        self.assertEqual(
            pages.args["iiprop"],
            "url|timestamp|user|comment|size|sha1|metadata|archivename",
        )
        load.assert_called_once_with(pages)


class RedirectsToTests(unittest.TestCase):
    def test_normalized_source_with_non_breaking_space(self):
        site = Mock()
        site.api.return_value = {
            "query": {
                "normalized": [{
                    "from": "Сталактитовая пещера\N{NO-BREAK SPACE}Сорек",
                    "to": "Сталактитовая пещера Сорек",
                }],
                "redirects": [{
                    "from": "Сталактитовая пещера Сорек",
                    "to": "Долина Сорек",
                    "tofragment": "Сталактитовая пещера",
                }],
            }
        }
        with patch("mwscrape.scrape.mwclient.page.Page") as page:
            result = redirects_to(site, "Сталактитовая пещера\N{NO-BREAK SPACE}Сорек")
        page.assert_called_once_with(site, "Долина Сорек")
        self.assertEqual(result.page, page.return_value)
        self.assertEqual(result.fragment, "Сталактитовая пещера")

    def test_unmatched_redirect_still_returns_none(self):
        site = Mock()
        site.api.return_value = {
            "query": {"redirects": [{"from": "Другая", "to": "Цель"}]}
        }
        with patch("mwscrape.scrape.mwclient.page.Page") as page:
            self.assertIsNone(redirects_to(site, "Исходная"))
        page.assert_not_called()

    def test_empty_redirect_target_is_treated_as_source_page(self):
        site = Mock()
        site.api.return_value = {
            "query": {"redirects": [{
                "from": "Лурье, Соломон", "to": "",
                "tofragment": "REDIRECT Лурье, Шеур-Залман",
            }]}
        }
        with patch("mwscrape.scrape.mwclient.page.Page") as page:
            self.assertIsNone(redirects_to(site, "Лурье, Соломон"))
        page.assert_not_called()


class FlockTests(unittest.TestCase):
    def test_error_inside_lock_is_not_silenced(self):
        import os
        import tempfile

        with tempfile.TemporaryDirectory() as directory:
            path = os.path.join(directory, "lock")
            with self.assertRaisesRegex(OSError, "API unavailable"):
                with flock(path):
                    raise OSError("API unavailable")

    def test_competing_lock_exits(self):
        import os
        import tempfile

        with tempfile.TemporaryDirectory() as directory:
            path = os.path.join(directory, "lock")
            with flock(path):
                with self.assertRaises(SystemExit):
                    with flock(path):
                        pass


class ReadApiTests(unittest.TestCase):
    def test_cppreference_uses_get_for_read_only_api(self):
        site = Mock(host="en.cppreference.com")
        read_api(site, "query", meta="siteinfo")
        site.api.assert_called_once_with(
            "query", meta="siteinfo", http_method="GET")

    def test_other_sites_keep_default_method(self):
        site = Mock(host="example.org")
        read_api(site, "query", meta="siteinfo")
        site.api.assert_called_once_with("query", meta="siteinfo")


if __name__ == "__main__":
    unittest.main()
