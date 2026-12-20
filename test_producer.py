"""Kiểm thử ngoại tuyến, không cần Kafka broker hay API key."""
import os
import runpy
import sys
import unittest
from unittest.mock import Mock, patch

import requests


class SearchTest(unittest.TestCase):
    def load(self, **env):
        kafka = Mock()
        with patch.dict(sys.modules, {"kafka": kafka, "kafka.errors": Mock()}), \
                patch.dict(os.environ, env, clear=True):
            return runpy.run_path("producer.py")

    @patch("time.sleep")
    @patch("requests.get")
    def test_cursor_cycle(self, get, sleep):
        app = self.load(BIGDATA_BLIPBIRD_KEY=" new ", TWITTERAPI_IO_KEY="old")
        producer = Mock()
        get.side_effect = [Mock(status_code=200, json=Mock(return_value={
            "tweets": [{"id": id_}], "has_next_page": True, "next_cursor": "same",
        })) for id_ in ("1", "2")]
        count = app["process_search_config"](
            {"keyword": "gpt", "topic": "gpt-2", "query_params": {"lang": "en"}},
            producer, 10,
        )
        self.assertEqual(count, 2)
        self.assertEqual(producer.send.call_count, 2)
        self.assertEqual(get.call_count, 2)
        self.assertEqual(get.call_args.args[0], "https://api.blipbird.com/twitter/tweet/advanced_search")
        self.assertEqual(get.call_args.kwargs["headers"]["X-API-Key"], "new")
        self.assertEqual(get.call_args.kwargs["params"]["cursor"], "same")
        self.assertIn("lang:en", get.call_args.kwargs["params"]["query"])
        self.assertFalse(get.call_args.kwargs["allow_redirects"])

    @patch("time.sleep")
    @patch("requests.get")
    def test_retired_key_never_retried(self, get, sleep):
        app = self.load(TWITTERAPI_IO_KEY="old")
        get.return_value = requests.Response()
        get.return_value.status_code = 410
        producer = Mock()
        count = app["process_search_config"]({"keyword": "x", "topic": "test"}, producer, 5)
        self.assertEqual(count, 0)
        producer.send.assert_not_called()
        get.assert_called_once()
        self.assertEqual(get.call_args.kwargs["headers"]["X-API-Key"], "old")
        self.assertTrue(get.call_args.args[0].startswith("https://api.twitterapi.io/"))

    @patch("requests.get")
    def test_empty_page(self, get):
        app = self.load(BIGDATA_BLIPBIRD_KEY="new")
        get.return_value.status_code = 200
        get.return_value.json.return_value = {"tweets": []}
        self.assertEqual(app["make_api_request"]({"query": "gpt"}), {"tweets": []})
