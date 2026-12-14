"""Exercise workflow IDs through the public Python client."""

import io
import unittest
import urllib.error
from unittest.mock import patch

from spindle_client import SpindleClient


class WorkflowIdTests(unittest.TestCase):
    def test_status_history_and_signal_encode_ids_as_one_path_segment(self):
        with patch("urllib.request.urlopen") as open_url:
            open_url.return_value.__enter__.return_value.read.return_value = b"{}"
            client = SpindleClient()
            for label in ("night run", "ingest#2", "révision"):
                for method, verb, expected in (
                    (client.get_status, "GET", "status"),
                    (client.get_history, "GET", "history"),
                    (lambda id_: client.signal_workflow(id_, "finish", {}), "POST", "signal"),
                ):
                    with self.subTest(label=label, action=expected):
                        method(label)
                        request = open_url.call_args.args[0]
                        encoded = {
                            "night run": "night%20run",
                            "ingest#2": "ingest%232",
                            "révision": "r%C3%A9vision",
                        }[label]
                        self.assertEqual(request.selector, f"/api/v1/workflows/{encoded}/{expected}")
                        self.assertEqual(request.get_method(), verb)


    def test_http_error_releases_response_and_preserves_the_diagnostic(self):
        response = io.BytesIO(b"upstream unavailable")
        error = urllib.error.HTTPError(
            "http://localhost:5000/api/v1/metrics", 503, "Unavailable", {}, response
        )
        with patch("urllib.request.urlopen", side_effect=error):
            with self.assertRaisesRegex(RuntimeError, "HTTP 503: upstream unavailable") as caught:
                SpindleClient().get_metrics()
        self.assertIs(caught.exception.__cause__, error)
        self.assertTrue(response.closed)
