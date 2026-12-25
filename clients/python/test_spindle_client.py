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
                        open_url.return_value.__enter__.return_value.read.return_value = (
                            b"[]" if expected == "history" else b"{}"
                        )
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


class ResponseDecodingTests(unittest.TestCase):
    def test_malformed_payload_is_reported_as_a_spindle_api_error(self):
        client = SpindleClient()
        with patch("urllib.request.urlopen") as open_url:
            response = open_url.return_value.__enter__.return_value
            for payload in (b"{", b"\xff"):
                with self.subTest(payload=payload):
                    response.read.return_value = payload
                    with self.assertRaisesRegex(RuntimeError, "Invalid Spindle JSON response"):
                        client.get_metrics()
            response.read.return_value = b'{"ok":true}'
            self.assertEqual(client.get_metrics(), {"ok": True})


class StartResponseTests(unittest.TestCase):
    def test_start_requires_the_workflow_summary_object(self):
        client = SpindleClient()
        for payload in (b"[]", b"", b"null", b"42"):
            with self.subTest(payload=payload), patch("urllib.request.urlopen") as open_url:
                open_url.return_value.__enter__.return_value.read.return_value = payload
                with self.assertRaisesRegex(RuntimeError, "workflow start.*JSON object"):
                    client.start_workflow("import", "night run")

    def test_start_preserves_the_workflow_summary(self):
        summary = {"workflowId": "night run", "status": "Running"}
        with patch.object(SpindleClient, "_request", return_value=summary) as request:
            result = SpindleClient().start_workflow("import", "night run")
        self.assertEqual(request.call_args.args[:2], ("POST", "/api/v1/workflows/start"))
        self.assertIs(result, summary)


class StatusResponseTests(unittest.TestCase):
    def test_status_rejects_a_success_body_that_is_not_an_object(self):
        client = SpindleClient()
        for payload in (b"[]", b"", b"null", b"42"):
            with self.subTest(payload=payload), patch("urllib.request.urlopen") as open_url:
                open_url.return_value.__enter__.return_value.read.return_value = payload
                with self.assertRaisesRegex(RuntimeError, "workflow status.*JSON object"):
                    client.get_status("night run")

    def test_status_preserves_the_object(self):
        with patch("urllib.request.urlopen") as open_url:
            open_url.return_value.__enter__.return_value.read.return_value = b'{"status":"Running"}'
            self.assertEqual(SpindleClient().get_status("night run"), {"status": "Running"})


class HistoryResponseTests(unittest.TestCase):
    def test_get_history_rejects_a_success_body_that_is_not_an_event_list(self):
        client = SpindleClient()
        for payload in (b'{"error":"wrong endpoint"}', b"", b"null", b"[42]"):
            with self.subTest(payload=payload), patch("urllib.request.urlopen") as open_url:
                open_url.return_value.__enter__.return_value.read.return_value = payload
                with self.assertRaisesRegex(RuntimeError, "workflow history.*array of event objects"):
                    client.get_history("night run")

    def test_get_history_preserves_empty_and_nonempty_event_lists(self):
        client = SpindleClient()
        for payload, expected in ((b"[]", []), (b'[{"sequenceNumber":1}]', [{"sequenceNumber": 1}])):
            with self.subTest(payload=payload), patch("urllib.request.urlopen") as open_url:
                open_url.return_value.__enter__.return_value.read.return_value = payload
                self.assertEqual(client.get_history("night run"), expected)


class TelemetryResponseTests(unittest.TestCase):
    def test_metrics_and_topology_require_objects(self):
        client = SpindleClient()
        for fetch, endpoint in ((client.get_metrics, "metrics"),
                                (client.get_cluster_topology, "cluster topology")):
            for payload in (b"[]", b"", b"null", b"42"):
                with self.subTest(endpoint=endpoint, payload=payload), patch("urllib.request.urlopen") as open_url:
                    open_url.return_value.__enter__.return_value.read.return_value = payload
                    with self.assertRaisesRegex(RuntimeError, endpoint + ".*JSON object"):
                        fetch()

    def test_metrics_and_topology_accept_objects(self):
        with patch("urllib.request.urlopen") as open_url:
            open_url.return_value.__enter__.return_value.read.return_value = b'{"sample":1}'
            client = SpindleClient()
            self.assertEqual(client.get_metrics(), {"sample": 1})
            self.assertEqual(client.get_cluster_topology(), {"sample": 1})


class DeadlineTests(unittest.TestCase):
    def test_read_timeout_is_a_connection_error_with_original_cause(self):
        error = TimeoutError("socket read deadline")
        with patch("urllib.request.urlopen") as open_url:
            response = open_url.return_value.__enter__.return_value
            response.read.side_effect = error
            with self.assertRaisesRegex(ConnectionError, "timed out.*socket read deadline") as caught:
                SpindleClient().get_metrics()
        self.assertIs(caught.exception.__cause__, error)
        open_url.return_value.__exit__.assert_called_once()

class JsonNumberContractTests(unittest.TestCase):
    def test_unrepresentable_workflow_payload_rejected_before_send(self):
        client = SpindleClient()
        for value in (float("nan"),float("inf"),float("-inf")):
            for call in (lambda:client.start_workflow("import","w",input_data={"x":value}),
                         lambda:client.signal_workflow("w","done",{"nested":[value]})):
                with self.subTest(value=value), patch("urllib.request.urlopen") as request:
                    request.return_value.__enter__.return_value.read.return_value = b"{}"
                    with self.assertRaises(ValueError):
                        call()
                    request.assert_not_called()

    def test_nonfinite_response_numbers_fail_instead_of_leaking_into_metrics(self):
        with patch("urllib.request.urlopen") as request:
            response=request.return_value.__enter__.return_value
            for raw in (b'{"value":NaN}',b'{"value":Infinity}',b'{"value":-Infinity}',b'{"value":1e999}'):
                response.read.return_value=raw
                with self.assertRaisesRegex(RuntimeError,"Invalid Spindle JSON response"):
                    SpindleClient().get_metrics()
            response.read.return_value=b'{"value":1.25,"count":9007199254740993}'
            self.assertEqual(SpindleClient().get_metrics(),{"value":1.25,"count":9007199254740993})
