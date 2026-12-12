from __future__ import annotations

import datetime as dt
import unittest
from types import SimpleNamespace
from unittest.mock import patch

import tests.test_env  # noqa: F401

from app.providers.nightscout import (
    NightscoutError,
    NightscoutNoRecentDataError,
    _PinnedAddressAdapter,
    _request_entries,
    fetch_nightscout_glucose,
    normalize_base_url,
    normalize_entries,
    test_connection,
)
from app.secrets import encrypt_secret
import requests


class NightscoutProviderTests(unittest.TestCase):
    def test_normalize_base_url_strips_trailing_slash(self):
        self.assertEqual(
            normalize_base_url("https://demo.example.com/"),
            "https://demo.example.com",
        )

    def test_normalize_base_url_rejects_embedded_credentials_and_query(self):
        for value in (
            "https://user:password@demo.example.com",
            "https://demo.example.com?token=secret",
            "https://demo.example.com#fragment",
        ):
            with self.subTest(value=value), self.assertRaises(NightscoutError):
                normalize_base_url(value)

    def test_request_refuses_to_send_a_token_over_http(self):
        with self.assertRaisesRegex(NightscoutError, "HTTPS"):
            _request_entries("http://demo.example.com", "secret-token", {"count": 10})

    @patch("app.providers.nightscout.socket.getaddrinfo", return_value=[(2, 1, 6, "", ("127.0.0.1", 443))])
    @patch("app.providers.nightscout.requests.Session.get")
    def test_request_rejects_private_hosts_before_connecting(self, mock_get, _mock_dns):
        with self.assertRaises(NightscoutError):
            _request_entries("https://demo.example.com", "secret-token", {"count": 10})
        mock_get.assert_not_called()

    @patch("app.providers.nightscout.socket.getaddrinfo", return_value=[(2, 1, 6, "", ("8.8.8.8", 443))])
    @patch("app.providers.nightscout.requests.Session.get")
    def test_request_keeps_token_out_of_url_parameters(self, mock_get, _mock_dns):
        mock_get.return_value = SimpleNamespace(status_code=200, json=lambda: [])

        self.assertEqual(_request_entries("https://demo.example.com", "secret-token", {"count": 10}), [])

        _, request_kwargs = mock_get.call_args
        self.assertEqual(request_kwargs["headers"]["Authorization"], "Bearer secret-token")
        self.assertNotIn("token", request_kwargs["params"])
        self.assertEqual(request_kwargs["headers"]["Host"], "demo.example.com")
        self.assertFalse(request_kwargs["allow_redirects"])

    @patch("app.providers.nightscout.socket.getaddrinfo", return_value=[(2, 1, 6, "", ("8.8.8.8", 443))])
    @patch("app.providers.nightscout.requests.Session.get")
    def test_request_rejects_redirects(self, mock_get, _mock_dns):
        mock_get.return_value = SimpleNamespace(status_code=302)

        with self.assertRaisesRegex(NightscoutError, "redirection"):
            _request_entries("https://demo.example.com", None, {"count": 10})

    def test_https_adapter_pins_ip_and_preserves_hostname_verification(self):
        adapter = _PinnedAddressAdapter("demo.example.com", "8.8.8.8")
        request = requests.Request("GET", "https://demo.example.com/api/v1/entries.json").prepare()

        with patch.object(adapter.poolmanager, "connection_from_host", return_value=object()) as get_connection:
            adapter.get_connection_with_tls_context(request, True)

        kwargs = get_connection.call_args.kwargs
        self.assertEqual(get_connection.call_args.args[0], "8.8.8.8")
        self.assertEqual(kwargs["pool_kwargs"]["server_hostname"], "demo.example.com")
        self.assertEqual(kwargs["pool_kwargs"]["assert_hostname"], "demo.example.com")

    def test_normalize_entries_filters_invalid_rows(self):
        start = dt.datetime(2026, 7, 9, 8, 0, tzinfo=dt.timezone.utc)
        end = dt.datetime(2026, 7, 9, 8, 10, tzinfo=dt.timezone.utc)
        entries = [
            {"sgv": 121, "dateString": "2026-07-09T08:01:00+00:00", "direction": "Flat", "type": "sgv"},
            {"sgv": None, "date": 1_751_849_400_000, "type": "sgv"},
            {"mbg": 110, "date": 1_751_849_500_000, "type": "mbg"},
            {"sgv": 130, "dateString": "2026-07-09T08:06:00+00:00", "type": "sgv"},
            {"sgv": 140, "date": 1_751_849_900_000, "type": "note"},
        ]

        points = normalize_entries(entries, start=start, end=end)

        self.assertEqual(len(points), 2)
        self.assertEqual(points[0]["glucose"], 121.0)
        self.assertEqual(points[1]["trend"], None)

    def test_fetch_nightscout_glucose_raises_when_no_points(self):
        user = SimpleNamespace(
            nightscout_credentials=SimpleNamespace(
                base_url="https://demo.example.com/",
                read_token_encrypted=encrypt_secret("read-token"),
            )
        )
        start = dt.datetime(2026, 7, 9, 8, 0, tzinfo=dt.timezone.utc)
        end = dt.datetime(2026, 7, 9, 8, 10, tzinfo=dt.timezone.utc)

        with patch("app.providers.nightscout._request_entries", return_value=[]):
            with self.assertRaises(NightscoutNoRecentDataError):
                fetch_nightscout_glucose(user, start, end)

    def test_connection_warns_when_nightscout_has_no_recent_data(self):
        user = SimpleNamespace(
            nightscout_credentials=SimpleNamespace(
                base_url="https://demo.example.com",
                read_token_encrypted=None,
            )
        )

        with patch(
            "app.providers.nightscout.fetch_nightscout_glucose",
            side_effect=NightscoutNoRecentDataError("Connexion établie, aucune donnée récente."),
        ):
            result = test_connection(user)

        self.assertTrue(result.ok)
        self.assertEqual(result.status, "warn")
        self.assertIn("aucune donnée récente", result.message)

    def test_test_connection_formats_latest_value(self):
        user = SimpleNamespace(
            nightscout_credentials=SimpleNamespace(
                base_url="https://demo.example.com",
                read_token_encrypted=None,
            )
        )
        points = [
            {
                "timestamp": dt.datetime(2026, 7, 9, 8, 5, tzinfo=dt.timezone.utc),
                "glucose": 143.0,
                "trend": "Flat",
                "source": "nightscout",
                "raw": {},
            }
        ]

        with patch("app.providers.nightscout.fetch_nightscout_glucose", return_value=points):
            result = test_connection(user)

        self.assertTrue(result.ok)
        self.assertEqual(result.status, "ok")
        self.assertIn("143 mg/dL", result.message)


if __name__ == "__main__":
    unittest.main()
