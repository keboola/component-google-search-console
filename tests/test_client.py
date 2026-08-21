import unittest
import mock

from google_search_console.client import GoogleSearchConsoleClient, CONNECTION_RETRY_TRIES

SAMPLE_RESPONSE = {"rows": [{"keys": ["some-query"], "clicks": 1, "impressions": 2}]}
SAMPLE_SITEMAPS_RESPONSE = {"sitemap": [{"path": "https://example.com/sitemap.xml"}]}


def _build_client():
    """Client with a mocked out discovery service, so no HTTP call is made on construction."""
    with mock.patch("google_search_console.client.discovery.build") as build:
        build.return_value = mock.MagicMock()
        return GoogleSearchConsoleClient(credentials=mock.MagicMock())


@mock.patch("retry.api.time.sleep", return_value=None)
class TestTransientConnectionRetry(unittest.TestCase):
    """Regression tests for the retry on socket level connection failures.

    A "[Errno 104] Connection reset by peer" from the underlying HTTP transport used to propagate as an
    unhandled exception and fail the whole job. It is now retried a bounded number of times and re-raised
    unchanged if the connection keeps failing, so a persistent outage still fails loudly.
    """

    def test_search_analytics_successful_request_is_not_retried(self, mock_sleep):
        client = _build_client()
        execute = client.service.searchanalytics.return_value.query.return_value.execute
        execute.return_value = SAMPLE_RESPONSE

        result = client._execute_search_analytics_request(client.service, "https://example.com", {})

        self.assertEqual(SAMPLE_RESPONSE, result)
        self.assertEqual(1, execute.call_count)
        self.assertFalse(mock_sleep.called)

    def test_search_analytics_connection_reset_is_retried_and_re_raised(self, mock_sleep):
        client = _build_client()
        execute = client.service.searchanalytics.return_value.query.return_value.execute
        execute.side_effect = ConnectionResetError(104, "Connection reset by peer")

        with self.assertRaises(ConnectionResetError):
            client._execute_search_analytics_request(client.service, "https://example.com", {})

        self.assertEqual(CONNECTION_RETRY_TRIES, execute.call_count)
        self.assertTrue(mock_sleep.called)

    def test_search_analytics_connection_reset_recovers_on_retry(self, mock_sleep):
        client = _build_client()
        execute = client.service.searchanalytics.return_value.query.return_value.execute
        execute.side_effect = [ConnectionResetError(104, "Connection reset by peer"), SAMPLE_RESPONSE]

        result = client._execute_search_analytics_request(client.service, "https://example.com", {})

        self.assertEqual(SAMPLE_RESPONSE, result)
        self.assertEqual(2, execute.call_count)

    def test_search_analytics_other_exceptions_are_not_retried(self, mock_sleep):
        client = _build_client()
        execute = client.service.searchanalytics.return_value.query.return_value.execute
        execute.side_effect = ValueError("unrelated failure")

        with self.assertRaises(ValueError):
            client._execute_search_analytics_request(client.service, "https://example.com", {})

        self.assertEqual(1, execute.call_count)

    def test_sitemaps_successful_request_is_not_retried(self, mock_sleep):
        client = _build_client()
        execute = client.service.sitemaps.return_value.list.return_value.execute
        execute.return_value = SAMPLE_SITEMAPS_RESPONSE

        result = client._get_sitemaps_data("https://example.com")

        self.assertEqual(SAMPLE_SITEMAPS_RESPONSE["sitemap"], result)
        self.assertEqual(1, execute.call_count)
        self.assertFalse(mock_sleep.called)

    def test_sitemaps_connection_reset_is_retried_and_re_raised(self, mock_sleep):
        client = _build_client()
        execute = client.service.sitemaps.return_value.list.return_value.execute
        execute.side_effect = ConnectionResetError(104, "Connection reset by peer")

        with self.assertRaises(ConnectionResetError):
            client._get_sitemaps_data("https://example.com")

        self.assertEqual(CONNECTION_RETRY_TRIES, execute.call_count)
        self.assertTrue(mock_sleep.called)

    def test_sitemaps_connection_reset_recovers_on_retry(self, mock_sleep):
        client = _build_client()
        execute = client.service.sitemaps.return_value.list.return_value.execute
        execute.side_effect = [ConnectionResetError(104, "Connection reset by peer"), SAMPLE_SITEMAPS_RESPONSE]

        result = client._get_sitemaps_data("https://example.com")

        self.assertEqual(SAMPLE_SITEMAPS_RESPONSE["sitemap"], result)
        self.assertEqual(2, execute.call_count)

    def test_sitemaps_other_exceptions_are_not_retried(self, mock_sleep):
        client = _build_client()
        execute = client.service.sitemaps.return_value.list.return_value.execute
        execute.side_effect = ValueError("unrelated failure")

        with self.assertRaises(ValueError):
            client._get_sitemaps_data("https://example.com")

        self.assertEqual(1, execute.call_count)


if __name__ == "__main__":
    unittest.main()
