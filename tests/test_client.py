import unittest
from unittest.mock import MagicMock
from datetime import datetime, timedelta, timezone

from appstoreconnect.api import APIError
from tap_appstore.client import AppStoreStream


class TestAppStoreStream(unittest.TestCase):
    def test_convert_date_valid(self):
        # Test a valid date string
        date_str = "2024-05-01"
        expected_result = "2024-05-01T00:00:00"
        result = AppStoreStream.convert_date(date_str)
        self.assertEqual(result, expected_result)

    def test_convert_date_empty(self):
        # Test an empty date string
        date_str = ""
        result = AppStoreStream.convert_date(date_str)
        self.assertIsNone(result)

    def test_convert_date_custom_format(self):
        # Test a valid date string with a custom format
        date_str = "01-05-2024"
        expected_result = "2024-05-01T00:00:00"
        result = AppStoreStream.convert_date(date_str, date_format="%d-%m-%Y")
        self.assertEqual(result, expected_result)


@unittest.mock.patch('tenacity.nap.time.sleep', return_value=None)
class TestGetReport(unittest.TestCase):
    """Tests for the _get_report method error handling."""

    def setUp(self):
        """Create a mock stream instance for testing."""
        self.mock_stream = MagicMock(spec=AppStoreStream)
        self.mock_stream.date_format = '%Y-%m-%d'
        self.mock_stream.server_errors_on_recent_dates_mean_unpublished = True
        self.mock_stream.api = MagicMock()
        self.test_date = datetime(2024, 1, 15)

    def _call_get_report(self, download_side_effect):
        """Helper to call _get_report with mocked download_data."""
        self.mock_stream.download_data.side_effect = download_side_effect
        # Call the undecorated method directly to avoid retry delays
        return AppStoreStream._get_report.__wrapped__(self.mock_stream, self.test_date)

    def test_get_report_success(self, mock_sleep):
        """Test successful report download."""
        expected_data = "header1\theader2\nvalue1\tvalue2"
        self.mock_stream.download_data.return_value = expected_data
        result = AppStoreStream._get_report.__wrapped__(self.mock_stream, self.test_date)
        self.assertEqual(result, expected_data)

    def test_get_report_no_data_for_date(self, mock_sleep):
        """Test APIError 'There were no... for the date specified.' returns None."""
        error = APIError("There were no sales for the date specified.")
        result = self._call_get_report(error)
        self.assertIsNone(result)

    def test_get_report_not_available_yet(self, mock_sleep):
        """Test APIError 'Report is not available yet' returns None."""
        error = APIError("Report is not available yet")
        result = self._call_get_report(error)
        self.assertIsNone(result)

    def test_get_report_bearer_token_error_is_raised(self, mock_sleep):
        """Test APIError with bearer token message is raised for the retry to handle."""
        error = APIError("Provide a properly configured and signed bearer token")
        with self.assertRaises(APIError) as ctx:
            self._call_get_report(error)
        self.assertIn("bearer token", str(ctx.exception))

    def test_get_report_agreement_error_is_raised(self, mock_sleep):
        """Test APIError with agreement message is raised for the retry to handle."""
        error = APIError("This request requires an in-effect agreement that has not been signed")
        with self.assertRaises(APIError) as ctx:
            self._call_get_report(error)
        self.assertIn("agreement", str(ctx.exception))

    def test_get_report_other_api_error_is_raised(self, mock_sleep):
        """Test other APIError messages are raised unchanged."""
        error = APIError("Some other API error")
        with self.assertRaises(APIError) as ctx:
            self._call_get_report(error)
        self.assertEqual(str(ctx.exception), "Some other API error")

    def test_api_errors_are_retried(self, mock_sleep):
        """Test that APIError triggers retry behavior."""
        # Simulate: first 2 calls raise API error, third call succeeds
        api_error = APIError("Some API error")
        expected_data = "header1\theader2\nvalue1\tvalue2"

        call_count = 0
        def side_effect(*args, **kwargs):
            nonlocal call_count
            call_count += 1
            if call_count < 3:
                raise api_error
            return expected_data

        self.mock_stream.download_data.side_effect = side_effect

        # Call the decorated method (with retry) - not __wrapped__
        result = AppStoreStream._get_report(self.mock_stream, self.test_date)

        self.assertEqual(result, expected_data)
        self.assertEqual(call_count, 3)  # Retried twice before succeeding

    def test_bugs_are_not_retried(self, mock_sleep):
        """Test that an error that isn't Apple's, the network's or a damaged download fails at once."""
        self.mock_stream.download_data.side_effect = KeyError("vendorNumber")
        with self.assertRaises(KeyError):
            AppStoreStream._get_report(self.mock_stream, self.test_date)
        self.assertEqual(self.mock_stream.download_data.call_count, 1)

    def test_retries_give_up_with_the_original_error(self, mock_sleep):
        """Test that after the last attempt the original APIError is raised, not tenacity's wrapper."""
        self.mock_stream.download_data.side_effect = APIError("Service unavailable")
        with self.assertRaisesRegex(APIError, "Service unavailable"):
            AppStoreStream._get_report(self.mock_stream, self.test_date)
        self.assertEqual(self.mock_stream.download_data.call_count, 5)

    @staticmethod
    def _utc_today():
        return datetime.now(timezone.utc).date()

    def _server_error(self):
        return APIError("An unexpected error occurred on the server side.", "500")

    def test_500_for_today_ends_the_walk_without_retrying(self, mock_sleep):
        self.mock_stream.download_data.side_effect = self._server_error()
        result = AppStoreStream._get_report(self.mock_stream, self._utc_today())
        self.assertIsNone(result)
        self.assertEqual(self.mock_stream.download_data.call_count, 1)

    def test_500_for_yesterday_ends_the_walk_without_retrying(self, mock_sleep):
        self.mock_stream.download_data.side_effect = self._server_error()
        yesterday = datetime.now(timezone.utc) - timedelta(days=1)
        result = AppStoreStream._get_report(self.mock_stream, yesterday)
        self.assertIsNone(result)
        self.assertEqual(self.mock_stream.download_data.call_count, 1)

    def test_500_for_a_naive_datetime_yesterday_ends_the_walk(self, mock_sleep):
        self.mock_stream.download_data.side_effect = self._server_error()
        yesterday = datetime.combine(self._utc_today() - timedelta(days=1), datetime.min.time())
        self.assertIsNone(AppStoreStream._get_report(self.mock_stream, yesterday))
        self.assertEqual(self.mock_stream.download_data.call_count, 1)

    def test_500_for_two_days_ago_is_retried_then_raised(self, mock_sleep):
        self.mock_stream.download_data.side_effect = self._server_error()
        two_days_ago = self._utc_today() - timedelta(days=2)
        with self.assertRaises(APIError):
            AppStoreStream._get_report(self.mock_stream, two_days_ago)
        self.assertEqual(self.mock_stream.download_data.call_count, 5)

    def test_401_for_yesterday_is_raised(self, mock_sleep):
        self.mock_stream.download_data.side_effect = APIError("Provide a properly configured and signed bearer token", "401")
        yesterday = self._utc_today() - timedelta(days=1)
        with self.assertRaises(APIError):
            AppStoreStream._get_report.__wrapped__(self.mock_stream, yesterday)

    def test_500_for_today_is_raised_when_the_stream_opts_out(self, mock_sleep):
        self.mock_stream.server_errors_on_recent_dates_mean_unpublished = False
        self.mock_stream.download_data.side_effect = self._server_error()
        with self.assertRaises(APIError):
            AppStoreStream._get_report.__wrapped__(self.mock_stream, self._utc_today())

    def test_error_without_a_status_code_for_today_is_raised(self, mock_sleep):
        self.mock_stream.download_data.side_effect = APIError("Some other API error")
        with self.assertRaises(APIError):
            AppStoreStream._get_report.__wrapped__(self.mock_stream, self._utc_today())


if __name__ == "__main__":
    unittest.main()
