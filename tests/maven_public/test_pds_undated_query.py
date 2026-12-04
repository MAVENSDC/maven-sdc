'''
Tests for PPI collections with no start_date_time/stop_date_time fields
(config.ppi_undated_urls), such as maven.rose.raw:browse.bro.  These use a
fake PDS response, so no network access is needed.
'''
import os
import json
import datetime
import unittest
from unittest import mock
import pytz
from maven_utilities import constants
os.environ[constants.python_env] = 'testing'
from maven_public import utilities, config

BRO_URL = config.ppi_search_url + "maven.rose.raw:browse.bro%22"
RSR_URL = config.ppi_search_url + "maven.rose.raw:data.rsr%22"


def fake_ppi_page(timestamps):
    '''Build a PPI metadex JSON page shaped like the real browse.bro records
    (lowercase t in name/id, uppercase T in file_name/data_file, no date fields).'''
    docs = []
    for ts in timestamps:
        lower = ts.lower()
        docs.append({"id": "urn:nasa:pds:maven.rose.raw:browse.bro:mvn_rse_l0_bro_%s::1.0" % lower,
                     "name": "mvn_rse_l0_bro_%s" % lower,
                     "file_name": "mvn_rse_l0_bro_%s_v01_r00.xml" % ts,
                     "data_file": "mvn_rse_l0_bro_%s_v01_r00.pdf" % ts,
                     "slot": "/data/maven-rose-raw/browse/bro/%s/%s" % (ts[:4], ts[4:6])})
    body = json.dumps({"response": {"numFound": len(docs), "start": 0, "docs": docs}}, indent=1)
    page = mock.Mock()
    page.read.return_value = body.encode("utf-8")
    return page


class TestUndatedPpiQuery(unittest.TestCase):

    def setUp(self):
        window = mock.patch.multiple(utilities,
                                     public_release_window_date_start=datetime.datetime(2013, 12, 1, tzinfo=pytz.UTC),
                                     public_release_window_date_end=datetime.datetime(2025, 8, 15, tzinfo=pytz.UTC))
        window.start()
        self.addCleanup(window.stop)

    def test_bro_is_configured_as_undated(self):
        self.assertIn("maven.rose.raw:browse.bro%22", config.ppi_undated_urls)

    def test_undated_collection_uses_one_query_without_date_filter(self):
        page = fake_ppi_page(["20160219T213000", "20231124T201401"])
        with mock.patch.object(utilities, 'urlopen', return_value=page) as urlopen:
            results = utilities.walk_through_pds(BRO_URL, ppi=True)

        urlopen.assert_called_once_with(BRO_URL + config.ppi_suffix)
        self.assertNotIn("start_date_time", urlopen.call_args[0][0])
        self.assertEqual(sorted(results), ["mvn_rse_l0_bro_20160219T213000_v01_r00",
                                           "mvn_rse_l0_bro_20231124T201401_v01_r00"])

    def test_undated_collection_limited_to_release_window(self):
        # Window end is 2025-08-15; as with the monthly query, all of August 2025 is included
        page = fake_ppi_page(["20131130T235959",   # before window start
                              "20250825T023301",   # in the window-end month
                              "20250901T000001",   # after window
                              "20251203T151301"])  # after window
        with mock.patch.object(utilities, 'urlopen', return_value=page):
            results = utilities.walk_through_pds(BRO_URL, ppi=True)

        self.assertEqual(results, ["mvn_rse_l0_bro_20250825T023301_v01_r00"])

    def test_undated_results_parse_for_release(self):
        page = fake_ppi_page(["20231124T201401"])
        with mock.patch.object(utilities, 'urlopen', return_value=page):
            results = utilities.walk_through_pds(BRO_URL, ppi=True)

        self.assertEqual(utilities.PdsQueryMetadata._parse_file_name(results[0]),
                         ("mvn_rse_l0_bro_20231124T201401", (1, 0)))

    def test_undated_query_http_error_returns_empty(self):
        error = utilities.HTTPError(BRO_URL, 500, "error", None, None)
        with mock.patch.object(utilities, 'urlopen', side_effect=error):
            self.assertEqual(utilities.walk_through_pds(BRO_URL, ppi=True), [])

    def test_dated_collection_still_uses_monthly_date_filter(self):
        with mock.patch.object(utilities, 'urlopen', return_value=fake_ppi_page([])) as urlopen:
            utilities.walk_through_pds(RSR_URL, ppi=True)

        self.assertGreater(urlopen.call_count, 1)
        self.assertTrue(all("start_date_time" in c[0][0] for c in urlopen.call_args_list))


if __name__ == '__main__':
    unittest.main()
