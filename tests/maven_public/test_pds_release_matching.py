'''
Tests for PdsQueryMetadata.generate(), which matches files released on the PDS
against ScienceFilesMetadata records.  walk_through_pds() is mocked, so no
network access is needed.
'''
import os
import unittest
from unittest import mock
from maven_utilities import constants
os.environ[constants.python_env] = 'testing'

from maven_database.models import ScienceFilesMetadata
from maven_public import utilities, config
from tests.maven_test_utilities import db_utils

DIR_PATH = '/maven/data/sci/rse/l0'
PDS_FILES = ['mvn_rse_l0_bro_20160219T213000_v01_r00',   # oldest file in the collection
             'mvn_rse_l0_bro_20160219T220000_v01_r00',
             'mvn_rse_l0_bro_20231124T201401_v01_r00']


class TestPdsReleaseMatching(unittest.TestCase):

    def setUp(self):
        for base in PDS_FILES:
            for ext in ('pdf', 'xml'):
                db_utils.insert_science_files_metadata(file_name='%s.%s' % (base, ext),
                                                       dir_path=DIR_PATH,
                                                       instrument='rse',
                                                       level='l0',
                                                       version=1,
                                                       revision=0,
                                                       extension=ext)

    def tearDown(self):
        db_utils.delete_data(ScienceFilesMetadata)

    def released_paths(self, pds_files):
        generator = utilities.PdsQueryMetadata(config.ppi_search_url,
                                               ["maven.rose.raw:browse.bro%22"],
                                               ppi=True)
        with mock.patch.object(utilities, 'walk_through_pds', return_value=list(pds_files)):
            return set(generator.generate())

    def test_every_pds_file_is_released_including_the_oldest(self):
        released = self.released_paths(PDS_FILES)

        expected = {os.path.join(DIR_PATH, '%s.%s' % (base, ext))
                    for base in PDS_FILES for ext in ('pdf', 'xml')}
        self.assertEqual(released, expected)

    def test_oldest_file_is_released(self):
        released = self.released_paths(PDS_FILES)

        self.assertIn(os.path.join(DIR_PATH, PDS_FILES[0] + '.pdf'), released)
        self.assertIn(os.path.join(DIR_PATH, PDS_FILES[0] + '.xml'), released)

    def test_single_file_collection_is_released(self):
        released = self.released_paths(PDS_FILES[:1])

        self.assertEqual(released, {os.path.join(DIR_PATH, PDS_FILES[0] + '.pdf'),
                                    os.path.join(DIR_PATH, PDS_FILES[0] + '.xml')})

    def test_files_not_on_pds_are_not_released(self):
        released = self.released_paths(PDS_FILES[1:])

        self.assertNotIn(os.path.join(DIR_PATH, PDS_FILES[0] + '.pdf'), released)
        self.assertNotIn(os.path.join(DIR_PATH, PDS_FILES[0] + '.xml'), released)


if __name__ == '__main__':
    unittest.main()
