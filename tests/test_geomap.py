import unittest

from premise.geomap import (
    Geomap,
    _load_additional_mapping,
    _load_constants,
    _load_topology,
)


def test_country_conversion_preserves_namibia_iso_code():
    from country_converter import convert

    # "NA" is a country code, not a missing CSV value. Exercise the dependency's
    # parser because pandas upgrades can otherwise break every country lookup.
    assert convert("NA", src="ISO2", to="name_short") == "Namibia"
    assert convert("Namibia", to="ISO2") == "NA"


class TestGeomap(unittest.TestCase):
    def setUp(self):
        # This is a setup function that runs before each test.
        self.geomap = Geomap("image")

    def test_load_constants(self):
        constants = self.geomap.load_constants()
        self.assertIsInstance(constants, dict)
        self.assertIn("SUPPORTED_MODELS", constants)

    def test_fetch_topology_valid_model(self):
        topology = self.geomap.fetch_topology("image")
        self.assertIsNotNone(topology)
        self.assertIsInstance(topology, dict)

    def test_fetch_topology_invalid_model(self):
        # Assumes 'invalid_model' does not have a corresponding topology file.
        with self.assertRaises(FileNotFoundError):
            self.geomap.fetch_topology("invalid_model")

    def test_geography_sources_are_cached_with_isolated_instance_copies(self):
        _load_constants.cache_clear()
        _load_topology.cache_clear()
        _load_additional_mapping.cache_clear()

        first = Geomap("image")
        second = Geomap("image")

        self.assertEqual(_load_constants.cache_info().misses, 1)
        self.assertEqual(_load_topology.cache_info().misses, 2)
        self.assertEqual(_load_additional_mapping.cache_info().misses, 1)
        self.assertIsNot(first.constants, second.constants)
        self.assertIsNot(first.topology, second.topology)
        self.assertIsNot(first.additional_mappings, second.additional_mappings)

        first.constants["test-only"] = True
        first.topology["test-only"] = []
        first.additional_mappings["test-only"] = {}
        self.assertNotIn("test-only", second.constants)
        self.assertNotIn("test-only", second.topology)
        self.assertNotIn("test-only", second.additional_mappings)

    def test_iam_to_ecoinvent_location_valid(self):
        locations = self.geomap.iam_to_ecoinvent_location("WEU")
        self.assertIsInstance(locations, list)
        self.assertGreater(len(locations), 0)

    def test_iam_to_ecoinvent_location_invalid(self):
        assert self.geomap.iam_to_ecoinvent_location("foo") == []

    def test_ecoinvent_to_iam_location_valid(self):
        iam_location = self.geomap.ecoinvent_to_iam_location("FR")
        self.assertIsInstance(iam_location, str)

    def test_ecoinvent_to_iam_location_invalid(self):
        with self.assertRaises(KeyError):
            self.geomap.ecoinvent_to_iam_location("foo")

    def test_ecoinvent_to_iam_location_recognizes_image_japan_region(self):
        self.geomap = Geomap("image")
        self.assertEqual(self.geomap.ecoinvent_to_iam_location("JAP"), "JAP")

    def test_resolve_multiple_iam_regions(self):
        self.geomap = Geomap("remind")
        iam_locations = ["EUR", "NEU"]
        location = "CH"
        resolved = self.geomap.resolve_multiple_iam_regions(iam_locations, location)
        self.assertIn(resolved, iam_locations)

    def test_map_ecoinvent_to_iam(self):
        iam_locations = self.geomap.map_ecoinvent_to_iam("IT")
        self.assertIsInstance(iam_locations, list)
        self.assertGreater(len(iam_locations), 0)
        assert len(iam_locations) == 1
        assert iam_locations[0] == "WEU"

    def test_find_iam_regions(self):
        iam_locations = self.geomap.find_iam_regions("BR")
        self.assertIsInstance(iam_locations, list)
        assert len(iam_locations) == 1, iam_locations
        assert iam_locations[0] == "BRA", iam_locations


def test_message_legacy_uvek_locations_use_declared_representative_lookups():
    geo = Geomap("message")
    for source, expected in {"CPA": "CHN", "ERCOT": "NAM", "LBFAC32": "WEU"}.items():
        assert geo.ecoinvent_to_iam_location(source) == expected
        assert expected in geo.iam_regions


def test_image_legacy_uvek_locations_use_declared_representative_lookups():
    geo = Geomap("image")
    for source, expected in {
        "CPA": "CHN",
        "ERCOT": "USA",
        "LBFAC32": "WEU",
        "US-SPP": "USA",
        "EEU": "CEU",
    }.items():
        assert geo.ecoinvent_to_iam_location(source) == expected
        assert expected in geo.iam_regions


def test_remind_eu_legacy_uvek_locations_use_existing_regional_equivalences():
    geo = Geomap("remind-eu")
    assert geo.ecoinvent_to_iam_location("CPA") == geo.ecoinvent_to_iam_location("CN")
    assert geo.ecoinvent_to_iam_location("LBFAC32") == geo.ecoinvent_to_iam_location(
        "Europe without Switzerland"
    )
    for location in ("ERCOT", "MRO", "NPCC", "US-SPP"):
        assert geo.ecoinvent_to_iam_location(location) == "USA"


# This allows the test to be run from the command line via `python test_geomap.py`
if __name__ == "__main__":
    unittest.main()
