"""Public pilot boundaries fail before source or scenario mutation."""

from unittest.mock import Mock

import pytest


def test_public_update_refuses_unverified_sector_before_mutation():
    from premise import NewDatabase

    owner = object.__new__(NewDatabase)
    owner.source_family = "uvek"
    owner.prepare_inventories = Mock(
        side_effect=AssertionError("Unexpected preparation")
    )
    with pytest.raises(ValueError, match="unsupported sectors.*external"):
        owner.update("external")
    owner.prepare_inventories.assert_not_called()


def test_uvek_constructor_requires_brightway_source():
    from premise import NewDatabase

    with pytest.raises(ValueError, match="requires source_type='brightway'"):
        NewDatabase(
            [], source_family="uvek", source_version="2026", source_type="ecospold"
        )


def test_uvek_cache_separates_biosphere_database_and_source_revision(monkeypatch):
    import bw2data as bd
    from premise import NewDatabase
    from premise.database.background import resolve_source_background

    owner = object.__new__(NewDatabase)
    owner.source_family = "uvek"
    owner.background = resolve_source_background("2026", family="uvek")
    owner.source = "same-source"
    owner.biosphere_name = "canonical-biosphere310"
    owner.keep_source_db_uncertainty = True
    metadata = {"modified": "first"}
    monkeypatch.setattr(bd, "databases", {owner.source: metadata})
    original = owner._database_cache_path(owner.source)
    owner.biosphere_name = "other-biosphere310"
    assert owner._database_cache_path(owner.source) != original
    owner.biosphere_name = "canonical-biosphere310"
    metadata["modified"] = "second"
    assert owner._database_cache_path(owner.source) != original


def test_incremental_update_passes_uvek_axes_to_the_shared_sector(monkeypatch):
    from premise import IncrementalDatabase
    from premise.database import new_database

    sector = Mock(side_effect=lambda scenario, *args: scenario)
    monkeypatch.setattr(new_database, "_update_biomass", sector)
    owner = object.__new__(IncrementalDatabase)
    owner.source_family = "uvek"
    owner.version = "2026"
    owner.system_model = "cutoff"
    owner.biosphere_version = "3.10"
    owner.gains_scenario = "CLE"
    owner.use_absolute_efficiency = False
    owner.scenarios = [{"model": "remind", "pathway": "SSP2-NPi", "year": 2050}]
    owner.prepare_inventories = Mock()
    owner._load_original_database = Mock(return_value=[])
    owner._store_updated_scenario = Mock()

    owner.update({"biomass": "biomass"})

    owner.prepare_inventories.assert_called_once_with(["biomass"])
    assert sector.call_count == 1
    assert sector.call_args.args[1:] == ("2026", "cutoff", "uvek", "3.10")
