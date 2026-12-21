"""Tests for AirView site queries and the shared selection strategy."""

import os
import unittest
from pathlib import Path
from unittest.mock import patch

from airview_loader import Site

from fogvis import airview
from fogvis.common import SiteInfo, SiteSelection


def _site(site_id: int, name: str, state: str, identifier: str | None = None) -> Site:
    return Site(
        site_id=site_id,
        name=name,
        area=None,
        identifier=identifier,
        state=state,
        country="US",
        latitude=None,
        longitude=None,
        elevation=None,
        time_zone=None,
        active=True,
    )


class _Catalog:
    def __init__(self, sites: dict[int, Site]) -> None:
        self.sites = sites


class _FakeSelection:
    def __init__(self, library, counts, state=None) -> None:
        self._library = library
        self._counts = counts
        self._state = state

    def state(self, code: str):
        return _FakeSelection(self._library, self._counts, state=code)

    def visibility(self, *, min_miles=None, max_miles=None):
        self._library.visibility_calls.append((min_miles, max_miles))
        return self

    def counts_by(self, field: str):
        assert field == "site"
        if self._state is None:
            return dict(self._counts)
        sites = self._library.catalog.sites
        return {
            site_id: n
            for site_id, n in self._counts.items()
            if site_id is not None
            and sites.get(site_id) is not None
            and sites[site_id].state == self._state
        }


class FakeLibrary:
    def __init__(self, counts: dict, sites: dict[int, Site]) -> None:
        self._counts = counts
        self.catalog = _Catalog(sites)
        self.visibility_calls: list[tuple[float | None, float | None]] = []

    def query(self) -> _FakeSelection:
        return _FakeSelection(self, self._counts)


SITES = {
    1: _site(1, "Alpha", "AK", "AAA"),
    2: _site(2, "Beta", "AK"),
    3: _site(3, "Gamma", "CA", "CCC"),
    4: _site(4, "Delta", "AK"),
}


class AirViewQueriesTests(unittest.TestCase):
    def setUp(self) -> None:
        self.library = FakeLibrary({1: 10, 2: 10, 3: 99, 4: 5, None: 7}, SITES)

    def test_site_counts_filters_state_and_drops_unknown_sites(self) -> None:
        self.assertEqual(
            airview.site_counts(self.library, state="AK"), {1: 10, 2: 10, 4: 5}
        )

    def test_site_counts_without_state_keeps_every_known_site(self) -> None:
        self.assertEqual(
            airview.site_counts(self.library), {1: 10, 2: 10, 3: 99, 4: 5}
        )

    def test_site_counts_forwards_visibility_band(self) -> None:
        airview.site_counts(self.library, visibility_miles=(1.0, 9.0))
        self.assertEqual(self.library.visibility_calls, [(1.0, 9.0)])

    def test_top_sites_orders_by_count_then_id(self) -> None:
        top = airview.top_sites(self.library, state="AK")
        self.assertEqual(
            [(row.site_id, row.images) for row in top], [(1, 10), (2, 10), (4, 5)]
        )

    def test_top_sites_respects_limit_and_labels(self) -> None:
        top = airview.top_sites(self.library, 1)
        self.assertEqual(len(top), 1)
        self.assertEqual(top[0].site_id, 3)
        self.assertEqual(top[0].label, "Gamma (CCC), CA")

    def test_top_sites_rejects_non_positive_limit(self) -> None:
        with self.assertRaises(ValueError):
            airview.top_sites(self.library, 0)

    def test_site_label_for_unknown_site(self) -> None:
        self.assertEqual(
            airview.site_label(self.library, 99), "site 99 (not in catalog)"
        )

    def test_require_site_state(self) -> None:
        airview.require_site_state(self.library, 1, "AK")
        with self.assertRaises(ValueError):
            airview.require_site_state(self.library, 3, "AK")


class SiteSelectionTests(unittest.TestCase):
    class FakeSource:
        name = "fake"

        def __init__(self, counts: dict[int, int]) -> None:
            self._counts = counts
            self.calls: list[tuple[str | None, tuple[float, float] | None]] = []

        def counts(self, *, state=None, visibility_miles=None):
            self.calls.append((state, visibility_miles))
            return dict(self._counts)

        def info(self, site_id: int, images: int) -> SiteInfo:
            return SiteInfo(site_id, images, name=f"Site {site_id}", state="XX")

    def test_forwards_filters_to_source(self) -> None:
        source = self.FakeSource({1: 5})
        SiteSelection(state="AK", visibility_miles=(1.0, 9.0)).select(source)
        self.assertEqual(source.calls, [("AK", (1.0, 9.0))])

    def test_min_images_and_limit(self) -> None:
        source = self.FakeSource({1: 20, 2: 5, 3: 5, 4: 1})
        rows = SiteSelection(min_images=2, limit=2).select(source)
        self.assertEqual([(row.site_id, row.images) for row in rows], [(1, 20), (2, 5)])

    def test_site_ids_restricts_result(self) -> None:
        source = self.FakeSource({1: 20, 2: 5, 3: 9})
        rows = SiteSelection(site_ids=[3, 1]).select(source)
        self.assertEqual([row.site_id for row in rows], [1, 3])
        self.assertIsInstance(rows, list)
        self.assertEqual(SiteSelection(site_ids=(1, 3)).site_ids, (1, 3))

    def test_missing_site_ids_warn(self) -> None:
        source = self.FakeSource({1: 5})
        with self.assertWarns(UserWarning):
            SiteSelection(site_ids=(1, 99)).select(source)

    def test_order_by_site_id(self) -> None:
        source = self.FakeSource({3: 5, 1: 20, 2: 5})
        rows = SiteSelection(order="site_id").select(source)
        self.assertEqual([row.site_id for row in rows], [1, 2, 3])

    def test_empty_counts_returns_empty_list(self) -> None:
        self.assertEqual(SiteSelection().select(self.FakeSource({})), [])

    def test_info_label(self) -> None:
        rows = SiteSelection().select(self.FakeSource({1: 5}))
        self.assertEqual(rows[0].label, "Site 1, XX")

    def test_validation(self) -> None:
        invalid = (
            {"limit": 0},
            {"limit": -1},
            {"min_images": -1},
            {"visibility_miles": (9.0, 1.0)},
            {"order": "other"},
        )
        for kwargs in invalid:
            with self.subTest(kwargs=kwargs), self.assertRaises(ValueError):
                SiteSelection(**kwargs)


class SiteInfoTests(unittest.TestCase):
    def test_label_with_full_metadata(self) -> None:
        info = SiteInfo(7, 3, name="Homer", identifier="HOM", state="AK")
        self.assertEqual(info.label, "Homer (HOM), AK")

    def test_label_without_catalog_entry(self) -> None:
        self.assertEqual(SiteInfo(7, 3).label, "site 7 (not in catalog)")


class DataDirTests(unittest.TestCase):
    def test_default_data_dir_is_overridden_by_environment(self) -> None:
        with patch.dict(os.environ, {airview.DATA_DIR_ENV: "/tmp/airview"}):
            self.assertEqual(airview.default_data_dir(), Path("/tmp/airview"))

    def test_default_data_dir_falls_back_to_constant(self) -> None:
        with patch.dict(os.environ, {}, clear=True):
            self.assertEqual(airview.default_data_dir(), airview.DEFAULT_DATA_DIR)


if __name__ == "__main__":
    unittest.main()
