"""AirView site source and convenience queries.

The selection strategy lives in :mod:`fogvis.common.selection` so the synthetic
source can use it too.  This module provides :class:`AirViewSiteSource`, which
adapts an ``AirViewLibrary`` to that protocol, plus the AirView-specific
helpers (data directory, catalog labels, state validation).
"""

from __future__ import annotations

import os
from pathlib import Path
from typing import Optional

from airview_loader import AirViewLibrary

from ...common import SiteInfo, SiteSelection

#: Environment variable that overrides :data:`DEFAULT_DATA_DIR`.
DATA_DIR_ENV = "AIRVIEW_DATA_DIR"

#: Directory scanned by ``AirViewLibrary`` when none is given explicitly.
DEFAULT_DATA_DIR = (
    Path.home()
    / "Documents"
    / "datasets"
    / "AIRView-10-19-26"
    / "Mourning, Chad's files - Images"
)

ALASKA_STATE = "AK"


def default_data_dir() -> Path:
    """Return the AirView data directory, honouring ``AIRVIEW_DATA_DIR``."""
    return Path(os.environ.get(DATA_DIR_ENV, DEFAULT_DATA_DIR))


def open_library(
    data_dir: Path | str | None = None, *, refresh: bool = False
) -> AirViewLibrary:
    """Open the AirView index for *data_dir*, or the default directory.

    With ``refresh=True`` the index is updated before it is returned.  Refresh
    only scans files that are not indexed yet, so repeated calls are cheap.
    """
    library = AirViewLibrary(data_dir if data_dir is not None else default_data_dir())
    if refresh:
        library.refresh()
    return library


def _site_info(
    library: AirViewLibrary, site_id: int, images: int
) -> SiteInfo:
    """Build a :class:`SiteInfo` from the library's site catalog."""
    site = library.catalog.sites.get(site_id)
    if site is None:
        return SiteInfo(site_id=site_id, images=images)
    return SiteInfo(
        site_id=site_id,
        images=images,
        name=site.name or f"site {site_id}",
        identifier=site.identifier,
        state=site.state,
    )


class AirViewSiteSource:
    """Adapt an ``AirViewLibrary`` to the shared ``SiteSource`` protocol."""

    name = "airview"

    def __init__(self, library: AirViewLibrary) -> None:
        self.library = library

    def counts(
        self,
        *,
        state: Optional[str] = None,
        visibility_miles: Optional[tuple[float, float]] = None,
    ) -> dict[int, int]:
        selection = self.library.query()
        if state is not None:
            selection = selection.state(state)
        if visibility_miles is not None:
            selection = selection.visibility(
                min_miles=visibility_miles[0],
                max_miles=visibility_miles[1],
            )
        counts = selection.counts_by("site")
        return {site_id: n for site_id, n in counts.items() if site_id is not None}

    def info(self, site_id: int, images: int) -> SiteInfo:
        return _site_info(self.library, site_id, images)


def site_counts(
    library: AirViewLibrary,
    *,
    state: Optional[str] = None,
    visibility_miles: Optional[tuple[float, float]] = None,
) -> dict[int, int]:
    """Image count per site id, optionally filtered by state and visibility.

    Sites the index found no images for are absent.  Rows that could not be
    resolved to a site id are omitted, since they have no site to rank.
    """
    return dict(
        AirViewSiteSource(library).counts(
            state=state,
            visibility_miles=visibility_miles,
        )
    )


def top_sites(
    library: AirViewLibrary,
    limit: int = 20,
    *,
    state: Optional[str] = None,
    visibility_miles: Optional[tuple[float, float]] = None,
    min_images: int = 1,
) -> list[SiteInfo]:
    """Rank sites by indexed image count, most images first.

    Convenience wrapper around ``SiteSelection(...).select(AirViewSiteSource)``.
    Ties break on the lower site id, so the ordering is deterministic.
    """
    return SiteSelection(
        state=state,
        visibility_miles=visibility_miles,
        min_images=min_images,
        limit=limit,
    ).select(AirViewSiteSource(library))


def site_label(library: AirViewLibrary, site_id: int) -> str:
    """Human-readable name for *site_id*, e.g. ``'Homer (HOM), AK'``."""
    return _site_info(library, site_id, images=0).label


def is_site_in_state(library: AirViewLibrary, site_id: int, state: str) -> bool:
    """True when *site_id* resolves to a site in *state*."""
    site = library.catalog.sites.get(site_id)
    return site is not None and site.state == state


def require_site_state(library: AirViewLibrary, site_id: int, state: str) -> None:
    """Raise ``ValueError`` unless *site_id* is a site in *state*."""
    if not is_site_in_state(library, site_id, state):
        raise ValueError(
            f"Site {site_label(library, site_id)!r} is outside {state}; "
            f"only {state} sites are allowed here."
        )
