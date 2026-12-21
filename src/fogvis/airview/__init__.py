"""Shared queries for choosing AirView sites.

``fogvis.airview.queries`` contains the AirView adapter and helpers;
:mod:`fogvis.common` contains the source-agnostic ``SiteSelection`` strategy.
This package re-exports both so callers can use
``from fogvis.airview import SiteSelection, top_sites``.
"""

from ..common import SiteInfo, SiteSelection, SiteSource, format_site_label
from .queries import (
    ALASKA_STATE,
    DATA_DIR_ENV,
    DEFAULT_DATA_DIR,
    AirViewSiteSource,
    default_data_dir,
    is_site_in_state,
    open_library,
    require_site_state,
    site_counts,
    site_label,
    top_sites,
)

__all__ = [
    "ALASKA_STATE",
    "DATA_DIR_ENV",
    "DEFAULT_DATA_DIR",
    "AirViewSiteSource",
    "SiteInfo",
    "SiteSelection",
    "SiteSource",
    "default_data_dir",
    "format_site_label",
    "is_site_in_state",
    "open_library",
    "require_site_state",
    "site_counts",
    "site_label",
    "top_sites",
]
