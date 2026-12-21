"""Value objects and selection strategy shared across image sources."""

from .selection import SiteSelection, SiteSource
from .site_info import SiteInfo, format_site_label

__all__ = [
    "SiteInfo",
    "SiteSelection",
    "SiteSource",
    "format_site_label",
]
