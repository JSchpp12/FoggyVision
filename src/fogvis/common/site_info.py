"""A single site and its indexed image count, shared by image sources.

The fields are deliberately source-agnostic: AirView fills them from its site
catalog, and the synthetic source can fill them from scene metadata.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Optional


def format_site_label(
    site_id: int,
    *,
    name: Optional[str] = None,
    identifier: Optional[str] = None,
    state: Optional[str] = None,
) -> str:
    """Human-readable label for a site, e.g. ``'Homer (HOM), AK'``."""
    if name is None:
        return f"site {site_id} (not in catalog)"
    identifier_part = f" ({identifier})" if identifier else ""
    state_part = f", {state}" if state else ""
    return f"{name}{identifier_part}{state_part}"


@dataclass(frozen=True)
class SiteInfo:
    """A site and its indexed image count, as returned by ``SiteSelection``."""

    site_id: int
    images: int
    name: Optional[str] = None
    identifier: Optional[str] = None
    state: Optional[str] = None

    @property
    def label(self) -> str:
        """Human-readable name, e.g. ``'Homer (HOM), AK'``."""
        return format_site_label(
            self.site_id,
            name=self.name,
            identifier=self.identifier,
            state=self.state,
        )
