"""Source-agnostic site selection.

A :class:`SiteSource` answers two questions about a dataset: how many images
each site has, and what metadata describes a site.  :class:`SiteSelection`
holds the criteria and applies them to any source, so AirView and the synthetic
dataset can be ranked and filtered with the same strategy.
"""

from __future__ import annotations

import warnings
from dataclasses import dataclass
from typing import Literal, Mapping, Optional, Protocol

from .site_info import SiteInfo


class SiteSource(Protocol):
    """A dataset that can report per-site image counts and metadata.

    ``counts`` returns image counts keyed by site id for the given filters.
    ``info`` turns a site id and count into a :class:`SiteInfo`; it receives
    the count so implementations do not have to query it again.
    """

    name: str

    def counts(
        self,
        *,
        state: Optional[str] = None,
        visibility_miles: Optional[tuple[float, float]] = None,
    ) -> Mapping[int, int]:
        """Image count per site id under the given filters."""
        ...

    def info(self, site_id: int, images: int) -> SiteInfo:
        """Metadata for *site_id*, carrying *images* as its count."""
        ...


@dataclass(frozen=True)
class SiteSelection:
    """Declarative criteria for choosing sites from a :class:`SiteSource`."""

    site_ids: Optional[tuple[int, ...]] = None
    state: Optional[str] = None
    visibility_miles: Optional[tuple[float, float]] = None
    min_images: int = 1
    limit: Optional[int] = None
    order: Literal["images", "site_id"] = "images"

    def __post_init__(self) -> None:
        if self.site_ids is not None and not isinstance(self.site_ids, tuple):
            object.__setattr__(self, "site_ids", tuple(self.site_ids))
        if self.min_images < 0:
            raise ValueError("min_images must be non-negative")
        if self.limit is not None and self.limit <= 0:
            raise ValueError("limit must be positive")
        if self.visibility_miles is not None:
            minimum, maximum = self.visibility_miles
            if minimum > maximum:
                raise ValueError("visibility_miles minimum must not exceed maximum")
        if self.order not in ("images", "site_id"):
            raise ValueError("order must be 'images' or 'site_id'")

    def select(self, source: SiteSource) -> list[SiteInfo]:
        """Return the sites matching these criteria, in ranking order."""
        counts = {
            site_id: n
            for site_id, n in source.counts(
                state=self.state,
                visibility_miles=self.visibility_miles,
            ).items()
            if n >= self.min_images
        }
        if self.site_ids is not None:
            wanted = set(self.site_ids)
            missing = wanted - counts.keys()
            if missing:
                warnings.warn(
                    f"{source.name}: sites {sorted(missing)} are missing or "
                    f"below min_images"
                )
            counts = {site_id: n for site_id, n in counts.items() if site_id in wanted}
        if self.order == "images":
            ranked = sorted(counts, key=lambda site_id: (-counts[site_id], site_id))
        else:
            ranked = sorted(counts)
        chosen = ranked if self.limit is None else ranked[: self.limit]
        return [source.info(site_id, counts[site_id]) for site_id in chosen]
