"""Shared machinery for the FID experiments.

Extracted from ``fid_exploration.ipynb`` so each experiment file can import the
same sources, sampling strategy, preprocessing cache, and FID measurement.
"""

import os
import random
import warnings
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Optional, Protocol

from PIL import Image

from airview_loader import AirViewLibrary
from foggy_vision_loader import FoggyVisionLibrary

from fogvis.common import SiteInfo, SiteSelection, SiteSource
from fogvis.preprocessing import BasicPreprocessorTracker

# ---------------------------------------------------------------------------
# Image sources
# ---------------------------------------------------------------------------


class ImageSource(Protocol):
    """Common interface over an AirView or FoggyVision image library."""

    name: str

    def query(self) -> Any:
        """Return a fresh Selection over the whole library."""
        ...

    def groups(self, selection: Any = None) -> dict:
        """Mapping of group key -> image count (optionally within a Selection)."""
        ...

    def in_group(self, selection: Any, key: Any) -> Any:
        """Restrict *selection* to one group key from ``groups()``."""
        ...

    def in_visibility(self, selection: Any, min_miles: float, max_miles: float) -> Any:
        """Restrict *selection* to a visibility band, in miles."""
        ...


class DatasetSource(ImageSource, SiteSource, Protocol):
    """An image source that can also rank its sites."""


def site_id_from_terrain(terrain_name: Any) -> Any:
    """Extract the site id from a FoggyVision terrain name."""
    prefix = str(terrain_name).split("_", 1)[0]
    try:
        return int(prefix)
    except ValueError:
        return terrain_name


class AirViewSource:
    """ImageSource adapter over an ``AirViewLibrary`` (real captures)."""

    name = "airview"

    def __init__(self, library: AirViewLibrary) -> None:
        self.library = library

    def query(self) -> Any:
        return self.library.query()

    def groups(self, selection: Any = None) -> dict:
        selection = self.query() if selection is None else selection
        return selection.counts_by("site")

    def in_group(self, selection: Any, key: Any) -> Any:
        return selection.site(key)

    def in_visibility(self, selection: Any, min_miles: float, max_miles: float) -> Any:
        return selection.visibility(min_miles=min_miles, max_miles=max_miles)

    # SiteSource

    def counts(
        self,
        *,
        state: Optional[str] = None,
        visibility_miles: Optional[tuple[float, float]] = None,
    ) -> dict[int, int]:
        selection = self.query()
        if state is not None:
            selection = selection.state(state)
        if visibility_miles is not None:
            selection = self.in_visibility(selection, *visibility_miles)
        counts = selection.counts_by("site")
        return {site_id: n for site_id, n in counts.items() if site_id is not None}

    def info(self, site_id: int, images: int) -> SiteInfo:
        site = self.library.catalog.sites.get(site_id)
        if site is None:
            return SiteInfo(site_id=site_id, images=images)
        return SiteInfo(
            site_id=site_id,
            images=images,
            name=site.name or f"site {site_id}",
            identifier=site.identifier,
            state=site.state,
        )


class FoggyVisionSource:
    """ImageSource adapter over a ``FoggyVisionLibrary`` (synthetic renders)."""

    name = "foggyvision"
    METERS_PER_MILE = 1609.344

    def __init__(self, library: FoggyVisionLibrary) -> None:
        self.library = library
        self._scene_name_by_site: dict[Any, str] = {
            site_id_from_terrain(name): name for name in library.scenes()
        }

    def query(self) -> Any:
        return self.library.query()

    def groups(self, selection: Any = None) -> dict:
        selection = self.query() if selection is None else selection
        counts = selection.counts_by("scene")
        return {
            site_id_from_terrain(name): n
            for name, n in counts.items()
            if name is not None
        }

    def in_group(self, selection: Any, key: Any) -> Any:
        try:
            scene_name = self._scene_name_by_site[key]
        except KeyError:
            raise KeyError(f"no FoggyVision scene for site {key!r}") from None
        return selection.scene_name(scene_name, exact=True)

    def in_visibility(self, selection: Any, min_miles: float, max_miles: float) -> Any:
        return selection.visibility(
            min_meters=min_miles * self.METERS_PER_MILE,
            max_meters=max_miles * self.METERS_PER_MILE,
        )

    # SiteSource

    def counts(
        self,
        *,
        state: Optional[str] = None,
        visibility_miles: Optional[tuple[float, float]] = None,
    ) -> dict[int, int]:
        if state is not None:
            raise ValueError("the synthetic dataset has no state filter")
        selection = self.query()
        if visibility_miles is not None:
            selection = self.in_visibility(selection, *visibility_miles)
        return self.groups(selection)

    def info(self, site_id: int, images: int) -> SiteInfo:
        return SiteInfo(
            site_id=site_id,
            images=images,
            name=self._scene_name_by_site.get(site_id),
        )


class FogTypeFoggyVisionSource(FoggyVisionSource):
    """FoggyVisionSource whose selection only contains one fog type."""

    def __init__(self, library: FoggyVisionLibrary, fog_type: str) -> None:
        super().__init__(library)
        self.fog_type = fog_type

    def query(self) -> Any:
        return self.library.query().fog_type(self.fog_type)


# ---------------------------------------------------------------------------
# Sampling strategy
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class GroupSampling:
    """A reproducible random subsample of each group (site)."""

    per_group: int = 20
    seed: int = 0


def sample_paths(
    source: ImageSource,
    *,
    site_ids: Optional[tuple[int, ...]] = None,
    visibility_miles: Optional[tuple[float, float]] = None,
    sampling: Optional[GroupSampling] = None,
    absolute: bool = True,
) -> list[Any]:
    """Collect image paths from *source*, at most ``sampling.per_group`` per site."""
    base = source.query()
    if visibility_miles is not None:
        base = source.in_visibility(base, *visibility_miles)

    available = {key for key in source.groups(base) if key is not None}
    targets = available if site_ids is None else set(site_ids)
    missing = targets - available
    if missing:
        warnings.warn(f"{source.name}: no images for sites {sorted(missing)}")

    rng = None if sampling is None else random.Random(sampling.seed)
    sampled: list[Any] = []
    for site in sorted(targets & available):
        group_selection = source.in_group(base, site)
        paths = (
            group_selection.absolute_paths() if absolute else group_selection.paths()
        )
        if rng is None:
            sampled += paths
        else:
            sampled += rng.sample(paths, min(sampling.per_group, len(paths)))
    return sampled


@dataclass(frozen=True)
class FIDSamplingStrategy:
    """Which images go into an FID comparison."""

    sites: SiteSelection = field(default_factory=SiteSelection)
    sampling: Optional[GroupSampling] = None
    absolute: bool = True

    def site_ids(self, source: DatasetSource) -> tuple[int, ...]:
        return tuple(info.site_id for info in self.sites.select(source))

    def paths(self, source: DatasetSource) -> list[Any]:
        return sample_paths(
            source,
            site_ids=self.site_ids(source),
            visibility_miles=self.sites.visibility_miles,
            sampling=self.sampling,
            absolute=self.absolute,
        )

    def airview_paths(self, data_dir: Path | str) -> list[Any]:
        """Image paths from the AirView library at *data_dir*."""
        library = AirViewLibrary(data_dir)
        library.refresh()
        return self.paths(AirViewSource(library))

    def foggy_vision_paths(self, db_path: Path | str) -> list[Any]:
        """Image paths from the synthetic database at *db_path*."""
        library = FoggyVisionLibrary(db_path)
        return self.paths(FoggyVisionSource(library))


@dataclass(frozen=True)
class FogTypeFIDSamplingStrategy(FIDSamplingStrategy):
    """FIDSamplingStrategy restricted to one synthetic fog type."""

    fog_type: str = "linear"

    def foggy_vision_paths(self, db_path: Path | str) -> list[Any]:
        library = FoggyVisionLibrary(db_path)
        return self.paths(FogTypeFoggyVisionSource(library, self.fog_type))


# ---------------------------------------------------------------------------
# Preprocessing
# ---------------------------------------------------------------------------


def square_crop_resize(source: Path, dest: Path, size: tuple[int, int]) -> None:
    """Center-crop *source* to a square and resize it to *size*, saving a PNG."""
    try:
        with Image.open(source) as im:
            im = im.convert("RGB")
            w, h = im.size
            if min(w, h) < 128 or not (0.75 <= w / h <= 2.0):
                return
            side = min(w, h)
            left, top = (w - side) // 2, (h - side) // 2
            square = im.crop((left, top, left + side, top + side))
            square.resize(size, Image.Resampling.LANCZOS).save(dest, compress_level=0)
    except (OSError, ValueError, Image.DecompressionBombError):
        pass


def load_tracker(manifest_path: Path) -> BasicPreprocessorTracker:
    """Restore cached outputs from *manifest_path*, or start empty."""
    text = (
        manifest_path.read_text(encoding="utf-8") if manifest_path.is_file() else "{}"
    )
    return BasicPreprocessorTracker.from_json(text, manifest_path)


def preprocess_for_fid(
    paths,
    out_dir: Path,
    tracker: BasicPreprocessorTracker,
    size: tuple[int, int],
) -> None:
    """Square-crop and resize *paths* into *out_dir*, reusing earlier outputs."""
    out_dir.mkdir(parents=True, exist_ok=True)

    def task(index: int, source) -> bool:
        source = Path(source)
        if tracker.output_for(source) is not None:
            return True

        dest = out_dir / f"{index:06d}_{source.stem}.png"
        if dest.is_file():
            tracker.record(source, dest)
            return True

        square_crop_resize(source, dest, size)
        if dest.is_file():
            tracker.record(source, dest)
        return False

    reused = 0
    with ThreadPoolExecutor(max_workers=os.cpu_count() or 4) as pool:
        for done, was_reused in enumerate(pool.map(task, range(len(paths)), paths), 1):
            reused += was_reused
            if done % 1000 == 0 or done == len(paths):
                print(f"  {out_dir.name}: {done}/{len(paths)}")
    tracker.save()
    print(f"  {out_dir.name}: reused {reused}/{len(paths)} existing images")


def _resolved_outputs(paths, tracker: BasicPreprocessorTracker) -> list[Path]:
    resolved = [tracker.output_for(source) for source in paths]
    skipped = sum(path is None for path in resolved)
    if skipped:
        print(f"  skipped {skipped}/{len(paths)} images that could not be preprocessed")
    return [path for path in resolved if path is not None]


def preprocessed_paths(paths, out_dir: Path, size: tuple[int, int]) -> list[Path]:
    """Preprocessed files for *paths* in *out_dir*, reusing the shared cache."""
    tracker = load_tracker(out_dir / "manifest.json")
    preprocess_for_fid(paths, out_dir, tracker, size)
    return _resolved_outputs(paths, tracker)
