"""High-level FID experiment runner.

Wraps sampling, preprocessing, and measurement so a notebook only needs to
choose the site selection and the data/cache locations.
"""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
from typing import Mapping, Optional

from ..common import SiteSelection
from .common import (
    FIDSamplingStrategy,
    FogTypeFIDSamplingStrategy,
    preprocessed_paths,
)

import torch
from pytorch_fid.inception import InceptionV3
from pytorch_fid.fid_score import (
    calculate_activation_statistics,
    calculate_frechet_distance,
)


def calculate_fid_for_paths(
    airview_paths: list[Path], synthetic_paths: list[Path]
) -> float:
    """FID between two explicit lists of preprocessed images."""
    device = "cuda" if torch.cuda.is_available() else "cpu"

    dims = 2048
    batch = 50
    model = InceptionV3([InceptionV3.BLOCK_INDEX_BY_DIM[dims]]).to(device)

    mean_air, sigma_air = calculate_activation_statistics(
        airview_paths, model, batch, dims, device
    )
    mean_synth, sigma_synth = calculate_activation_statistics(
        synthetic_paths, model, batch, dims, device
    )

    return calculate_frechet_distance(mean_air, sigma_air, mean_synth, sigma_synth)


class FIDResults(dict[str, float]):
    """FID values keyed by the synthetic-side approach name.

    Results live in a plain map so callers can add any number of named
    approaches instead of the previous fixed ``marched``/``linear``/
    ``everything`` fields.
    """


DEFAULT_APPROACHES: dict[str, Optional[str]] = {
    "everything": None,
    "linear": "linear",
    "marched": "marched",
}


@dataclass(frozen=True)
class FIDExperiment:
    """Run FID comparisons for one site selection and data setup."""

    sites: SiteSelection
    airview_data_dir: Path
    synthetic_db_path: Path
    airview_fid_dir: Path
    synthetic_fid_dir: Path
    size: tuple[int, int] = (299, 299)

    def airview_paths(self) -> list[Path]:
        """Preprocessed AirView images for the selected sites."""
        strategy = FIDSamplingStrategy(sites=self.sites)
        paths = strategy.airview_paths(self.airview_data_dir)
        return preprocessed_paths(paths, self.airview_fid_dir, self.size)

    def synthetic_paths(self, fog_type: Optional[str] = None) -> list[Path]:
        """Preprocessed synthetic images, optionally for one *fog_type*."""
        if fog_type is None:
            strategy = FIDSamplingStrategy(sites=self.sites)
        else:
            strategy = FogTypeFIDSamplingStrategy(
                sites=self.sites,
                fog_type=fog_type,
            )
        paths = strategy.foggy_vision_paths(self.synthetic_db_path)
        return preprocessed_paths(paths, self.synthetic_fid_dir, self.size)

    def _measure(
        self,
        airview_paths: list[Path],
        fog_type: Optional[str],
        verbose: bool,
    ) -> float:
        synthetic_paths = self.synthetic_paths(fog_type)
        if verbose:
            label = "all" if fog_type is None else fog_type
            print(f"AirView images: {len(airview_paths)}")
            print(f"Synthetic ({label}) images: {len(synthetic_paths)}")
        return calculate_fid_for_paths(airview_paths, synthetic_paths)

    def run(self, fog_type: Optional[str] = None, verbose: bool = False) -> float:
        """Measure FID for one approach (``None`` uses all synthetic images)."""
        return self._measure(self.airview_paths(), fog_type, verbose=verbose)

    def run_all(
        self,
        approaches: Optional[Mapping[str, Optional[str]]] = None,
        *,
        verbose: bool = False,
    ) -> FIDResults:
        """Measure FID for each named approach.

        *approaches* maps a result name to a fog type; ``None`` means every
        synthetic image. It defaults to ``DEFAULT_APPROACHES``.
        """
        chosen = DEFAULT_APPROACHES if approaches is None else approaches
        airview_paths = self.airview_paths()
        return FIDResults(
            {
                name: self._measure(airview_paths, fog_type, verbose=verbose)
                for name, fog_type in chosen.items()
            }
        )
