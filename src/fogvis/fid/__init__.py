"""FID experiment support.

Image sources, site/sample selection, preprocessing, and Frechet Inception
Distance measurement used by the FID experiment notebooks.  Importing this
package pulls in torch and pytorch-fid, so it is not imported by the top-level
``fogvis`` package.

Data locations and cache paths are not defined here; callers pass them in.
"""

from ..common import SiteInfo, SiteSelection, SiteSource
from .common import (
    AirViewSource,
    DatasetSource,
    FIDSamplingStrategy,
    FogTypeFIDSamplingStrategy,
    FogTypeFoggyVisionSource,
    FoggyVisionSource,
    GroupSampling,
    ImageSource,
    load_tracker,
    preprocess_for_fid,
    preprocessed_paths,
    sample_paths,
    site_id_from_terrain,
    square_crop_resize,
)
from .experiment import FIDExperiment, FIDResults, calculate_fid_for_paths

__all__ = [
    "AirViewSource",
    "DatasetSource",
    "FIDExperiment",
    "FIDResults",
    "FIDSamplingStrategy",
    "FogTypeFIDSamplingStrategy",
    "FogTypeFoggyVisionSource",
    "FoggyVisionSource",
    "GroupSampling",
    "ImageSource",
    "SiteInfo",
    "SiteSelection",
    "SiteSource",
    "calculate_fid_for_paths",
    "load_tracker",
    "preprocess_for_fid",
    "preprocessed_paths",
    "sample_paths",
    "site_id_from_terrain",
    "square_crop_resize",
]
