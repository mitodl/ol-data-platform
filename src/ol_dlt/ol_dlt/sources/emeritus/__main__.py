"""Standalone smoke run: ``DLT_PROFILE=ci python -m ol_dlt.sources.emeritus``."""

import logging

from ol_dlt.sources.emeritus import build_source, emeritus_pipeline

logging.basicConfig(level=logging.INFO)
logging.getLogger(__name__).info(
    "Pipeline completed: %s", emeritus_pipeline.run(build_source())
)
