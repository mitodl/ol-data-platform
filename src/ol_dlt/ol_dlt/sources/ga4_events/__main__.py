"""Standalone run of one load.

``DLT_PROFILE=ci python -m ol_dlt.sources.ga4_events``
"""

import logging

from ol_dlt.sources.ga4_events import build_source, ga4_events_pipeline

logging.basicConfig(level=logging.INFO)
logging.getLogger(__name__).info(
    "Pipeline completed: %s",
    ga4_events_pipeline.run(build_source(), loader_file_format="parquet"),
)
