"""Standalone run of one load.

``DLT_PROFILE=ci python -m ol_dlt.sources.search_console_api``
"""

import logging

from ol_dlt.sources.search_console_api import (
    build_source,
    search_console_api_pipeline,
)

logging.basicConfig(level=logging.INFO)
logging.getLogger(__name__).info(
    "Pipeline completed: %s",
    search_console_api_pipeline.run(build_source(), loader_file_format="parquet"),
)
