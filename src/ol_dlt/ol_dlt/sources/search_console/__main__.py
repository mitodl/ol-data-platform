"""Standalone run of one load per export table.

``DLT_PROFILE=ci python -m ol_dlt.sources.search_console``
"""

import logging

from ol_dlt.sources.search_console import (
    EXPORT_TABLES,
    build_source,
    search_console_pipeline_for,
)

logging.basicConfig(level=logging.INFO)
for table in EXPORT_TABLES:
    logging.getLogger(__name__).info(
        "Pipeline completed: %s",
        search_console_pipeline_for(table).run(
            build_source(table), loader_file_format="parquet"
        ),
    )
