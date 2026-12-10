"""Standalone run of one load for one property.

``DLT_PROFILE=ci python -m ol_dlt.sources.ga4_api ocw``
"""

import logging
import sys

from ol_dlt.sources.ga4_api import build_source, ga4_api_pipeline_for

logging.basicConfig(level=logging.INFO)
property_name = sys.argv[1]
logging.getLogger(__name__).info(
    "Pipeline completed: %s",
    ga4_api_pipeline_for(property_name).run(
        build_source(property_name), loader_file_format="parquet"
    ),
)
