"""Standalone run of one load for one property.

``DLT_PROFILE=ci python -m ol_dlt.sources.ga4_api ocw``
"""

import logging
import sys

from ol_dlt.sources.ga4_api import PROPERTIES, build_source, ga4_api_pipeline_for

if __name__ == "__main__":
    args = sys.argv[1:]
    if len(args) != 1 or args[0] not in PROPERTIES:
        sys.exit(f"usage: python -m ol_dlt.sources.ga4_api {{{','.join(PROPERTIES)}}}")
    (property_name,) = args
    logging.basicConfig(level=logging.INFO)
    logging.getLogger(__name__).info(
        "Pipeline completed: %s",
        ga4_api_pipeline_for(property_name).run(
            build_source(property_name), loader_file_format="parquet"
        ),
    )
