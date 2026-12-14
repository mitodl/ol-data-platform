"""Standalone smoke run: ``DLT_PROFILE=dev python -m ol_dlt.sources.zendesk``."""

import logging

from ol_dlt.sources.zendesk import build_source, zendesk_pipeline

logging.basicConfig(level=logging.INFO)
logging.getLogger(__name__).info(
    "Pipeline completed: %s", zendesk_pipeline.run(build_source())
)
