"""Standalone smoke run: ``DLT_PROFILE=dev python -m ol_dlt.sources.mailgun``."""

import logging

from ol_dlt.sources.mailgun import build_source, mailgun_pipeline

logging.basicConfig(level=logging.INFO)
logging.getLogger(__name__).info(
    "Pipeline completed: %s", mailgun_pipeline.run(build_source())
)
