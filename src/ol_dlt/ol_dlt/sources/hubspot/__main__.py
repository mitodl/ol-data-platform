"""Standalone run: ``DLT_PROFILE=dev python -m ol_dlt.sources.hubspot mitxonline``."""

import logging
from typing import Literal

import cyclopts

from ol_dlt.sources.hubspot import HUBSPOT_PIPELINES, build_source

logging.basicConfig(level=logging.INFO)
app = cyclopts.App(help="Load one HubSpot portal with dlt.")


@app.default
def run(deployment: Literal["mitxonline", "xpro"]) -> None:
    """Load ``deployment``'s HubSpot portal.

    :param deployment: The deployment whose portal to load.
    """
    logging.getLogger(__name__).info(
        "Pipeline completed: %s",
        HUBSPOT_PIPELINES[deployment].run(build_source(deployment)),
    )


if __name__ == "__main__":
    app()
