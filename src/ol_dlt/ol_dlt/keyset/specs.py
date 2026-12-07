"""Connection specs for the databases whose tables get a keyset.

Keyed by inventory unit (``deployment/layer``), the same key ``tables.json``
uses. Each unit reuses its dlt loader's spec: a keyset needs only the database,
the raw table prefix and the Vault mount.

Names, databases and mounts follow ol-infrastructure (each application's
``OLVaultPostgresDatabaseConfig`` / ``OLVaultMysqlDatabaseConfig``). The host
comes from ``<NAME>_DB_HOST`` in the data_loading deployment.
"""

from ol_dlt.database import DatabaseSourceSpec
from ol_dlt.sources.edxapp import EDXAPP_SPECS
from ol_dlt.sources.learn_ai_app import LEARN_AI_APP_SPEC
from ol_dlt.sources.micromasters_app import MICROMASTERS_APP_SPEC
from ol_dlt.sources.mitlearn_app import MITLEARN_APP_SPEC
from ol_dlt.sources.ocw_studio_app import OCW_STUDIO_APP_SPEC
from ol_dlt.sources.ovs_app import OVS_APP_SPEC
from ol_dlt.sources.xpro_app import XPRO_APP_SPEC

# mitxonline/app_postgres left with its dlt cutover: a replace load carries
# deletes, so tables.json renders no keyset tables for it.
KEYSET_SPECS: dict[str, DatabaseSourceSpec] = {
    "xpro/app_postgres": XPRO_APP_SPEC,
    "micromasters/app_postgres": MICROMASTERS_APP_SPEC,
    "mitlearn/app_postgres": MITLEARN_APP_SPEC,
    "ovs/app_postgres": OVS_APP_SPEC,
    "ocw/app_postgres": OCW_STUDIO_APP_SPEC,
    "learn_ai/app_postgres": LEARN_AI_APP_SPEC,
    "mitx/mysql": EDXAPP_SPECS["mitx"],
    "xpro/mysql": EDXAPP_SPECS["xpro"],
    "mitxonline/mysql": EDXAPP_SPECS["mitxonline"],
}
