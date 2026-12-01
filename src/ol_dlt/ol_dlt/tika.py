"""Text extraction through the OL-deployed Apache Tika service.

The Dagster code locations use ``ol_orchestrate.resources.tika.TikaResource``.
That is a Dagster resource, which ol_dlt must not import, so this is the client
for a dlt source. It calls ``/rmeta/text`` and joins the text of the document
and everything embedded in it, which is what MIT Learn's tika-python client
does, so the text here is byte-for-byte the text Learn stores and the MD5 of
it equals ``ContentFile.checksum``, except for the PDF pages OCR reads (see
``OCR_STRATEGY``).

The qa and production profiles read the token from Vault at
``secret-operations/tika/access-token``, the path the tika stack in
ol-infrastructure writes in every environment. Any other profile reads
``TIKA_ACCESS_TOKEN`` from the environment and talks to QA's Tika unless
``TIKA_BASE_URL`` says otherwise.
"""

import os
import threading

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

from ol_dlt import config, vault

TIKA_VAULT_MOUNT = "secret-operations"
TIKA_VAULT_PATH = "tika/access-token"

_BASE_URLS = {"production": "https://tika-production.ol.mit.edu"}
_DEFAULT_BASE_URL = "https://tika-qa.ol.mit.edu"

# Large PDFs take 60-120 s, as for TikaResource.
TIMEOUT_SECONDS = 300
RETRIES = 3

# auto OCRs each page with almost no text layer: a scan, or an image-only page
# (a photo, a diagram slide) in an otherwise born-digital PDF. A PDF whose pages
# all have text parses as fast as with no_ocr. MIT Learn sends no_ocr
# (TIKA_OCR_STRATEGY in main/settings_course_etl.py), so OCR text here is a
# known difference from Learn's ContentFile.
OCR_STRATEGY = "auto"

CONTENT_FIELD = "X-TIKA:content"

DROPPED_CONNECTION_ATTEMPTS = 2


class TikaClient:
    """Extract plain text from document bytes.

    :param base_url: Tika service root, no trailing slash.
    :param access_token: ``X-Access-Token`` value.
    """

    def __init__(self, base_url: str, access_token: str) -> None:
        self.base_url = base_url.rstrip("/")
        self._headers = {
            "Accept": "application/json",
            "X-Access-Token": access_token,
            "X-Tika-PDFOcrStrategy": OCR_STRATEGY,
        }
        self._local = threading.local()

    @property
    def _session(self) -> requests.Session:
        """Return the calling thread's session.

        One per thread: requests does not promise a Session is safe to share,
        and the OCW source calls this client from a pool of workers.
        """
        session: requests.Session | None = getattr(self._local, "session", None)
        if session is None:
            session = requests.Session()
            session.headers.update(self._headers)
            # Read errors are not retried here: a hung Tika would hold each
            # file for four timeouts before it counted as failed. urllib3
            # counts a connection dropped mid-request as a read error too, so
            # extract_text retries that case itself.
            retry = Retry(
                total=RETRIES,
                # False, not 0: with 0 urllib3 wraps a read timeout in
                # MaxRetryError, which requests raises as ConnectionError.
                read=False,
                backoff_factor=2,
                status_forcelist=(502, 503, 504),
                allowed_methods=("PUT",),
            )
            session.mount("https://", HTTPAdapter(max_retries=retry))
            session.mount("http://", HTTPAdapter(max_retries=retry))
            self._local.session = session
        return session

    def extract_text(
        self,
        body: bytes,
        timeout: float = TIMEOUT_SECONDS,
        content_type: str | None = None,
    ) -> str | None:
        """Return the document's text, or None when Tika finds none.

        :param body: The document.
        :param timeout: Seconds to wait for Tika.
        :param content_type: The document's MIME type. Left unset Tika detects
            the format from the bytes, as for MIT Learn's OCW ETL; Learn's
            archive ETLs send one.
        :returns: The text as Tika gives it, unstripped, or None when empty.
        :raises requests.RequestException: Tika refused or failed the document.
        """
        for attempt in range(1, DROPPED_CONNECTION_ATTEMPTS + 1):
            try:
                response = self._session.put(
                    f"{self.base_url}/rmeta/text",
                    data=body,
                    timeout=timeout,
                    headers={"Content-Type": content_type} if content_type else None,
                )
            except requests.Timeout:
                raise
            except (requests.ConnectionError, requests.exceptions.ChunkedEncodingError):
                # e.g. the Tika pod restarting under the request.
                if attempt == DROPPED_CONNECTION_ATTEMPTS:
                    raise
                continue
            break
        response.raise_for_status()
        return "".join(part.get(CONTENT_FIELD, "") for part in response.json()) or None


def client_for_profile() -> TikaClient:
    """Build the client for the active profile, failing if it has no token."""
    profile = config.active_profile()
    if profile in config.DEPLOYED_PROFILES:
        token = vault.read_kv_secret(TIKA_VAULT_MOUNT, TIKA_VAULT_PATH)["value"]
        return TikaClient(_BASE_URLS.get(profile, _DEFAULT_BASE_URL), token)
    token = config.require_secrets(
        TIKA_ACCESS_TOKEN=config.resolve_secret(None, "TIKA_ACCESS_TOKEN")
    )["TIKA_ACCESS_TOKEN"]
    return TikaClient(os.getenv("TIKA_BASE_URL", _DEFAULT_BASE_URL), token)
