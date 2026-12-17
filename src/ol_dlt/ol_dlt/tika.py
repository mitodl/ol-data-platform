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
``TIKA_BASE_URL`` says otherwise. Both hosts are the platform's own Tika release,
not MIT Learn's, so the platform's OCR load and parser restarts stay off Learn.
"""

import logging
import os
import socket
import sys
import threading
from typing import Any, Protocol

import requests
from requests.adapters import HTTPAdapter
from urllib3.connection import HTTPConnection
from urllib3.util.retry import Retry

from ol_dlt import config, vault

logger = logging.getLogger(__name__)

TIKA_VAULT_MOUNT = "secret-operations"
TIKA_VAULT_PATH = "tika/access-token"

_BASE_URLS = {"production": "https://tika-platform-production.ol.mit.edu"}
_DEFAULT_BASE_URL = "https://tika-platform-qa.ol.mit.edu"

# Seconds a parse may take. OCR runs at roughly 6.7 s per scanned page, so this
# allows about 130. It sits under Tika's task timeout (960 s) and the APISIX read
# timeout (990 s) in ol-infrastructure applications/tika, so the client gives up
# first and gets a read timeout, which falls back to no_ocr. If Tika stopped the
# parse first, its watchdog restart would answer with a 502 that is retried with
# OCR instead. ol_orchestrate.resources.tika keeps its own copy of this timeout,
# the keepalive options and the no_ocr fallback (this package doesn't depend on
# ol-orchestrate-lib), so change both together.
TIMEOUT_SECONDS = 900

# The AWS NLB in front of APISIX drops a TCP flow after 350 s with no packets.
# A parse sends nothing until it answers, so keepalives keep the flow open.
# macOS names the idle-time option TCP_KEEPALIVE.
if sys.platform == "darwin":
    _TCP_KEEPIDLE = socket.TCP_KEEPALIVE
else:
    _TCP_KEEPIDLE = socket.TCP_KEEPIDLE
KEEPALIVE_SOCKET_OPTIONS = [
    (socket.SOL_SOCKET, socket.SO_KEEPALIVE, 1),
    (socket.IPPROTO_TCP, _TCP_KEEPIDLE, 60),
    (socket.IPPROTO_TCP, socket.TCP_KEEPINTVL, 30),
    (socket.IPPROTO_TCP, socket.TCP_KEEPCNT, 5),
]
RETRIES = 3

# auto OCRs each page with almost no text layer: a scan, or an image-only page
# (a photo, a diagram slide) in an otherwise born-digital PDF. A PDF whose pages
# all have text parses as fast as with no_ocr. MIT Learn sends no_ocr
# (TIKA_OCR_STRATEGY in main/settings_course_etl.py), so OCR text here is a
# known difference from Learn's ContentFile.
OCR_STRATEGY = "auto"
NO_OCR = "no_ocr"
GATEWAY_TIMEOUT_STATUS = 504

CONTENT_FIELD = "X-TIKA:content"

DROPPED_CONNECTION_ATTEMPTS = 2


class _KeepaliveAdapter(HTTPAdapter):
    def init_poolmanager(self, *args: Any, **kwargs: Any) -> None:
        kwargs["socket_options"] = [
            *HTTPConnection.default_socket_options,
            *KEEPALIVE_SOCKET_OPTIONS,
        ]
        super().init_poolmanager(*args, **kwargs)


def _is_pdf(body: bytes) -> bool:
    # The PDF header may follow up to 1 KB of leading junk.
    return b"%PDF-" in body[:1024]


class TextExtractor(Protocol):
    """The part of TikaClient the content sources call, so tests can pass a fake."""

    # body is positional-only: every caller passes it that way, and some test
    # fakes name it _body.
    def extract_text(
        self, body: bytes, /, timeout: float = ..., content_type: str | None = None
    ) -> str | None: ...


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
                # Not 504: that is the gateway timing out one slow parse, and
                # sending it again costs another full timeout.
                status_forcelist=(502, 503),
                allowed_methods=("PUT",),
            )
            session.mount("https://", _KeepaliveAdapter(max_retries=retry))
            session.mount("http://", _KeepaliveAdapter(max_retries=retry))
            self._local.session = session
        return session

    def extract_text(
        self,
        body: bytes,
        timeout: float = TIMEOUT_SECONDS,
        content_type: str | None = None,
    ) -> str | None:
        """Return the document's text, or None when Tika finds none.

        A PDF that times out with OCR is read once more without it, so a long
        scan comes back with its text layer (often none) rather than failing.

        :param body: The document.
        :param timeout: Seconds to wait for Tika.
        :param content_type: The document's MIME type. Left unset Tika detects
            the format from the bytes, as for MIT Learn's OCW ETL; Learn's
            archive ETLs send one.
        :returns: The text as Tika gives it, unstripped, or None when empty.
        :raises requests.RequestException: Tika refused or failed the document.
        """
        headers = {"Content-Type": content_type} if content_type else {}
        try:
            response = self._put(body, timeout, headers)
        # A read timeout or the gateway's 504 is the parse running long. A
        # connect timeout is the network, which no_ocr doesn't help.
        except (requests.ReadTimeout, requests.HTTPError) as error:
            timed_out = isinstance(error, requests.ReadTimeout) or (
                error.response is not None
                and error.response.status_code == GATEWAY_TIMEOUT_STATUS
            )
            if not (timed_out and _is_pdf(body)):
                raise
            logger.warning("Tika timed out on a PDF with OCR; reading it without OCR")
            response = self._put(
                body, timeout, {**headers, "X-Tika-PDFOcrStrategy": NO_OCR}
            )
        return "".join(part.get(CONTENT_FIELD, "") for part in response.json()) or None

    def _put(
        self, body: bytes, timeout: float, headers: dict[str, str]
    ) -> requests.Response:
        """PUT the document to /rmeta/text, once more if the connection drops.

        :raises requests.RequestException: Tika refused or failed the document.
        """
        for attempt in range(1, DROPPED_CONNECTION_ATTEMPTS + 1):
            try:
                response = self._session.put(
                    f"{self.base_url}/rmeta/text",
                    data=body,
                    timeout=timeout,
                    headers=headers,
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
        return response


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
