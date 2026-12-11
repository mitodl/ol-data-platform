"""Sessions for Google's REST APIs, as the application default credentials.

Which identity that is in each tier is described in ``ol_dlt.bigquery``.
"""

from collections.abc import Sequence

import google.auth
from google.auth.transport.requests import AuthorizedSession


def authorized_session(scopes: Sequence[str]) -> AuthorizedSession:
    """Return a session authorized as the application default credentials.

    :param scopes: OAuth scopes the calls need.

    :returns: A requests session that adds and refreshes the access token.
    :rtype: AuthorizedSession
    """
    credentials, _ = google.auth.default(scopes=list(scopes))
    return AuthorizedSession(credentials)
