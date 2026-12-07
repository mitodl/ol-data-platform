# notebook-publisher

Publishes marimo notebooks from the data platform JupyterHub as apps at
`https://<apps host>/<name>/`, run by marimo-operator in the `marimo` namespace
and gated by Keycloak through APISIX. The design is in ol-infrastructure's
[marimo-first data notebooks spec](https://github.com/mitodl/ol-infrastructure/blob/main/docs/plans/marimo-first-data-notebooks-spec.md#part-b-publishing-marimo_data-marimo-operator-publisher-service).

## What a publish does

1. Checks the notebook: a single PEP 723 `# /// script` header, no syntax
   errors, `marimo check` passes, and under 900 KiB.
2. Creates a `MarimoNotebook` that runs the notebook with `marimo run --sandbox`
   in the runtime image, as the `marimo-published` ServiceAccount, under the
   restricted Pod Security Standard.
3. Creates two Secrets for this revision, both owned by the `MarimoNotebook`: the
   marimo token, and the `Authorization` header APISIX injects with it.
4. Waits for the operator's pod, checks it is what was rendered (args,
   volumes, ServiceAccount, security contexts), and waits until marimo answers
   its health check.
5. Only then creates or updates the `ApisixRoute`, which logs the viewer in
   through Keycloak and forwards their access token and nothing else of theirs.

A failed publish deletes what it created. A failed update puts the previous
`MarimoNotebook` back; the route still points at the previous token, which is
kept until an update succeeds. Every revision gets a new token, because marimo
prints the token to its log.

The `MarimoNotebook`, its Secrets and its route are the only state. Pulumi
doesn't manage them: they are user content, unlike the platform configuration
Pulumi owns. Unpublishing deletes the `MarimoNotebook`, and Kubernetes garbage
collection removes the rest.

## API

Served behind the hub at `/services/notebook-publisher/api/notebooks`. Every
call needs `Authorization: token <JupyterHub token>`, e.g. the
`JUPYTERHUB_API_TOKEN` of a single-user server, or the page's session cookie
(below), in which case every call also needs the page's `X-XSRFToken`
header.

| Method and path | Does |
|---|---|
| `POST /api/notebooks` | Publish `{"name", "content", "git_remote"?, "git_commit"?}` under a new name |
| `GET /api/notebooks` | List the caller's notebooks |
| `GET /api/notebooks/<name>` | Status, pod events and recent log (token redacted) |
| `PUT /api/notebooks/<name>` | Publish a new version: `{"content", "git_remote"?, "git_commit"?}` |
| `DELETE /api/notebooks/<name>` | Unpublish |

Any hub user may publish. Only the user who published a notebook can update,
inspect or unpublish it.

## My published notebooks page

`https://<hub>/services/notebook-publisher/` lists the caller's notebooks with
their URL, access, pod phase, restart count and the last lines of their log,
and unpublishes one after a confirmation. It is the publisher's own page, not a
hub page:

1. A browser without a session is redirected to the hub's
   `/hub/api/oauth2/authorize` as the `service-notebook-publisher` OAuth
   client, as `HubOAuth` does for tornado services. The OAuth state goes in a
   cookie of its own for that login, so logins in two tabs don't collide. A
   PKCE challenge goes along too, but only a hub that supports PKCE enforces
   it; JupyterHub 5.5 ignores it, so the state check below is what ties the
   login to the browser. The hub logs the user in if it has to.
2. The hub redirects back to `/services/notebook-publisher/oauth_callback`.
   It accepts only a state this process issued and hasn't used yet, held in
   this browser's cookie for that login, then exchanges the code for a hub
   token and keeps the token in an HttpOnly, Secure cookie scoped to the
   service's path.
3. Every request with that cookie is checked with the hub, as a token in the
   Authorization header is, so the same user and scope rules apply. The page
   carries an XSRF token, an HMAC of the session's hub token keyed with the
   service's API token, and the unpublish button sends it with its `DELETE`.
4. Users' servers at `/user/<name>/` are the same origin as the page, so a
   script there could otherwise read the page, XSRF token included, or the
   API with the victim's cookie, and that includes a `no-cors` fetch, whose
   response is opaque only cross-origin, and an iframe, whose load is a
   navigation too. So every cookie request to the API needs the XSRF token,
   whatever its method, and the page answers only a top-level navigation
   (`Sec-Fetch-Mode: navigate` with `Sec-Fetch-Dest: document`, or neither
   header, from a browser too old to send them). Every response also carries
   `Content-Security-Policy: frame-ancestors 'none'` and
   `X-Frame-Options: DENY`. Requests with an Authorization header never need
   the XSRF token.

The OAuth state lives in the process for up to 10 minutes, so a login spans
one replica.

## Deployment

The `marimo_data` stack in ol-infrastructure deploys it. It needs:

- `NOTEBOOK_PUBLISHER_APPS_HOST`, `NOTEBOOK_PUBLISHER_RUNTIME_IMAGE`,
  `NOTEBOOK_PUBLISHER_SHARED_PLUGIN_CONFIG_NAME`, and
  `NOTEBOOK_PUBLISHER_OIDC_PLUGIN_FILE` (a JSON file holding
  `OLApisixOIDCResources.get_full_oidc_plugin_config(unauth_action="auth")`).
- `NOTEBOOK_PUBLISHER_APP_ENV` and `NOTEBOOK_PUBLISHER_APP_HOST_ALIASES`, JSON
  objects every app pod gets as plain env on the marimo container and as
  `hostAliases`. `ol_notebook.warehouse` connects to `STARROCKS_HOST` and
  verifies TLS against it, and the FE certificate names the public host, not
  the in-cluster Service, so the env carries `STARROCKS_HOST` (the
  `fe_tls_server_name` output of `applications/starrocks`) and
  `STARROCKS_CATALOG`, and the host aliases point that name at the FE
  Service's ClusterIP, as JupyterHub does for single-user servers. Both are
  copied into each app's MarimoNotebook when it is published, so an app
  published before a change to them keeps the old values until its owner
  publishes it again.
  Optional settings are in `src/notebook_publisher/settings.py`.
- `JUPYTERHUB_API_URL` and `JUPYTERHUB_SERVICE_NAME=notebook-publisher`. The
  hub registers the service and proxies `/services/notebook-publisher/` to it.
- `JUPYTERHUB_CLIENT_ID=service-notebook-publisher` and
  `JUPYTERHUB_API_TOKEN`, the service's API token, which is its OAuth client
  secret. The chart generates it into the `hub` Secret as
  `hub.services.notebook-publisher.apiToken`. The publisher won't start
  without either. The hub registration sets `oauth_no_confirm`, so the hub
  doesn't ask users to authorize the page.
- Callers' tokens to carry `access:services!service=notebook-publisher`. The hub
  grants that through `load_roles`, on both the `user` role and the `server`
  role (the token in a single-user server).
- A Role in `marimo` with `get`, `list`, `create`, `update` and `delete` on
  `marimos` (the MarimoNotebook plural); `get`, `create` and `update` on
  `apisixroutes`; `create` and `delete` on `secrets` (never `get` or `list`);
  `get` on `pods` and `pods/log`; and `list` on `events`.
- A ValidatingAdmissionPolicy on `marimos` that rejects `sidecars`, `mounts`,
  extra volumes, any ServiceAccount but `marimo-published`, any `auth.password`
  Secret not named `<name>-token-*`, and any `env` or `envFrom` that references
  a Secret (in `spec.env` or in `podOverrides`). Without the last two rules a
  compromised publisher could hand an app another Secret in `marimo`, and the
  app could print its value to the log the publisher can read. The policy has
  to admit the marimo container's `env` and the pod's `hostAliases` with the
  values above, and it has to do so before a publisher that renders them is
  deployed.

Requests are synchronous: a publish or update returns once the app serves, up
to `NOTEBOOK_PUBLISHER_ROLLOUT_TIMEOUT_SECONDS` (300s) later, so the hub proxy
in front of it needs a longer timeout. Nothing reconciles a request the
publisher was restarted in the middle of. A publish cut off that way leaves an
app with no route, and an update leaves the route on the previous token. The
owner fixes either by publishing again (`PUT`) or unpublishing.

The operator runs each app as a bare Pod and doesn't replace one that has
failed, e.g. one evicted for going over its ephemeral-storage limit. That app
stays down until its owner publishes it again.

## Development

```bash
cd services/notebook-publisher
uv sync
uv run pytest notebook_publisher_tests
```
