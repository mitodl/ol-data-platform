# syntax=docker/dockerfile:1@sha256:572cebbc2b15e6f84c077742952674889cb63cd5e9b80abdffcbe587b6f19183
# minimal-notebook provides JupyterLab, jupyterhub-singleuser, and the Z2JH
# user/entrypoint setup (jovyan, NB_UID, start.sh hooks) without the conda
# data-science stack. All notebook-level packages (pandas, ol-notebook,
# pyiceberg, etc.) are declared per-notebook via PEP 723 `/// script` inline
# metadata.
FROM ghcr.io/astral-sh/uv:0.13.13@sha256:b22461f453ec935bce4a4c3f81f6a0b108868936a28d19ba268187a561bb27af AS uv

FROM python:3.13-slim@sha256:168d3a5d10f2152f8e8d77b6843ac82c22a846cfefeef7afdf9aa630404e82a7 AS ol-notebook-wheel
COPY --from=uv /uv /usr/bin/uv
COPY --from=ol-notebook . /src/ol-notebook
RUN uv build --wheel --out-dir /wheels /src/ol-notebook

# The JupyterLab "Publish notebook…" command (packages/ol-notebook-jupyterlab).
# Its labextension is built with Node.js, and it finds ol-notebook at
# ../ol-notebook, so the two sit side by side here as they do in the repo.
FROM node:26-slim@sha256:0266f6c9d930c7e62881a56f737231ea23fc02b0e96703da0784a09032f71389 AS ol-notebook-jupyterlab-wheel
COPY --from=uv /uv /usr/bin/uv
COPY --from=ol-notebook . /src/ol-notebook
COPY --from=ol-notebook-jupyterlab . /src/ol-notebook-jupyterlab
WORKDIR /src/ol-notebook-jupyterlab
RUN uv run --frozen --only-group build jlpm install --immutable && \
    uv run --frozen --only-group build jlpm build:prod && \
    uv build --wheel --out-dir /wheels .

FROM quay.io/jupyter/minimal-notebook:latest@sha256:ca905655dd8e73b6ee374008517e8edbaefd1f29f98432592103715b7c902155

# marimo-jupyter-extension must be importable by JupyterLab — it registers
# the proxy server that forwards requests to per-notebook marimo processes.
# The extension runs this marimo as the server; --sandbox then gives each
# notebook its own uv environment built from its /// script header.
RUN --mount=type=bind,source=requirements.txt,target=/tmp/requirements.txt \
    pip install --no-cache-dir -r /tmp/requirements.txt

# Seed notebooks and the environment README. On every server start the
# JupyterHub singleuser postStart hook makes the copies in ~/notebooks/ match
# these, moving a copy the user edited to ~/notebooks/template-backups/ first. See
# ol-infrastructure applications/jupyterhub_data/seed_notebook_templates.py.
COPY templates/ /usr/local/share/marimo/templates/

# ol_notebook (packages/ol-notebook), found by uv when a notebook names
# `ol-notebook` in its /// script header. images/marimo-runtime ships the same
# wheel, so a notebook that queries the warehouse here runs unchanged once
# published. image-uv.toml says why it's an index rather than find-links. The
# templates depend on it, so it has to be in place before their environments
# are built below, or they would be built with the PyPI release.
COPY --from=ol-notebook-wheel /wheels /opt/ol-notebook/wheels
COPY --from=ol-notebook image-uv.toml /etc/uv/uv.toml

# Build each template's sandbox environment now, so a user's first open of a
# template doesn't download and byte-compile its dependencies.
#
# uv keeps a script's environment inside the cache directory, keyed by the
# script's path, and the environment's own files hold its absolute path. So
# both paths below have to be the ones used at runtime: the templates are
# synced from ~/notebooks (where postStart copies them), with the cache at
# UV_CACHE_DIR. The deployment mounts a node-local volume at UV_CACHE_DIR and
# fills it from UV_CACHE_SEED_DIR, which is why the finished cache is moved
# aside: a volume mounted over the build-time path would hide it.
ENV UV_CACHE_DIR=/var/cache/uv \
    UV_CACHE_SEED_DIR=/opt/uv-cache-seed
COPY --chmod=0755 prewarm_uv_cache.sh /usr/local/bin/prewarm-uv-cache
USER root
RUN install -d -o "${NB_UID}" -g "${NB_GID}" "${UV_CACHE_DIR}" "${UV_CACHE_SEED_DIR}"
USER ${NB_UID}
RUN prewarm-uv-cache

# gh supplies the GitHub credentials for the Git panel. A user signs in once
# with `gh auth login` in a terminal, which keeps the token under ~/.config/gh
# on the persistent home volume, and /etc/gitconfig hands it to git for
# github.com remotes. These come after the cache seed so a gh bump doesn't
# rebuild it.
# renovate: datasource=conda depName=conda-forge/gh
ARG GH_VERSION=2.106.0
RUN mamba install --yes --quiet "gh=${GH_VERSION}" && \
    mamba clean --all -f -y
COPY gitconfig /etc/gitconfig

# The two ways to publish a notebook: the "Publish notebook…" command in
# JupyterLab (the marimo editor tab's Publish button, the file browser and the
# command palette), and the `ol-notebook` command in a terminal. The JupyterLab command's server extension calls the publisher
# through ol-notebook, so ol-notebook goes in the server's own environment, and
# pip puts its `ol-notebook` script in /opt/conda/bin, first on PATH. The `cli`
# extra is what that script needs to run. Last, so a change to the extension
# rebuilds only this layer.
RUN --mount=type=bind,from=ol-notebook-jupyterlab-wheel,source=/wheels,target=/tmp/ol-notebook-jupyterlab \
    pip install --no-cache-dir "$(echo /opt/ol-notebook/wheels/*.whl)[cli]" \
        /tmp/ol-notebook-jupyterlab/*.whl
