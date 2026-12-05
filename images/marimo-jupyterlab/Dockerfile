# syntax=docker/dockerfile:1@sha256:572cebbc2b15e6f84c077742952674889cb63cd5e9b80abdffcbe587b6f19183
# minimal-notebook provides JupyterLab, jupyterhub-singleuser, and the Z2JH
# user/entrypoint setup (jovyan, NB_UID, start.sh hooks) without the conda
# data-science stack. All notebook-level packages (pandas, ol-notebook,
# pyiceberg, etc.) are declared per-notebook via PEP 723 `/// script` inline
# metadata.
FROM ghcr.io/astral-sh/uv:0.13.11@sha256:1ea230654c80de5037be1cee4885211349a1cbae3606d4d69c9bd975783759e1 AS uv

FROM python:3.15-slim@sha256:08a4c22c92b79ec821a7ad49768480039ee5b7accac3955228e75366e30abc8e AS ol-notebook-wheel
COPY --from=uv /uv /usr/bin/uv
COPY --from=ol-notebook . /src/ol-notebook
RUN uv build --wheel --out-dir /wheels /src/ol-notebook

FROM quay.io/jupyter/minimal-notebook:latest@sha256:a03102ca3d8ebd96984821404d769b46a69126997ae013de2af9242765c62342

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

# The `ol-notebook` command that publishes notebooks, from the same wheel, in
# its own environment so its dependencies stay out of the server's.
USER root
RUN UV_TOOL_DIR=/opt/uv-tools UV_TOOL_BIN_DIR=/usr/local/bin \
    uv tool install --no-cache "ol-notebook[cli]"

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
RUN install -d -o "${NB_UID}" -g "${NB_GID}" "${UV_CACHE_DIR}" "${UV_CACHE_SEED_DIR}"
USER ${NB_UID}
RUN prewarm-uv-cache

# gh supplies the GitHub credentials for the Git panel. A user signs in once
# with `gh auth login` in a terminal, which keeps the token under ~/.config/gh
# on the persistent home volume, and /etc/gitconfig hands it to git for
# github.com remotes. These come after the cache seed so a gh bump doesn't
# rebuild it.
# renovate: datasource=conda depName=conda-forge/gh
ARG GH_VERSION=2.105.0
RUN mamba install --yes --quiet "gh=${GH_VERSION}" && \
    mamba clean --all -f -y
COPY gitconfig /etc/gitconfig
