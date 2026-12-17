"""UMAP + HDBSCAN clustering of feedback conversation embeddings."""

import os
import uuid
from collections.abc import Iterable, Sequence
from typing import Any

import numpy as np
import polars as pl
from sklearn.cluster import HDBSCAN
from sklearn.metrics import (
    adjusted_rand_score,
    normalized_mutual_info_score,
    silhouette_score,
)
from umap import UMAP

JOIN_COLS = ["feedback_conversation_pk"]
# Not part of the join key, but carried through for debugging without a join.
# embedding_input specifically: a mixed-arm run's per-cluster raw-vs-summary
# breakdown is unreconstructable from feedback_embeddings once it's upserted.
DEBUG_COLS = ["source_slug", "conversation_ref", "embedding_input"]

CLUSTER_RUN_SCHEMA = {
    "cluster_run_id": pl.String,
    "algorithm": pl.String,
    "embedding_model_version": pl.String,
    "embedding_dim": pl.Int64,
    "embedding_input_filter": pl.String,
    "umap_n_components": pl.Int64,
    "umap_n_neighbors": pl.Int64,
    "hdbscan_min_cluster_size": pl.Int64,
    "random_state": pl.Int64,
    "cluster_count": pl.Int64,
    "noise_count": pl.Int64,
    "total_conversations": pl.Int64,
    "silhouette_score": pl.Float64,
    "run_status": pl.String,
    "is_promoted": pl.Boolean,
    "run_at": pl.Datetime(time_zone="UTC"),
    "feedback_since": pl.String,
    # Comma-joined and sorted, so two runs over the same platforms compare equal
    # as plain strings; null means every platform.
    "platforms": pl.String,
    "hdbscan_min_samples": pl.Int64,
    "hdbscan_cluster_selection_method": pl.String,
    "max_clusters": pl.Int64,
    # 'full_refresh' reclusters everything; 'incremental' keeps the live clusters
    # (see extend_clusters). Null on runs written before this column existed: a full
    # refresh.
    "run_type": pl.String,
    # Incremental runs only. base_cluster_run_id is the live run this one extended.
    "placed_noise_count": pl.Int64,
    "new_cluster_count": pl.Int64,
    # Noise groups that joined a cluster instead of becoming one (cluster_new_themes)
    "placed_group_count": pl.Int64,
    # New themes left as noise because the run reached MAX_NEW_CLUSTERS_PER_RUN
    "capped_new_cluster_count": pl.Int64,
    "base_cluster_run_id": pl.String,
}

# Explicit intent, set at launch time -- not inferred from embedding_model_version/
# embedding_dim/embedding_input_filter, which a same-model evaluation run (e.g. a
# min_cluster_size/UMAP sweep) can share with a real production run. Fails closed:
# a manual/ad hoc launch that omits this is an evaluation run by default; only the
# growth sensor explicitly opts into True.
DEFAULT_IS_PROMOTED = False

# What the growth sensor launches: promoted incremental runs that also add new
# themes, so a new topic gets its own category without a manual run.
AUTOMATED_RUN_CONFIG = {"is_promoted": True, "add_new_clusters": True}

# The default for FeedbackClustersConfig.feedback_since, and what the growth sensor
# uses, since it doesn't pass it. Unset means the full history.
DEFAULT_FEEDBACK_SINCE = os.environ.get("FEEDBACK_SINCE") or None


# The default platforms for FeedbackSummariesConfig and FeedbackClustersConfig, and
# what the growth sensor uses, since it doesn't pass it.
DEFAULT_PLATFORMS: list[str] | None = ["mitlearn"]


# The default minimum length per source for FeedbackSummariesConfig, and what every
# cluster step applies, so an older summary can't carry a shorter chat into a cluster.
DEFAULT_MIN_CONVERSATION_CHARS_BY_SOURCE: dict[str, int] = {
    "learn_ai_tutor": 50,
    # one-word praise ("good", "yes"); the rating already carries it
    "content_feedback": 20,
    # "test", "Hi", "." posts; the title counts, so a real one-line report clears it
    "discussion_forum": 20,
}


def platforms_to_run_value(platforms: list[str] | None) -> str | None:
    """Encode platforms for feedback_cluster_run.platforms."""
    return ",".join(sorted(platforms)) if platforms is not None else None


def platforms_from_run_value(value: str | None) -> list[str] | None:
    """Decode feedback_cluster_run.platforms back to a list."""
    return value.split(",") if value is not None else None


# Text with nothing left after removing these is empty: "[No content]" (a Zendesk
# body), "SCRUBBED" (a deleted ticket), redaction tags, the turn separator "---", and
# whitespace. int__feedback__conversation uses the subject in place of an empty body,
# so this drops only tickets where both are empty. Keep in step with that model.
EMPTY_CONVERSATION_PATTERN = r"\[No content\]|SCRUBBED|<[A-Z_]+>|-|\s"


def drop_short_conversations(
    conversations_lf: pl.LazyFrame, min_chars_by_source: dict[str, int] | None
) -> pl.LazyFrame:
    """Drop empty conversations, and those below their source's minimum length."""
    # Null, not empty: redaction hasn't reached the row yet (see needs_summary).
    conversations_lf = conversations_lf.filter(
        pl.col("conversation_text").is_null()
        | (
            pl.col("conversation_text")
            .str.replace_all(EMPTY_CONVERSATION_PATTERN, "")
            .str.len_chars()
            > 0
        )
    )
    for source_slug, min_chars in (min_chars_by_source or {}).items():
        conversations_lf = conversations_lf.filter(
            ~(
                (pl.col("source_slug") == source_slug)
                & (pl.col("conversation_text_chars").fill_null(0) < min_chars)
            )
        )
    return conversations_lf


def filter_conversation_scope(
    rows_lf: pl.LazyFrame,
    conversations_lf: pl.LazyFrame,
    feedback_since: str | None,
    platforms: list[str] | None = None,
    min_chars_by_source: dict[str, int]
    | None = DEFAULT_MIN_CONVERSATION_CHARS_BY_SOURCE,
) -> pl.LazyFrame:
    """Keep rows whose conversation opened on or after feedback_since, whose
    platform is in platforms, and that is not empty and meets its source's minimum
    length.

    rows_lf is any frame keyed by feedback_conversation_pk, such as embeddings or
    cluster membership. feedback_since is a YYYY-MM-DD date, platforms a list of
    platform readable ids, and min_chars_by_source a {source_slug: characters} map;
    None for any skips that filter. Other rows stay in their tables; this only hides
    them from the caller.
    """
    in_scope_lf = conversations_lf
    if feedback_since is not None:
        # conversation_opened_at is an ISO8601 string, so a YYYY-MM-DD prefix
        # compares correctly as text
        in_scope_lf = in_scope_lf.filter(
            pl.col("conversation_opened_at") >= feedback_since
        )
    if platforms is not None:
        in_scope_lf = in_scope_lf.filter(pl.col("platform").is_in(platforms))
    in_scope_lf = drop_short_conversations(in_scope_lf, min_chars_by_source)
    return rows_lf.join(
        in_scope_lf.select("feedback_conversation_pk"),
        on="feedback_conversation_pk",
        how="semi",
    )


# Column order matches how cluster_embeddings actually writes it: JOIN_COLS then
# DEBUG_COLS then the added columns, not cluster_run_id first.
CLUSTER_CANDIDATE_SCHEMA = {
    **dict.fromkeys(JOIN_COLS, pl.String),
    **dict.fromkeys(DEBUG_COLS, pl.String),
    "cluster_run_id": pl.String,
    "cluster_id": pl.Int64,
    "cluster_probability": pl.Float64,
    # The active cluster_key an extend run carried forward; null for new clusters,
    # noise, and every row of a full run.
    "cluster_key": pl.String,
}

# §C: UMAP to ~5-15 dims before HDBSCAN. 10 is the midpoint of that range, pending
# tuning against the labeled sample once one exists.
UMAP_N_COMPONENTS = int(os.environ.get("UMAP_N_COMPONENTS", "10"))
UMAP_N_NEIGHBORS = int(os.environ.get("UMAP_N_NEIGHBORS", "15"))

# At conversation grain this reads directly as "how many conversations before
# we call it systemic" (§C). 231 is the size the promoted 2026-10 run used.
HDBSCAN_MIN_CLUSTER_SIZE = int(os.environ.get("HDBSCAN_MIN_CLUSTER_SIZE", "231"))

# Unset, HDBSCAN reuses min_cluster_size here, so a larger min_cluster_size also
# turns half the corpus into noise and then collapses it into 1-2 clusters.
HDBSCAN_MIN_SAMPLES = int(os.environ.get("HDBSCAN_MIN_SAMPLES", "3"))

# 'leaf', not the default 'eom', which tends to pick one huge parent cluster.
HDBSCAN_CLUSTER_SELECTION_METHOD = os.environ.get(
    "HDBSCAN_CLUSTER_SELECTION_METHOD", "leaf"
)

# Unset by default: a cap forces min_cluster_size up as the corpus grows, which
# merges established categories. When set, reduce_and_cluster raises
# min_cluster_size until the run fits.
MAX_CLUSTERS: int | None = (
    int(os.environ["CLUSTER_MAX_CLUSTERS"])
    if os.environ.get("CLUSTER_MAX_CLUSTERS")
    else None
)

# Extend runs only. HDBSCAN leaves conversations between two similar clusters as
# noise, such as course prerequisites vs. course overview questions. Members average
# about 0.66 similarity to their centroid, so 0.70 places only clear fits.
NOISE_PLACEMENT_MIN_SIMILARITY = float(
    os.environ.get("NOISE_PLACEMENT_MIN_SIMILARITY", "0.70")
)

# Extend runs only: HDBSCAN over the noise that is left finds new common themes.
# Most groups it finds are the loose edge of an existing cluster (centroid
# similarity 0.77-0.95 in 2026-10), so a group too close to one is not a new cluster.
NEW_CLUSTER_MIN_SIZE = int(os.environ.get("NEW_CLUSTER_MIN_SIZE", "200"))
NEW_CLUSTER_MAX_CENTROID_SIMILARITY = float(
    os.environ.get("NEW_CLUSTER_MAX_CENTROID_SIMILARITY", "0.75")
)

# A noise group this close to an existing cluster joins it, when the group is no
# larger than the cluster. Groups at 0.85 or above were edges of their category in
# 2026-10; below it, many were related but different themes. A larger group is
# usually a broader theme that would outgrow its label.
GROUP_PLACEMENT_MIN_SIMILARITY = float(
    os.environ.get("GROUP_PLACEMENT_MIN_SIMILARITY", "0.85")
)

# New themes go live without a review, so one bad run (such as after a summary
# prompt change) cannot add more categories than this; the rest stay noise.
MAX_NEW_CLUSTERS_PER_RUN = int(os.environ.get("MAX_NEW_CLUSTERS_PER_RUN", "5"))

# Fixed rather than left to UMAP/HDBSCAN's own default (None -- a fresh random
# state per call): a clustering run must be reproducible for the run-vs-run
# comparison the §B.1 bake-off depends on.
RANDOM_STATE = int(os.environ.get("CLUSTER_RANDOM_STATE", "42"))

# Corpus growth (in embedded conversations) since the last completed run that starts
# a run from feedback_clusters_growth_sensor. About 3-4 days at 2026-10 volume, so a
# new topic gets its own category within a week.
CORPUS_GROWTH_TRIGGER = int(os.environ.get("CLUSTER_CORPUS_GROWTH_TRIGGER", "1000"))

# silhouette_score is O(n^2) (pairwise distances) -- at the ~198K-conversation
# MVP scale that's tens of billions of distance calculations after clustering
# has already finished. Bounding it to a deterministic random sample keeps the
# metric's cost independent of corpus size.
SILHOUETTE_MAX_SAMPLES = int(os.environ.get("SILHOUETTE_MAX_SAMPLES", "5000"))

# HDBSCAN's noise label -- kept out of silhouette_score and cluster_count, which
# only describe genuine clusters.
NOISE_CLUSTER_ID = -1


def new_cluster_run_id() -> str:
    return str(uuid.uuid4())


def should_trigger_early_recluster(
    current_embedding_count: int,
    last_completed_run_total_conversations: int | None,
    growth_trigger: int = CORPUS_GROWTH_TRIGGER,
) -> bool:
    """Decide whether the corpus has grown enough to start a cluster run.

    last_completed_run_total_conversations=None means no completed run exists yet
    (feedback_cluster_run doesn't exist, or has never recorded run_status='completed')
    -- always trigger once there's anything to cluster.
    """
    if last_completed_run_total_conversations is None:
        return current_embedding_count > 0
    growth = current_embedding_count - last_completed_run_total_conversations
    return growth >= growth_trigger


def failed_run_metadata(  # noqa: PLR0913 -- same shape as cluster_embeddings's args
    cluster_run_id: str,
    embedding_provenance: tuple[str, int, str | None],
    umap_params: tuple[int, int],
    min_cluster_size: int,
    random_state: int,
    total_conversations: int,
    *,
    is_promoted: bool = DEFAULT_IS_PROMOTED,
) -> dict[str, Any]:
    """Build a feedback_cluster_run row for an attempt that didn't complete.

    Matches CLUSTER_RUN_SCHEMA minus run_at (the caller stamps that). The
    caller raises after writing this -- it's a record, not error handling.
    """
    embedding_model_version, embedding_dim, embedding_input_filter = (
        embedding_provenance
    )
    umap_n_components, umap_n_neighbors = umap_params
    return {
        "cluster_run_id": cluster_run_id,
        "algorithm": "umap+hdbscan",
        "embedding_model_version": embedding_model_version,
        "embedding_dim": embedding_dim,
        "embedding_input_filter": embedding_input_filter,
        "umap_n_components": umap_n_components,
        "umap_n_neighbors": umap_n_neighbors,
        "hdbscan_min_cluster_size": min_cluster_size,
        "random_state": random_state,
        "cluster_count": 0,
        "noise_count": 0,
        "total_conversations": total_conversations,
        "silhouette_score": None,
        "run_status": "failed",
        "is_promoted": is_promoted,
    }


def reduce_and_cluster(  # noqa: PLR0913 -- one arg per UMAP/HDBSCAN setting
    vectors: np.ndarray,
    umap_n_components: int = UMAP_N_COMPONENTS,
    umap_n_neighbors: int = UMAP_N_NEIGHBORS,
    min_cluster_size: int = HDBSCAN_MIN_CLUSTER_SIZE,
    random_state: int = RANDOM_STATE,
    *,
    min_samples: int | None = HDBSCAN_MIN_SAMPLES,
    cluster_selection_method: str = HDBSCAN_CLUSTER_SELECTION_METHOD,
    max_clusters: int | None = MAX_CLUSTERS,
) -> tuple[np.ndarray, np.ndarray, np.ndarray, int]:
    """Reduce vectors' dimensionality via UMAP, then cluster via HDBSCAN.

    If the run finds more than max_clusters clusters, min_cluster_size grows by
    25% and HDBSCAN reruns on the same UMAP output until it fits. None disables
    the cap.

    Returns (labels, probabilities, reduced, min_cluster_size): reduced is the
    UMAP output HDBSCAN clustered on, returned so silhouette can be scored in
    that same space; min_cluster_size is the value the final run used.
    """
    # cosine, not UMAP's euclidean default: embeddings encode meaning in direction.
    reduced = UMAP(
        n_components=umap_n_components,
        n_neighbors=umap_n_neighbors,
        random_state=random_state,
        metric="cosine",
    ).fit_transform(vectors)
    while True:
        clusterer = HDBSCAN(
            min_cluster_size=min_cluster_size,
            min_samples=min_samples,
            cluster_selection_method=cluster_selection_method,
        )
        labels = clusterer.fit_predict(reduced)
        cluster_count = len(np.unique(labels[labels != NOISE_CLUSTER_ID]))
        if (
            max_clusters is None
            or cluster_count <= max_clusters
            or min_cluster_size >= len(reduced)
        ):
            return labels, clusterer.probabilities_, reduced, min_cluster_size
        min_cluster_size = max(min_cluster_size + 1, round(min_cluster_size * 1.25))


def _unit_centroids(
    unit_vectors: np.ndarray, labels: np.ndarray
) -> tuple[np.ndarray, np.ndarray]:
    cluster_ids = np.unique(labels[labels != NOISE_CLUSTER_ID])
    if len(cluster_ids) == 0:
        return cluster_ids, np.empty((0, unit_vectors.shape[1]))
    centroids = np.stack([unit_vectors[labels == c].mean(axis=0) for c in cluster_ids])
    return cluster_ids, centroids / np.linalg.norm(centroids, axis=1, keepdims=True)


def place_noise(
    unit_vectors: np.ndarray,
    labels: np.ndarray,
    min_similarity: float = NOISE_PLACEMENT_MIN_SIMILARITY,
) -> tuple[np.ndarray, int]:
    """Move each noise conversation into its nearest cluster when its cosine
    similarity to that cluster's centroid is at least min_similarity.

    Returns (labels, placed_count).
    """
    noise = np.flatnonzero(labels == NOISE_CLUSTER_ID)
    cluster_ids, centroids = _unit_centroids(unit_vectors, labels)
    if len(noise) == 0 or len(cluster_ids) == 0:
        return labels, 0
    similarities = unit_vectors[noise] @ centroids.T
    nearest = similarities.argmax(axis=1)
    placed = similarities[np.arange(len(noise)), nearest] >= min_similarity
    labels = labels.copy()
    labels[noise[placed]] = cluster_ids[nearest[placed]]
    return labels, int(placed.sum())


def _member_sums(
    unit_vectors: np.ndarray, labels: np.ndarray
) -> tuple[dict[int, np.ndarray], dict[int, int]]:
    clustered = labels != NOISE_CLUSTER_ID
    cluster_ids, member_index, counts = np.unique(
        labels[clustered], return_inverse=True, return_counts=True
    )
    member_sums = np.zeros((len(cluster_ids), unit_vectors.shape[1]))
    np.add.at(member_sums, member_index, unit_vectors[clustered])
    sums = {int(c): member_sums[i] for i, c in enumerate(cluster_ids)}
    sizes = {int(c): int(n) for c, n in zip(cluster_ids, counts, strict=True)}
    return sums, sizes


def _nearest(
    similarity: dict[int, float], cluster_ids: Iterable[int]
) -> tuple[int | None, float]:
    return max(
        ((cluster_id, similarity[cluster_id]) for cluster_id in cluster_ids),
        key=lambda pair: pair[1],
        default=(None, -1.0),
    )


def _stays_apart(
    sums: dict[int, np.ndarray],
    others: list[int],
    cluster_id: int,
    group_sum: np.ndarray,
    max_centroid_similarity: float,
) -> bool:
    # A join must not bring a new cluster within max_centroid_similarity of another
    # cluster: that would make two categories of one theme
    joined = sums[cluster_id] + group_sum
    centroid = joined / np.linalg.norm(joined)
    return all(
        float(sums[other] @ centroid) / np.linalg.norm(sums[other])
        < max_centroid_similarity
        for other in others
        if other != cluster_id
    )


def cluster_new_themes(  # noqa: PLR0913 -- one arg per UMAP/HDBSCAN setting
    unit_vectors: np.ndarray,
    labels: np.ndarray,
    probabilities: np.ndarray,
    min_cluster_size: int = NEW_CLUSTER_MIN_SIZE,
    max_centroid_similarity: float = NEW_CLUSTER_MAX_CENTROID_SIMILARITY,
    group_placement_min_similarity: float = GROUP_PLACEMENT_MIN_SIMILARITY,
    max_new_clusters: int = MAX_NEW_CLUSTERS_PER_RUN,
    *,
    umap_params: tuple[int, int] = (UMAP_N_COMPONENTS, UMAP_N_NEIGHBORS),
    random_state: int = RANDOM_STATE,
    min_samples: int | None = HDBSCAN_MIN_SAMPLES,
    cluster_selection_method: str = HDBSCAN_CLUSTER_SELECTION_METHOD,
    first_new_cluster_id: int = 0,
) -> tuple[np.ndarray, np.ndarray, int, int, int]:
    """Cluster the noise, with UMAP fitted on the noise alone, and take the groups
    largest first. A group far from every existing cluster becomes a new cluster,
    up to max_new_clusters, or joins a new cluster from this call it is very close
    to. A group very close to an existing cluster joins it if the group is no larger
    than that cluster, at most one group per cluster. Centroids stay current as
    groups join, and a join that would bring a new cluster within
    max_centroid_similarity of another cluster is skipped.

    New clusters get ids after the existing ones, and never below
    first_new_cluster_id. Returns (labels, probabilities, new_cluster_count,
    placed_group_count, capped_new_cluster_count).
    """
    umap_n_components, umap_n_neighbors = umap_params
    noise = np.flatnonzero(labels == NOISE_CLUSTER_ID)
    # UMAP needs more points than n_components
    if len(noise) < max(min_cluster_size, umap_n_components + 2):
        return labels, probabilities, 0, 0, 0
    reduced = UMAP(
        n_components=umap_n_components,
        n_neighbors=umap_n_neighbors,
        random_state=random_state,
        metric="cosine",
    ).fit_transform(unit_vectors[noise])
    clusterer = HDBSCAN(
        min_cluster_size=min_cluster_size,
        min_samples=min_samples,
        cluster_selection_method=cluster_selection_method,
    )
    group_labels = clusterer.fit_predict(reduced)
    labels = labels.copy()
    probabilities = probabilities.copy()
    # Kept current as groups join, so each group is compared with the centroids the
    # earlier groups produced
    sums, sizes = _member_sums(unit_vectors, labels)
    existing_ids = set(sums)
    new_ids: list[int] = []
    next_cluster_id = max(labels.max() + 1, first_new_cluster_id)
    new_cluster_count = 0
    placed_group_count = 0
    capped_new_cluster_count = 0
    # One group per existing cluster per run, so a run cannot stack several groups
    # onto one category and stretch it past its label
    placed_targets: set[int] = set()

    def join(cluster_id: int, in_group: np.ndarray, group_sum: np.ndarray) -> None:
        labels[noise[in_group]] = cluster_id
        sums[cluster_id] = sums[cluster_id] + group_sum
        sizes[cluster_id] += int(in_group.sum())

    groups, group_sizes = np.unique(
        group_labels[group_labels != NOISE_CLUSTER_ID], return_counts=True
    )
    # Largest first: a theme HDBSCAN split in two keeps its larger part's centroid
    for group in groups[np.argsort(-group_sizes, kind="stable")]:
        in_group = group_labels == group
        group_sum = unit_vectors[noise[in_group]].sum(axis=0)
        centroid = group_sum / np.linalg.norm(group_sum)
        similarity = {
            cluster_id: float(total @ centroid) / np.linalg.norm(total)
            for cluster_id, total in sums.items()
        }
        nearest_existing, existing_similarity = _nearest(similarity, existing_ids)
        nearest_new, new_similarity = _nearest(similarity, new_ids)
        if existing_similarity < max_centroid_similarity:
            if (
                nearest_new is not None
                and new_similarity >= group_placement_min_similarity
            ):
                if _stays_apart(
                    sums, list(sums), nearest_new, group_sum, max_centroid_similarity
                ):
                    join(nearest_new, in_group, group_sum)
                    probabilities[noise[in_group]] = clusterer.probabilities_[in_group]
                    placed_group_count += 1
            elif new_similarity < max_centroid_similarity:
                if new_cluster_count >= max_new_clusters:
                    capped_new_cluster_count += 1
                    continue
                labels[noise[in_group]] = next_cluster_id
                probabilities[noise[in_group]] = clusterer.probabilities_[in_group]
                sums[next_cluster_id] = group_sum
                sizes[next_cluster_id] = int(in_group.sum())
                new_ids.append(next_cluster_id)
                next_cluster_id += 1
                new_cluster_count += 1
            continue
        if (
            nearest_existing is not None
            and existing_similarity >= group_placement_min_similarity
            and int(in_group.sum()) <= sizes[nearest_existing]
            and nearest_existing not in placed_targets
            and _stays_apart(
                sums, new_ids, nearest_existing, group_sum, max_centroid_similarity
            )
        ):
            join(nearest_existing, in_group, group_sum)
            placed_targets.add(nearest_existing)
            placed_group_count += 1
    return (
        labels,
        probabilities,
        new_cluster_count,
        placed_group_count,
        capped_new_cluster_count,
    )


def _unit_vectors(vectors: np.ndarray) -> np.ndarray:
    norms = np.linalg.norm(vectors, axis=1, keepdims=True)
    return np.divide(vectors, norms, out=np.zeros_like(vectors), where=norms > 0)


def _stratified_sample_indices(
    labels: np.ndarray, max_samples: int, random_state: int
) -> np.ndarray:
    """Return indices of a <=max_samples subsample with every cluster represented.

    Proportional per cluster, at least 1 index per cluster -- sklearn's own
    silhouette_score(sample_size=...) samples uniformly at random instead, which
    can (and at min_cluster_size scale, often does) exclude a whole small
    cluster rather than just shrinking its contribution.
    """
    rng = np.random.default_rng(random_state)
    total = len(labels)
    selected = []
    for cluster_id in np.unique(labels):
        cluster_idx = np.flatnonzero(labels == cluster_id)
        quota = max(1, round(max_samples * len(cluster_idx) / total))
        take = min(quota, len(cluster_idx))
        selected.append(rng.choice(cluster_idx, size=take, replace=False))
    return np.concatenate(selected)


def compute_silhouette(
    vectors: np.ndarray,
    labels: np.ndarray,
    max_samples: int = SILHOUETTE_MAX_SAMPLES,
    random_state: int = RANDOM_STATE,
) -> float | None:
    """Silhouette score over the non-noise points only.

    Requires at least 2 genuine clusters with 2+ members each to be defined;
    returns None (not 0.0, which would misleadingly read as "bad but valid")
    when the run doesn't clear that bar -- e.g. everything landed in one
    cluster, or everything is noise. Bounded to max_samples once the non-noise
    population exceeds it (the score is O(n^2)), via a stratified subsample so
    a cluster near min_cluster_size still contributes rather than being
    silently dropped from the run-comparison metric.
    """
    non_noise = labels != NOISE_CLUSTER_ID
    if non_noise.sum() < 2:  # noqa: PLR2004
        return None
    non_noise_labels = labels[non_noise]
    distinct_clusters = np.unique(non_noise_labels)
    if len(distinct_clusters) < 2:  # noqa: PLR2004
        return None
    non_noise_vectors = vectors[non_noise]
    if non_noise.sum() > max_samples:
        sample_idx = _stratified_sample_indices(
            non_noise_labels, max_samples, random_state
        )
        non_noise_vectors = non_noise_vectors[sample_idx]
        non_noise_labels = non_noise_labels[sample_idx]
    try:
        return float(
            silhouette_score(
                non_noise_vectors,
                non_noise_labels,
                random_state=random_state,
            )
        )
    except ValueError:
        return None


def compute_cluster_agreement(
    cluster_labels: np.ndarray, reference_labels: Sequence[str | None]
) -> dict[str, float] | None:
    """ARI/NMI between cluster_id and a noisy reference (e.g. dominant Zendesk tag).

    Untagged conversations are dropped, not treated as their own category. Returns
    None if fewer than 2 tagged points or 2 distinct tags remain.
    """
    reference = np.asarray(reference_labels, dtype=object)
    tagged = reference != None  # noqa: E711 -- np.asarray(dtype=object) needs `!= None`, not `is not None`
    if tagged.sum() < 2 or len(np.unique(reference[tagged])) < 2:  # noqa: PLR2004
        return None
    return {
        "ari": float(adjusted_rand_score(reference[tagged], cluster_labels[tagged])),
        "nmi": float(
            normalized_mutual_info_score(reference[tagged], cluster_labels[tagged])
        ),
    }


def cluster_embeddings(  # noqa: PLR0913 -- provenance/params/retry-id are each independently meaningful args
    embeddings_df: pl.DataFrame,
    embedding_provenance: tuple[str, int, str | None],
    umap_params: tuple[int, int] = (UMAP_N_COMPONENTS, UMAP_N_NEIGHBORS),
    min_cluster_size: int = HDBSCAN_MIN_CLUSTER_SIZE,
    random_state: int = RANDOM_STATE,
    cluster_run_id: str | None = None,
    *,
    is_promoted: bool = DEFAULT_IS_PROMOTED,
    min_samples: int | None = HDBSCAN_MIN_SAMPLES,
    cluster_selection_method: str = HDBSCAN_CLUSTER_SELECTION_METHOD,
    max_clusters: int | None = MAX_CLUSTERS,
) -> tuple[pl.DataFrame, dict[str, Any]]:
    """Cluster every row's embedding_vector; produce this run's candidates + summary.

    Args:
        embeddings_df: a frame with (at least) feedback_conversation_pk,
            source_slug, conversation_ref, embedding_vector columns, e.g.
            feedback_embeddings filtered to one consistent
            embedding_model_version/embedding_dim.
        embedding_provenance: (embedding_model_version, embedding_dim,
            embedding_input_filter), recorded on the run rather than just used to
            build embeddings_df -- feedback_embeddings is upserted in place, so
            this provenance can't be reconstructed from it later. Needed to
            compare a summary-vs-raw or model bake-off run against another after
            the source table has moved on.
        umap_params: (umap_n_components, umap_n_neighbors).
        cluster_run_id: caller-supplied, retry-stable ID (e.g. Dagster's run ID);
            defaults to a fresh UUID for callers that don't need retry-stability.
        is_promoted: whether feedback_cluster_identity may auto-select this run.
            False for a bake-off/hyperparameter-sweep run (#2543) -- embedding
            model/dim/arm alone can't distinguish those from a production run.

    Returns:
        (candidates_df, run_metadata): candidates_df has cluster_run_id plus
            JOIN_COLS, cluster_id, cluster_probability -- one row per input
            conversation. run_metadata matches CLUSTER_RUN_SCHEMA minus run_at,
            which the caller stamps (the caller owns the wall-clock time, not
            this pure function).
    """
    embedding_model_version, embedding_dim, embedding_input_filter = (
        embedding_provenance
    )
    umap_n_components, umap_n_neighbors = umap_params
    cluster_run_id = cluster_run_id or new_cluster_run_id()
    # list.to_array + to_numpy gives a contiguous float32 (n, dim) array directly;
    # to_list() would materialize every element as a Python float first, then
    # allocate a second array from that -- several GB of avoidable transient
    # memory at the ~198K-conversation, 1024-dim scale this is meant to run at.
    vectors = embeddings_df["embedding_vector"].list.to_array(embedding_dim).to_numpy()

    labels, probabilities, reduced, min_cluster_size = reduce_and_cluster(
        vectors,
        umap_n_components=umap_n_components,
        umap_n_neighbors=umap_n_neighbors,
        min_cluster_size=min_cluster_size,
        random_state=random_state,
        min_samples=min_samples,
        cluster_selection_method=cluster_selection_method,
        max_clusters=max_clusters,
    )
    # `reduced`, not `vectors`: score in the same space HDBSCAN clustered on.
    silhouette = compute_silhouette(reduced, labels, random_state=random_state)

    candidates_df = embeddings_df.select(JOIN_COLS + DEBUG_COLS).with_columns(
        pl.lit(cluster_run_id).alias("cluster_run_id"),
        pl.Series("cluster_id", labels, dtype=pl.Int64),
        pl.Series("cluster_probability", probabilities, dtype=pl.Float64),
        pl.lit(None, dtype=pl.String).alias("cluster_key"),
    )

    noise_count = int((labels == NOISE_CLUSTER_ID).sum())
    cluster_count = len(np.unique(labels[labels != NOISE_CLUSTER_ID]))
    run_metadata = {
        "cluster_run_id": cluster_run_id,
        "algorithm": "umap+hdbscan",
        "embedding_model_version": embedding_model_version,
        "embedding_dim": embedding_dim,
        "embedding_input_filter": embedding_input_filter,
        "umap_n_components": umap_n_components,
        "umap_n_neighbors": umap_n_neighbors,
        "hdbscan_min_cluster_size": min_cluster_size,
        "random_state": random_state,
        "cluster_count": cluster_count,
        "noise_count": noise_count,
        "total_conversations": embeddings_df.height,
        "silhouette_score": silhouette,
        "run_status": "completed",
        "is_promoted": is_promoted,
        "hdbscan_min_samples": min_samples,
        "hdbscan_cluster_selection_method": cluster_selection_method,
        "max_clusters": max_clusters,
        "run_type": "full_refresh",
    }
    return candidates_df, run_metadata


def extend_clusters(  # noqa: PLR0913 -- same settings as cluster_embeddings
    embeddings_df: pl.DataFrame,
    embedding_provenance: tuple[str, int, str | None],
    cluster_key_by_pk: dict[str, str],
    umap_params: tuple[int, int] = (UMAP_N_COMPONENTS, UMAP_N_NEIGHBORS),
    random_state: int = RANDOM_STATE,
    cluster_run_id: str | None = None,
    *,
    is_promoted: bool = DEFAULT_IS_PROMOTED,
    min_samples: int | None = HDBSCAN_MIN_SAMPLES,
    cluster_selection_method: str = HDBSCAN_CLUSTER_SELECTION_METHOD,
    add_new_clusters: bool = False,
    new_cluster_min_size: int = NEW_CLUSTER_MIN_SIZE,
) -> tuple[pl.DataFrame, dict[str, Any]]:
    """Keep the current clusters and place close noise into them; with
    add_new_clusters, also add new themes (cluster_new_themes).

    A full recluster reshuffles many clusters even when the data barely changes,
    so the growth sensor's runs use this instead. Every conversation in
    cluster_key_by_pk (its live, active cluster_key) keeps that key; the rest are
    noise. Each candidate row carries the
    cluster_key it keeps, which feedback_cluster_identity uses in place of
    Jaccard matching. Returns the same shape as cluster_embeddings.
    """
    embedding_model_version, embedding_dim, embedding_input_filter = (
        embedding_provenance
    )
    cluster_run_id = cluster_run_id or new_cluster_run_id()
    cluster_keys = sorted(set(cluster_key_by_pk.values()))
    cluster_id_of_key = {key: cluster_id for cluster_id, key in enumerate(cluster_keys)}
    cluster_id_by_pk = {
        pk: cluster_id_of_key[key] for pk, key in cluster_key_by_pk.items()
    }
    labels = np.array(
        [
            cluster_id_by_pk.get(pk, NOISE_CLUSTER_ID)
            for pk in embeddings_df["feedback_conversation_pk"]
        ],
        dtype=np.int64,
    )
    unit_vectors = _unit_vectors(
        embeddings_df["embedding_vector"].list.to_array(embedding_dim).to_numpy()
    )
    labels, placed_noise_count = place_noise(unit_vectors, labels)
    # No HDBSCAN membership strength for clusters this run did not build
    probabilities = np.full(len(labels), np.nan)
    new_cluster_count = None
    placed_group_count = None
    capped_new_cluster_count = None
    if add_new_clusters:
        (
            labels,
            probabilities,
            new_cluster_count,
            placed_group_count,
            capped_new_cluster_count,
        ) = cluster_new_themes(
            unit_vectors,
            labels,
            probabilities,
            new_cluster_min_size,
            umap_params=umap_params,
            random_state=random_state,
            min_samples=min_samples,
            cluster_selection_method=cluster_selection_method,
            # A live key with no member in this run still owns its id
            first_new_cluster_id=len(cluster_keys),
        )
    carried_keys = [
        cluster_keys[label] if 0 <= label < len(cluster_keys) else None
        for label in labels
    ]
    candidates_df = embeddings_df.select(JOIN_COLS + DEBUG_COLS).with_columns(
        pl.lit(cluster_run_id).alias("cluster_run_id"),
        pl.Series("cluster_id", labels, dtype=pl.Int64),
        pl.Series("cluster_probability", probabilities, dtype=pl.Float64).fill_nan(
            None
        ),
        pl.Series("cluster_key", carried_keys, dtype=pl.String),
    )
    umap_n_components, umap_n_neighbors = umap_params
    run_metadata = {
        "cluster_run_id": cluster_run_id,
        "algorithm": "incremental",
        "embedding_model_version": embedding_model_version,
        "embedding_dim": embedding_dim,
        "embedding_input_filter": embedding_input_filter,
        "umap_n_components": umap_n_components,
        "umap_n_neighbors": umap_n_neighbors,
        "hdbscan_min_cluster_size": new_cluster_min_size if add_new_clusters else None,
        "random_state": random_state,
        "cluster_count": len(np.unique(labels[labels != NOISE_CLUSTER_ID])),
        "noise_count": int((labels == NOISE_CLUSTER_ID).sum()),
        "total_conversations": embeddings_df.height,
        # The clusters weren't built in one reduced space, so there's none to score
        "silhouette_score": None,
        "run_status": "completed",
        "is_promoted": is_promoted,
        "hdbscan_min_samples": min_samples,
        "hdbscan_cluster_selection_method": cluster_selection_method,
        "max_clusters": None,
        "run_type": "incremental",
        "placed_noise_count": placed_noise_count,
        "new_cluster_count": new_cluster_count,
        "placed_group_count": placed_group_count,
        "capped_new_cluster_count": capped_new_cluster_count,
    }
    return candidates_df, run_metadata
