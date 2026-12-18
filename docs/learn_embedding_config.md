# MIT Learn embedding configuration

MIT Learn writes three Qdrant collections from Celery tasks in `vector_search/`. Cohort 5 of the Learn ETL migration moves that work to the data platform. This document records what Learn does today, so that anything the platform writes can be compared with it, and the decisions made for the platform assets.

Read from mit-learn `main` at `236023503` and ol-infrastructure `main` at `df1f06a4d` on 2026-10-06, except where a section names a later commit. File references are to mit-learn unless they say otherwise. The values under "Deployed settings" are what the Pulumi program sets, not what a pod reports. "Live collections" and "Decisions" were added on 2026-12-02 from mit-learn `main` at `bc4870b28` and read-only calls to the production Qdrant cluster.

## Deployed settings

Set for QA and Production in ol-infrastructure `src/ol_infrastructure/applications/mit_learn/__main__.py` (lines 1529-1585). Stack config is applied over that dict (`__main__.py:1632`), and the CI stack overrides `QDRANT_DENSE_MODEL` to `text-embedding-3-small` (`Pulumi.CI.yaml:89`), so CI vectors have a different model and vector name. The defaults in `main/settings.py` are different (a local gensim encoder and a hashing sparse encoder), so a local Learn stack does not reproduce production vectors.

| Setting | Deployed value | Effect |
|---|---|---|
| `QDRANT_ENCODER` | `vector_search.encoders.litellm.LiteLLMEncoder` | dense vectors come from an embeddings API call through LiteLLM |
| `QDRANT_DENSE_MODEL` | `text-embedding-3-large` | dense model, and the name of the dense vector |
| `QDRANT_SPARSE_ENCODER_V2` | `vector_search.encoders.qdrant_cloud.QdrantCloudEncoder` | sparse vectors are computed by Qdrant Cloud inference, not by Learn |
| `QDRANT_SPARSE_MODEL_V2` | `qdrant/bm25` | sparse model; the sparse vector is named `bm25` |
| `QDRANT_COLLECTION_NAME` | `mitlearn-<stack>` (e.g. `mitlearn-production`) | base name of the three collections |
| `QDRANT_HOST` | `cluster_url` output of the `mitlearn.<stack>` Qdrant Cloud stack | |
| `QDRANT_API_KEY` | Vault `qdrant` secret, key `api_key_v2` (`k8s_secrets.py:198`) | |
| `LITELLM_TOKEN_ENCODING_NAME` | `cl100k_base` | chunk sizes are counted in tokens of this encoding |
| `CONTENT_FILE_EMBEDDING_CHUNK_SIZE` | `512` | |
| `CONTENT_FILE_EMBEDDING_CHUNK_OVERLAP` | `51` | |
| `EMBEDDING_SCHEDULE_MINUTES` | `120` | period of the two "embed new" beat tasks |
| `QDRANT_ENABLE_INDEXING_PLUGIN_HOOKS` | `True` | resource and content-file writes queue embedding tasks |
| `QDRANT_CHUNK_SIZE` | `8` (QA and Production stack config) | ids per `generate_embeddings` task |

`LITELLM_CUSTOM_PROVIDER` and `LITELLM_API_BASE` are not set by the Pulumi program, so the settings defaults apply: provider `openai`, no API base. The key is `OPENAI_API_KEY` from the Vault `openai` secret.

Library pins in mit-learn `pyproject.toml`: `litellm==1.96.2`, `qdrant-client[fastembed]~=1.18.0`, `tiktoken>=0.13,<0.14`, `langchain-text-splitters>=1.1.2`.

## Collections

`vector_search/constants.py:4-6` names them from the base name:

- `<base>.resources`: one point per learning resource.
- `<base>.content_files`: one point per chunk of a content file, plus the chunks of each resource's metadata document.
- `<base>.topics`: one point per topic name.

All three are created with the same parameters (`vector_search/utils.py:259-303`). The live collections differ in places; see "Live collections" below.

- a named dense vector, cosine distance, sized by embedding the string `test` and taking the length of the result (`encoders/base.py:34-38`). OpenAI documents 3072 as the default length for `text-embedding-3-large`, and the live collections are 3072.
- a named sparse vector with an on-disk index and the IDF modifier. The code comment says the live collections were switched to IDF by hand.
- `shard_number=6`, `replication_factor=2`, `on_disk_payload=True`, binary quantization held in RAM, HNSW in RAM, `default_segment_number=2`, `prevent_unoptimized=True`.
- strict mode on, with unindexed filtering refused for both reads and updates. A filter, a delete-by-filter or a `set_payload`-by-filter on a payload key with no index is rejected.

The vector name is the second `/`-separated segment of the model name, or the whole name when there is no `/` (`encoders/base.py:17-26`): `text-embedding-3-large` and `bm25`.

Payload indexes are listed in `vector_search/constants.py`: `QDRANT_LEARNING_RESOURCE_INDEXES` (25 keys), `QDRANT_CONTENT_FILE_INDEXES` (`key`, `title`, `platform.code`, `offered_by.code`, `file_extension`, `run_readable_id`, `resource_readable_id`, `edx_module_id`, `url`) and `QDRANT_TOPIC_INDEXES` (`name`).

### Live collections

Read on 2026-12-02 from the production cluster (`mitlearn-production`) with `get_collection`, `get_aliases`, `/telemetry` and `/metrics`. The cluster has no aliases.

| Collection | Points | Dense vector | `bm25` modifier | Shards x replicas | Payload indexes |
|---|---|---|---|---|---|
| `content_files` | 15,491,317 | `text-embedding-3-large`, 3072, cosine | IDF | 6 x 2 | the 9 in `QDRANT_CONTENT_FILE_INDEXES` |
| `topics` | 112 | same | none | 6 x 2 | `name` |
| `resources` | 12,664 | same | IDF | 2 x 3 | 28 |

All three use binary quantization held in RAM. Two things differ from the code: `topics` has no IDF modifier, and `resources` is 2 x 3 where the create code above makes 6 x 2. A platform collection should copy the live settings, not the code's.

The cluster is 3 `core1` nodes (4 vCPU, 32 GiB RAM) on the performance storage tier, each with 351 GiB of disk: the package's 128 GiB plus 223 GiB extra (Qdrant Cloud cluster API, `configuration.packageId` and `state.resources.disk`, read 2026-12-03). Each node holds 4 of the 12 `content_files` shard replicas: 10,339,173 points, 122.9 GiB of vectors and 34.3 GiB of payload, before the HNSW graph and payload indexes. Each node has 15.7 to 16.5 GiB resident.

## Point ids

Every id except a topic's is `str(uuid.uuid5(uuid.NAMESPACE_DNS, key))` (`vector_search/utils.py:333-343`). The key depends on the kind of point (`vector_point_key`, `utils.py:1532-1568`), where `platform` is the resource's `platform.code` or an empty string:

| Point | Collection | Key |
|---|---|---|
| learning resource | `resources` | `{platform}.{readable_id}` |
| content file chunk | `content_files` | `{platform}.{resource_readable_id}.{run_readable_id}.{key}.{chunk_number}` |
| resource metadata chunk | `content_files` | `{platform}.{readable_id}.course_information.{chunk_number}` |

`run_readable_id` is an empty string in the key when the content file has no run. The payload gets the resource's `readable_id` as a fallback `run_readable_id`, the key does not (`utils.py:598-616`).

A topic's point id is its `LearningResourceTopic.topic_uuid`, a random UUID stored in Learn's database (`utils.py:395`). The platform has it as `learningresourcetopic_uuid` in `stg__mitlearn__app__postgres__learning_resources_learningresourcetopic`.

## What gets embedded

### Learning resources

One vector per resource. The text is built by `_learning_resource_embedding_context` (`utils.py:534-588`):

1. The resource's metadata document rendered as markdown by `LearningResourceMetadataDisplaySerializer.render_markdown()` (`learning_resources/serializers.py:1200`), under the heading `# Information about this <resource_type>:`. This is the text of the resource drawer: title, description, instructors, prices, dates, levels, topics. For a program it includes child courses read from the database at render time.
2. A `**Course numbers:**` section.
3. `## Content` followed by the `content` of every content file attached directly to the resource (not the files of its runs).

The result is truncated to the model's `max_input_tokens` as LiteLLM reports it, counted with the model's tiktoken encoding (`encoders/utils.py:53-112`). When the limit or the encoding can't be found it cuts at 20,000 characters instead. There is no chunking.

Re-embedding is gated by a checksum: `md5("{RESOURCE_EMBEDDING_VERSION}\n{text}")`, with `RESOURCE_EMBEDDING_VERSION = 1`, stored in the payload as `embedding_checksum` (`utils.py:772-808`). When the stored value matches, only the payload is overwritten.

### Content files

The text is the content file's `content` field. Files with empty content get no points.

- A file with `file_type == "marketing_page"` or `file_extension == ".md"` is split on markdown headers (levels 1 to 4, headers kept), then by the recursive splitter. A chunk that lost its heading gets the header path prepended (`utils.py:441-489`).
- Everything else goes straight to `RecursiveCharacterTextSplitter.from_tiktoken_encoder(encoding_name="cl100k_base", chunk_size=512, chunk_overlap=51)` (`utils.py:411-431`).

Empty chunks are dropped but keep their index, so `chunk_number` can have gaps. Chunks are sent to the embeddings API 527 at a time (`min(2048, int(300000 * 0.9 / 512))`, `utils.py:966-972`).

Re-embedding is gated on the payload `checksum` of chunk 0 against the content file's `checksum` (md5 of the extracted text). On a mismatch every point for the file is deleted by filter on `key`, `resource_readable_id`, `platform.code` and, when the file has one, `run_readable_id`, then the new chunks are upserted. On a match the payload of every chunk of the file is still rewritten with `set_payload` (`update_content_file_payload`, `utils.py:720-741`).

Summaries are part of the same pass. Before chunking, `ContentSummarizer` (an LLM call) fills or rewrites `summary` and `flashcards` on the content file when the run uses summaries, and the refreshed values go into the payload (`utils.py:1080-1115`, `1195-1220`).

### Resource metadata chunks

`_embed_course_metadata_as_contentfile` (`utils.py:869-943`) writes each resource's metadata document into `content_files` as well. It is split with `RecursiveJsonSplitter(max_chunk_size=2048)` (4 characters per token times 512) and each fragment is rendered back to markdown under the same heading. The payload has `key = "{platform}.{readable_id}.course_metadata"`, `file_type = "course_metadata"`, `file_extension = ".txt"`, and `run_readable_id` set to the resource's `readable_id`. These chunks have their own gate: md5 of `str(render_document())` against the chunk-0 `checksum`, then a delete by `key` (`utils.py:886-904`).

### Topics

`embed_topics` (`utils.py:346-408`) embeds each topic's `name` and stores `{"name": name}`. It diffs topic names against the collection, embeds new ones and deletes the ones that are gone.

### Sparse vectors

With the deployed encoder, Learn sends `models.Document(text=<same text as the dense vector>, model="qdrant/bm25")` and the client is built with `cloud_inference=True` (`encoders/qdrant_cloud.py:36-49`, `utils.py:98-112`). Qdrant computes the sparse vector. The encoder also passes `options={"openai-api-key": settings.OPENAI_API_KEY}` on every document, including BM25 ones; the platform should not copy that. Resource, metadata-chunk and topic points are written with both vectors or, when the dense vector is all zeros, with neither (`points_generator`, `utils.py:161-166`). Content-file chunks always carry both.

## Payloads

### `resources`

The payload is the whole search document: the output of `serialize_learning_resource_for_bulk` (`learning_resources_search/serializers.py:842`), which is `LearningResourceSerializer` plus the search-only fields, plus `embedding_checksum`. It carries Learn's database ids, nested runs, topics, departments, instructors, images, `views`, `featured_rank`, `completeness`, `resource_age_date` and the attached content files.

Learn serves search hits from this payload without a database read. `VECTOR_SEARCH_RESOURCES_FROM_PAYLOAD` defaults to `True` (`main/settings.py:939`) and the Pulumi program does not override it. So the payload is the API response for a search hit, minus the keys in `RESOURCES_PAYLOAD_EXCLUDE` and a few fields trimmed in Python (`utils.py:1330-1367`).

`featured_rank` is rewritten daily by filter (`update_featured_ranks`), outside the embedding path.

### `content_files`

Per chunk (`utils.py:1039-1050`): `resource_point_id` (the id of the parent resource's point), `chunk_number`, `chunk_content`, and whichever of these the serialized content file has: `key`, `course_number`, `platform`, `offered_by`, `file_extension`, `content_feature_type`, `run_readable_id`, `resource_readable_id`, `run_title`, `edx_module_id`, `content_type`, `description`, `title`, `url`, `file_type`, `summary`, `flashcards`, `checksum`. `platform` and `offered_by` are the serializer's objects, filtered on as `platform.code` and `offered_by.code`.

### `topics`

`{"name": <topic name>}`.

## When Learn embeds

- On write: with the plugin hooks on, upserting or unpublishing a resource queues `generate_embeddings` or `remove_embeddings` (`learning_resources_search/plugins.py`).
- After a run's content files load: `content_files_loaded` (`plugins.py:276-305`) queues `remove_unpublished_run_content_files` and then `embed_run_content_files` (`vector_search/tasks.py:474-578`). That task compares each file's checksum and the fields in `CONTENT_FILE_PREPASS_PAYLOAD_FIELDS` (title, description, url, file_type, file_extension, content_type, edx_module_id, summary, flashcards) with the chunk-0 payload, embeds only the files that differ, and removes the points of files that no longer have content.
- Marketing pages: `marketing_page_for_resources` (`learning_resources/tasks.py:947`) scrapes a resource's page, stores it as a run-less content file (`file_type` `marketing_page`, extension `.md`, `key` the URL) and embeds it with `overwrite=True`. The platform builds the page text for every source Learn scrapes in `integrations__learn__marketing_pages` (MIT Professional Education and Sloan from the sections of their fetched pages, the rest from its own data), one row per resource with the same `file_type` and extension and the resource's current URL as `key`; nothing embeds those rows yet.
- `embed_new_learning_resources` and `embed_new_content_files`: every 120 minutes, for rows created in the last 180 minutes, `overwrite=False` (existing points are skipped).
- `sync_topics`: 06:00, 18:00 and 23:00 UTC.
- `embeddings_healthcheck`: Saturdays 06:00 UTC, reports resources and content files with no points to Sentry.
- `tune_qdrant_collections`: 10:00 UTC daily, adjusts optimizer thresholds to the point count.

`generate_embeddings` is rate limited to 200 tasks a minute and retries Qdrant errors three times with backoff up to 10 minutes.

Which rows get points: resources that are published or in test mode, and published content files of every run of those resources, not only the best run (`qdrant_content_files`, `utils.py:1294-1304`).

Deletion is not symmetric with publication. When a run of a source in `QDRANT_RETAINED_SOURCES` (mitxonline, xpro, oll, canvas at `bc4870b28`, `learning_resources/etl/constants.py:114-119`; mit_edx left it when mit-learn #4193 retired that source) is unpublished, its content-file points stay (`plugins.py:224-246`). They go when the run or the resource is deleted. A platform writer that deletes what is absent from the current models would remove points Learn keeps.

Three management commands also write: `generate_embeddings` (full or by-id re-embed, optionally recreating the collections), `create_qdrant_collections` and `sync_topic_embeddings`.

## What reads the points

- The vector search API, from the payload as described above.
- OpenSearch indexing copies each resource's dense vector out of the `resources` collection, by `readable_id` filter and dense vector name (`learning_resources_search/indexing_api.py:382-395`).
- `get_similar_topics_qdrant` and `get_similar_resources_qdrant` (`learning_resources_search/api.py:1032`, `1215`) look a resource's point up by its id.

A second writer or a separately named collection has to keep these working.

## What this means for the platform assets

The task descriptions for Cohort 5 were written in June against a simpler picture. Four things differ.

1. The `resources` payload cannot be produced from the `integrations__learn__*` models. It is the output of Learn's DRF serializers, keyed by Learn's database ids, and it is what the search API returns. A platform asset that upserts whole points into `<base>.resources` would have to reproduce those serializers, and any drift would show up as wrong API responses.
2. The dense text for a resource is also serializer output (the metadata markdown), so the platform cannot compute a vector that matches `embedding_checksum` without the same rendering.
3. Sparse vectors need no platform code. Sending the text as a `Document` to a client with cloud inference on is the whole of it.
4. Content-file embedding is interleaved with LLM summarization, which writes back to Learn's database.

The content-file points are the tractable part. `integrations__learn__content_files` and `integrations__learn__ocw_content_files` carry `key`, `run_readable_id`, `checksum`, `content` and most of the payload fields, so the chunking and most of the payload can be reproduced. They cover mitxonline, xpro and OCW only; the collection also holds oll, canvas and marketing-page files (and held mit_edx files; mit-learn #4254 added a command that deletes them). For mitxonline and xpro OLX blocks the model's text approximates Tika's (the `content` column description in `_integrations__learn__cohort4__schema.yml`), so for those files point ids will match Learn's but checksums and chunks will not. They do not carry `resource_readable_id` or the platform code, and the point id needs both, so the embedding asset has to join each file to its run's resource in the catalog models (that join is not written yet). The embedding asset has to read these models and not the extracted text upstream of them. `integrations__learn__content_files` marks every row published, and Learn's visibility rules (staff-only subtrees, unreferenced static files and the rest of `excluded_olx_paths`) are applied in the model, since #2812. Text embedded from an earlier layer would put content Learn hides into search. Also missing: `summary`, `flashcards`, `run_title`, `course_number`, `content_feature_type` (the OCW model has `content_tags`) and the `platform` / `offered_by` objects.

## Decisions

Made on 2026-12-02, except where noted.

### The platform writes its own content-file collection on Learn's cluster

The platform writes content-file points to `<base>.platform_content_files` (the `learn_v1_content_files` strategy's collection in `dg_projects/ml/ml/embedding_strategies.yaml`), not into Learn's live `content_files`. Two writers on one collection would undo each other: Learn's payload pre-pass rewrites any payload that differs from its database, and its re-embed replaces a file's points whenever the checksums differ, which they will for Open edX files. Point ids are still Learn's, so the two collections can be compared id by id.

The comparison needs no Learn deploy: the content-file search endpoint takes `collection_name` and queries `<base>.<collection_name>` (`vector_search/views.py:842-846`, `bc4870b28`), and learn-ai's client already passes it through.

Cutover is a settings change in mit-learn, which the data platform team makes: Learn reads the content-file collection's connection (host, API key and collection name) from settings that default to today's values. Switching, and rolling back, is then configuration. Today one constant names the collection for both reads and writes (`vector_search/constants.py:5`) and one cached client serves every collection (`vector_search/utils.py:98-125`).

Learn searches one content-file collection, so the switch moves every category at once, and it waits until the platform's collection covers everything in the live one. Today the platform builds MITx Online, xPRO, OCW, Canvas and OLL files only. The live collection also holds marketing-page files and every resource's course-metadata chunks, and the parity check (`dg_projects/ml/ml/assets/learn_embedding_checks.py`) compares one run's points at a time, so it never sees a category the platform does not build. Before the switch, the `learn_content_file_collection_coverage` asset in the ml code location counts points per `platform.code` and `file_type` in the two collections, read from scrolled payloads, since strict mode refuses a filter on `file_type`, which has no index. Its `platform_collection_covers_learn` check warns for every category with points in Learn's collection and none in the platform's; a category with fewer points is covered, since the platform chunks approximated OLX text. It reads every point's payload from disk on Learn's serving cluster, so it has no automation, sits in its own group (`learn_embedding_coverage`), is materialized by hand, and in production should run off-peak. Like the parity check it is not defined in dev. Each uncovered category could be built by the platform, written into the platform's collection by Learn, or retired on purpose. Every one is to be built by the platform, so Learn never writes the platform's collection. Of the four categories decided below, Canvas and OLL files are embedded so far: the `learn_v1_content_files` strategy reads MITx Online, xPRO, OCW, Canvas and OLL files (`CONTENT_FILE_SOURCES` in `dg_projects/ml/ml/lib/learn_embeddings.py`).

- Marketing pages (decided 2026-12-07): the platform builds their text as well as their points, for every source Learn scrapes. `integrations__learn__marketing_pages` has the OCW, MITx Online, xPRO, MIT Professional Education, Sloan and OLL pages. A program's page ends with its courses' pages under "## Program Contents", as Learn's does, with their headings two levels lower so that a chunk keeps the program's title. Learn's skills prompt (`_prepare_marketing_page` in `learning_resources/credentials.py`) drops a page's prerequisites only under a `#` or `##` heading, so it has to accept deeper ones before Learn reads these pages.
- Canvas content files (decided 2026-12-10): embedded from `integrations__learn__canvas_content_files`, with each run's resource from `integrations__learn__canvas_courses` and platform code `canvas`. Learn's legacy Canvas ETL reads PDFs with its `OCR_MODEL` language model, falling back to Tika, where the platform reads them with Tika. Point ids do not depend on the text, so every chunk number both sides have gets the same id, while texts, checksums and the number of chunks can differ. The warehouse pull (mit-learn #4416) stores the view's Tika text, so they agree once the warehouse owns Canvas content files. QA loads no Canvas archives, so Canvas files are embedded in production only.
- OLL content files (decided 2026-12-10): OLL has no LMS, so the openedx code location reads the course archives Learn's OLL ETL reads (`open-learning-library/courses/` in the landing zone), repacks each with Studio's `course/` root and runs the Open edX extraction assets on it (`dg_projects/openedx/openedx/assets/oll.py`). Its files load into the `raw__openedx__s3__*` tables as a fourth deployment, `oll`, and reach `integrations__learn__content_files` with Learn's run id, which drops the `course-v1:` prefix of the run's `course.xml` id. Each run's resource comes from `integrations__learn__oll_courses`, platform code `oll`. QA's landing zone holds a copy of production's 30 archives (copied 2026-12-10), so OLL files are embedded in QA as well. Learn's collection has OLL files for 29 of the 30 archives' runs (scrolled 2026-12-10). The 30th, `MITx+0.503x+T2020`, is a published Learn run with no content files there, so the platform's collection will hold files Learn's does not.
- Course-metadata chunks (decided 2026-12-10): the platform is to render each resource's metadata document from its catalog views, in Learn's format, and can add courseware knowledge to it once extraction covers enough courses. The `learn_v1_course_metadata` strategy does this for MITx Online, xPRO and its partner platforms, OCW, OLL, MIT PE, Sloan, podcasts, YouTube and Climate articles. dbt gives each resource's stored fields as Learn's loaders would keep them (`integrations__learn__resource_metadata` and its `_runs`, `_program_children` and `_topics` models). The ml location renders the document with a port of `LearningResourceMetadataDisplaySerializer` (`dg_projects/ml/ml/lib/learn_course_metadata.py`), chunks it with the `json_markdown` chunker, and projects it into the platform's content files collection with Learn's point ids and payload (`course_metadata_qdrant_projection`). OVS, Global Alumni and Emeritus resources, and the OCW videos Learn matches to OCW courses, are not rendered yet.

Learn's content-file embedding tasks keep its original collection current through a rollback window after the switch, so reverting the settings restores search, and stop when that window closes.

The platform's collection copies the live `content_files` settings (table above), not the create code's.

The ml code location writes the collection with `qdrant_projected_points__content_file`, one course run at a time, and `platform_topics` with `qdrant_projected_points__topic` (`dg_projects/ml/ml/assets/learn_qdrant_projection.py`), in qa and production only. Its key is scoped to the two platform collections (Vault `secret-data/pipelines/qdrant_platform`, written by ol-infrastructure's mit_learn stack), so it cannot touch Learn's collections and cannot create collections. `bin/qdrant-platform-collections.py` creates them once per cluster, with an admin's key, copying the live collections' vectors, quantization, HNSW, optimizer and strict-mode settings and their payload indexes, at replication 1. The projection's sensor is stopped by default; the first projection of each collection is a backfill launched by hand.

The payload carries every key of `QDRANT_CONTENT_FILE_PARAM_MAP` (mit-learn's `vector_search`), because Learn's content-file search filters on `offered_by.code` (`ContentFileVectorSearchRequestSerializer`) and returns the payload to its callers. The file's own fields (key, checksum, title, description, url, content type, file type and extension, edX module id, the run and resource ids) come from the files model. An OCW file's description is the HTML OCW published, which Learn's warehouse loader passes through `clean_data` (`transform_ocw_row`), so the payload cleans it the same way (`ol_orchestrate.lib.learn_html`); a page's is kept as it is, as in Learn. The run- and Learn-owned fields (`platform`, `offered_by`, `course_number`, `run_title`) come from each run's row of `integrations__learn__content_file_runs`, or `integrations__learn__canvas_content_file_runs` for Canvas, and `offered_by.channel_url` is built from Learn's `APP_BASE_URL` (`LEARN_APP_BASE_URL` on the ml deployment). `content_feature_type` is OCW's file content tags, empty for the other sources. `summary` and `flashcards` get Learn's model defaults (`""` and `[]`) until the platform generates them.

### A separate or self-hosted cluster only for a cost or capability gain

A separate cluster, self-hosted or Qdrant Cloud, is an option, not a requirement, and is decided at cutover. On the platform side it is one Vault path (`QdrantResource` reads `host` and `api_key`). On Learn's side it needs the connection settings above. Self-hosting may lose Qdrant Cloud inference for `qdrant/bm25`, which would move BM25 encoding into Learn's query path. Cloud inference is only used for the sparse vectors, and Qdrant 1.20.0 added BM25 scoring on a full-text payload index (https://qdrant.tech/blog/qdrant-1.20.x/#how-it-works): Qdrant scores the indexed text itself, with no sparse vector or inference model, and the text query can be combined with a dense query in hybrid search. Moving the sparse side to it would drop the dependence on Cloud inference on any cluster. It needs the cluster on 1.20 or later, a `text` index with `bm25` scoring on the embedded text field, and Learn's hybrid query changed from a sparse-vector prefetch to a text query. None of that is checked against the live clusters here.

The cost model below makes the same cluster the cheaper choice by a wide margin.

### The cost of a second content-file collection

Rates are the Qdrant Cloud booking catalogue for AWS us-east-1, read through the management API on 2026-12-02 and 2026-12-03. The catalogue's `unitIntPricePerHour` gives no unit; 1e-5 USD is assumed. At that rate the live clusters (production 3 x `core1` on the performance tier with 223 GiB extra disk, QA 3 x `mx2`, CI 1 x `gpx2`) come to $1,881.96 for November's 720 hours, $228 under November 2026's Marketplace charge ($2,109.91, "Qdrant Vector Database" in Vantage). What the other $228 is (Marketplace fees, backups, inference) is not known. Production alone is about $1,626 a month. Extra disk is 61 units per GiB-hour, $0.445 per GiB-month per node.

A second copy at replication 2 needs about 380 GiB of disk per node (twice the measured 157 GiB, plus indexes and 20% headroom), against 351 GiB today, and about 22 GiB of RAM per node (16.5 GiB today plus about 3.7 GiB of binary-quantized vectors and 1.5 GiB of HNSW graph), which is 69% of 32 GiB and under Qdrant's 80% guideline. So no node change is needed, only disk.

| Option | Change | Added per month |
|---|---|---|
| Same cluster, replication 1 while comparing | none: about 286 GiB per node fits in 351 | $0 |
| Same cluster, replication 2 | about +29 GiB disk per node | about $39 |
| Separate HA cluster | 3 x `mx3` (16 GiB) with about 191 GiB disk | about $578 |

The increase lasts while both collections exist, through the rollback window after cutover; then Learn's `content_files` is dropped. The platform's collection runs at replication 1 during the comparison, since Learn does not serve from it yet, and is raised to replication 2 when the comparison ends, before the settings switch. The disk change goes through ol-infrastructure's `qdrant_cloud` stack (`desired_disk_gib`).

### The platform generates summaries and flashcards, and Learn pulls them

Today Learn summarizes inside the content-file embedding pass (`vector_search/utils.py:1222-1246`, `bc4870b28`) and nowhere else except the `generate_summary_flashcards` command. A file is summarized when it matches an active `ContentSummarizerConfiguration` (platform, content type, extension) and it already has a summary, its resource has `require_summaries`, or another file of its run has one. In production one configuration is active: MITx Online transcripts (`.srt`, `.vtt`) with `gpt-4o-mini`. 2,121,874 content files have a summary (1,365,066 published), including files created on 2026-12-01, so it is still running.

Both fields go into the payload of every chunk of a file (`QDRANT_CONTENT_FILE_PARAM_MAP`, and the serialized file is each chunk's metadata), but they are not embedded or indexed. Their reader is the AI drawer on video blocks in the MITx Online LMS, which fetches Learn's `/learn/api/v1/contentfiles/?edx_module_id=<transcript>` (ol-infrastructure `edxapp/k8s_configmaps.py:208`) and renders the flashcards with smoot-design's `FlashcardsScreen`, so it reads Learn's database. No reader of the Qdrant copy was found in learn-ai, mit-learn's frontends or open-edx-plugins.

The platform takes over generating them, and Learn pulls them from the warehouse with the rest of the content-file contract. `integrations__learn__content_files` has no `summary` or `flashcards` columns today (`docs/learn_marts_contract.md`), so this extends that model and its contract, which Learn's pull reads. The platform asset has to backfill the existing summaries from raw rather than regenerate them, summarize again only when a file's checksum changes, produce the flashcards JSON `FlashcardsScreen` reads, and reproduce the eligibility rule above or replace it on purpose. At cutover Learn turns its summarizer off for the files the platform owns. The platform payload can carry both fields so search API responses do not change.

### Vectors are stored in Iceberg

Answered on 2026-10-22 by `docs/design/embedding_substrate_and_search_engine.md`: the platform stores every chunk and vector in Iceberg, and Qdrant is a projection that can be rebuilt without paying for embeddings again.

### Learn keeps writing the `resources` collection

Not revisited. The `resources` payload is Learn's search-serializer output, so Learn keeps writing it until content files have been cut over. The alternatives (the platform writes vectors and Learn writes payloads, or Learn stops serving hits from the payload) both need Learn changes, and the choice matters only if resources move.
