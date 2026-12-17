"""LLM summarization of assembled feedback conversations, through ol-llm."""

import logging
import os
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import polars as pl
from ml.lib.iceberg_helpers import upsert_chunk
from ml.lib.warehouse import stored_checkpoint_rows
from ml.resources.opik_auth import OPIK_PROJECT_NAME, seed_prompt_environment
from ol_llm import (
    Attribution,
    BatchFailed,
    BatchKeys,
    BatchReport,
    Chunk,
    LLMResult,
    ManagedPrompt,
    TextTemplate,
    UseCase,
    complete_sync,
    get_prompt,
    load_default,
    process_batch,
)
from ol_llm.batch import RowFailure, rejects_the_row
from ol_orchestrate.lib.constants import DAGSTER_ENV
from pydantic_ai import ModelRetry, RunContext, TextOutput
from pydantic_ai.messages import ModelResponse
from pydantic_ai.settings import ThinkingEffort
from pyiceberg.catalog import Catalog

JOIN_COLS = ["feedback_conversation_pk"]

# Columns added after the table first existed go last, in the order they were
# added: upsert_chunk's union_by_name appends them to an existing table, and
# the io_manager's upsert of the asset's return casts by position.
SUMMARIZE_CHECKPOINT_SCHEMA = {
    **dict.fromkeys([*JOIN_COLS, "source_slug", "conversation_ref"], pl.String),
    "turn_count": pl.Int64,
    "conversation_summary": pl.String,
    "summary_model_version": pl.String,
    "prompt_version": pl.String,
    "embedding_input": pl.String,
    "summarized_at": pl.Datetime(time_zone="UTC"),
    "prompt_template_hash": pl.String,
    "idempotency_key": pl.String,
    "summary_failure": pl.String,
}

# Bounds how many LLM calls a crash can lose (feedback_dagster_asset_spec.md).
SUMMARIZE_CHECKPOINT_BATCH_SIZE = int(
    os.environ.get("SUMMARIZE_CHECKPOINT_BATCH_SIZE", "200")
)

# Each conversation is its own blocking request, so wall-clock time scales with
# call count unless several run at once.
SUMMARIZE_MAX_CONCURRENCY = int(os.environ.get("SUMMARIZE_MAX_CONCURRENCY", "20"))

# A model id in ol-llm's provider:model form. Dev has no Bedrock IAM role, so it
# calls Anthropic with ANTHROPIC_API_KEY; every deployed environment uses Bedrock,
# whose ids are inference profiles. FeedbackSummariesConfig.model overrides this
# per run. The evaluation gate (ml.lib.summarize_gate) tests the deployed model.
DEPLOYED_SUMMARY_MODEL = "bedrock:us.anthropic.claude-haiku-5-5"
SUMMARY_MODEL = os.environ.get(
    "SUMMARY_MODEL",
    "anthropic:claude-haiku-5-5" if DAGSTER_ENV == "dev" else DEPLOYED_SUMMARY_MODEL,
)

# 200 was enough for claude-haiku-4-5 (no thinking), but claude-haiku-5-5 thinks by
# default and thinking counts toward max_tokens, so it can spend the whole budget
# on hidden thinking before any visible output. This leaves headroom for thinking
# plus the summary. Without a cap, pydantic-ai-slim 2.60 sends a Bedrock Claude
# model its maximum output, and Bedrock reserves that much of the
# tokens-per-minute quota for every concurrent request. A conversation whose
# thinking still uses the whole budget fails with LLMInvalidOutput and is recorded
# under its key, which doesn't cover this value, so raising it doesn't resubmit
# those rows: set idempotency_key = 'force-retry' where summary_failure =
# 'LLMInvalidOutput'. A key no SHA-256 hex can equal takes filter_unsummarized's
# key-mismatch path. A null key would not: it reads as a summary from before the
# key, which is resubmitted only when its turn_count changed.
SUMMARY_MAX_TOKENS = int(os.environ.get("SUMMARY_MAX_TOKENS", "1024"))
# A 1-3 sentence summary needs little reasoning; low keeps thinking short.
SUMMARY_THINKING: ThinkingEffort = "low"

SUMMARY_PROMPT_NAME = "feedback-summary"

# The embedded default: the version prompts.toml points Production at, as
# `ol-llm-prompts export` committed it. A run uses it with tracing off (local
# development) or when Opik cannot be reached at the start of a run. Deployed
# runs use the Opik version labeled with their environment.
PROMPTS_DIR = Path(__file__).parents[1] / "prompts"
SUMMARY_DEFAULT = load_default(
    SUMMARY_PROMPT_NAME, directory=PROMPTS_DIR, template=TextTemplate
)
SUMMARY_PROMPT = SUMMARY_DEFAULT.template

# Summarized once, after the last chunk, when every conversation a run sent was
# rejected (400/413/422) or a run of rejections opened the circuit (ol-llm's
# BatchReport.request_rejections). process_batch cannot tell a request the model
# refuses for every conversation (e.g. a parameter it no longer takes) from
# conversations each rejected for their own text, and this conversation is known to
# be accepted. Its turns are joined the way int__feedback__conversation joins them,
# and its pk is the Opik thread id of its trace. It is never written to the table.
#
# It is as long as a long conversation, because a probe far shorter than the rows
# would pass a request that rejects only long inputs (a smaller context window, a
# lower body-size cap), and those rows would be recorded as rejected for their own
# text. In production on 2026-12-16, conversation_text was at most 2,074 characters
# for 90% of conversations, 3,561 for 95%, and 7,723 for 99%; this is about the 95th
# percentile, in six turns. A longer conversation rejected that way is still
# recorded.
PROBE_CONVERSATION = {
    "feedback_conversation_pk": "feedback-summaries-probe",
    "conversation_text": (
        "Hello, I enrolled in the verified track of the course last month and paid "
        "for the certificate, but when I open my dashboard the course still shows "
        "the audit badge and the progress page says I am not eligible for a "
        "certificate. I have finished the first four modules, passed every graded "
        "problem set with at least 80%, and submitted the midterm project on time. "
        "I am worried that the payment did not go through or that my grades were "
        "recorded against an old enrollment. My employer is reimbursing the fee "
        "only if I can show the certificate by the end of the quarter, so I need to "
        "know whether I should pay again, contact my bank, or wait. I can send the "
        "receipt from the payment confirmation email if that helps. Could you also "
        "tell me whether switching tracks resets any of the work I already "
        "submitted? I would rather not redo the midterm project.\n---\n"
        "Thank you for writing in, and I am sorry for the confusion. I looked up "
        "your account and the payment was received; there is a single verified "
        "enrollment and no second charge, so please do not pay again or contact "
        "your bank. What happened is that the enrollment was upgraded to verified "
        "after you had already started, and the dashboard badge is cached until the "
        "nightly refresh, which failed to run for a few days last week. The "
        "progress page reads the same cached record, which is why it says you are "
        "not eligible. Your grades are attached to the verified enrollment, and "
        "upgrading a track never resets submitted work, so your problem sets and "
        "the midterm project are all still counted. I have queued a manual refresh "
        "for your account, which usually completes within a few hours.\n---\n"
        "Thanks, that is a relief. I checked again this morning and the badge now "
        "says verified, but the progress page still lists the midterm project as "
        "ungraded even though I received peer feedback on it two weeks ago. Two of "
        "the three peer reviewers gave it full marks and the third left a comment "
        "asking about my data sources but no score. Does the project need all three "
        "scores before it is graded, and is there anything I should do to prompt "
        "the third reviewer? The deadline for the final project is in three weeks "
        "and I want to make sure the midterm is not holding anything up.\n---\n"
        "The project is graded once it has three peer scores, so it is waiting on "
        "the third reviewer. Reviewers who leave a comment without a score are "
        "reassigned automatically after fourteen days, and yours passes that point "
        "tomorrow, so a new reviewer will be assigned and the grade should appear "
        "within a few days after that. You do not need to do anything, and the "
        "pending grade does not block the final project, which opens on schedule. "
        "Once both projects are graded and your overall grade is above the passing "
        "mark, the certificate is issued automatically and appears on your "
        "dashboard and in your profile, where you can download it as a PDF for your "
        "employer. Please reply here if the grade has not appeared by the end of "
        "next week and we will look into it.\n---\n"
        "That makes sense, thank you. One last question: the final project asks for "
        "a dataset of at least ten thousand rows, and the one I planned to use from "
        "my job is confidential. Can I use a public dataset instead, and will the "
        "reviewers be able to see the files I upload? I want to be careful not to "
        "share anything my employer has not approved.\n---\n"
        "Yes, a public dataset is fine and is what most learners use; the project "
        "page links a few that meet the size requirement. Peer reviewers see the "
        "files you upload, so only upload data you are allowed to share. If you "
        "describe your work data in the write-up, describe it in general terms "
        "without names or figures. Good luck with the final project."
    ),
}

logger = logging.getLogger(__name__)


def summary_use_case(model: str) -> UseCase:
    """Return the feedback-summary use case calling ``model``.

    :param model: the model id in ``provider:model`` form.
    :returns: the use case, on the batch profile.
    :rtype: UseCase
    """
    return UseCase(
        app=OPIK_PROJECT_NAME, name=SUMMARY_PROMPT_NAME, profile="batch", model=model
    )


def fetch_summary_prompt() -> ManagedPrompt[TextTemplate]:
    """Fetch the summary prompt labeled with this deployment's environment.

    CI and QA without a labeled version get their own version of SUMMARY_PROMPT
    on first use. Production's label moves only by hand or from the promotion
    job, so there a missing label raises.

    Warns when the labeled version's text differs from the committed export
    (SUMMARY_DEFAULT). The template hash is part of every row's key, so while
    they differ, a run that falls back to the export re-summarizes every
    conversation, and the next run that reaches Opik does it again. When they
    match, a fallback run computes the same keys as one that reached Opik. In
    Production a difference means the label is not where prompts.toml points.

    :returns: the prompt, or SUMMARY_DEFAULT marked degraded when Opik could not
        be reached.
    :rtype: ManagedPrompt[TextTemplate]
    :raises PromptLabelMissingError: in Production, if Opik has no version of the
        prompt labeled production.
    """
    try:
        prompt = get_prompt(
            SUMMARY_PROMPT_NAME, app=OPIK_PROJECT_NAME, default=SUMMARY_DEFAULT
        )
    except LookupError:
        seed_prompt_environment(SUMMARY_PROMPT_NAME, SUMMARY_PROMPT)
        prompt = get_prompt(
            SUMMARY_PROMPT_NAME, app=OPIK_PROJECT_NAME, default=SUMMARY_DEFAULT
        )
    if (
        prompt.source == "registry"
        and prompt.template_hash != SUMMARY_DEFAULT.template_hash
    ):
        logger.warning(
            "Opik's %s %s differs from the %s export in ml/prompts; until "
            "prompts.toml points at it and its export is committed, an Opik "
            "outage re-summarizes every conversation",
            prompt.name,
            prompt.version,
            SUMMARY_DEFAULT.version,
        )
    return prompt


def needs_summary(row: dict[str, Any]) -> bool:
    """Whether a conversation gets an LLM call: every conversation with text does.

    A null conversation_text (redaction hasn't reached it yet) is rejected rather
    than sending the literal string "None" to the LLM; its embedding_input falls
    back to concatenated_turns. Which conversations reach this at all is decided
    upstream, by feedback_summaries' config filters.
    """
    return row["conversation_text"] is not None


def filter_unsummarized(
    source_df: pl.DataFrame, already_summarized_df: pl.DataFrame, keys: BatchKeys
) -> pl.DataFrame:
    """Drop conversations whose stored summary came from this text, prompt, and model.

    The idempotency key covers the conversation text, the prompt's template hash,
    and the model, so a new turn, a prompt edit, or a model change re-submits a
    conversation that has a key (see below for one that doesn't). A run that
    fell back to the embedded prompt computes the same key as one that fetched
    the same text, so an Opik outage re-submits nothing.

    A conversation not stored yet is always kept, with or without text, so a
    skipped one gets its row. A stored one without text is dropped, which leaves
    a summary in place if its text later goes missing. A skipped row has no key
    and is re-submitted once it has text.

    A row summarized before the key existed is re-submitted only when its
    turn_count changed. Re-submitting every one of them, for a deploy or a model
    change, would rewrite every summary and, through the embeddings, move every
    conversation's cluster assignment. Its prompt_version is not compared,
    because it names an Opik version from before the key and the deploy creates
    a new version of the same text, and its model is not, so a model change
    reaches it with its next new turn. The row gets a key the next time it is
    summarized.

    :param source_df: the in-scope conversations.
    :param already_summarized_df: feedback_summaries' join columns, turn_count,
        and summary_model_version, with idempotency_key when the table has it.
    :param keys: the run's prompt and model.
    :returns: the rows of source_df to summarize or record as skipped.
    :rtype: pl.DataFrame
    """
    stored_key = (
        pl.col("idempotency_key")
        if "idempotency_key" in already_summarized_df.columns
        else pl.lit(None, dtype=pl.String)
    )
    stored = already_summarized_df.select(
        *JOIN_COLS,
        stored_key.alias("_stored_key"),
        pl.col("turn_count").alias("_stored_turn_count"),
        pl.col("summary_model_version").alias("_stored_model"),
        pl.lit(True).alias("_stored"),  # noqa: FBT003
    )
    current_key = pl.col("conversation_text").map_elements(
        keys.key, return_dtype=pl.String
    )
    # A keyless row with no model was skipped, not summarized.
    keyless_changed = pl.col("_stored_model").is_null() | (
        pl.col("turn_count").ne_missing(pl.col("_stored_turn_count"))
    )
    return (
        source_df.with_columns(current_key.alias("_current_key"))
        .join(stored, on=JOIN_COLS, how="left")
        .filter(
            pl.col("_stored").is_null()
            | (
                pl.col("_current_key").is_not_null()
                & pl.when(pl.col("_stored_key").is_null())
                .then(keyless_changed)
                .otherwise(pl.col("_current_key") != pl.col("_stored_key"))
            )
        )
        .select(source_df.columns)
    )


# Finish reasons that can come with partial text: max_tokens (thinking shares it
# with the answer) and Bedrock's malformed_model_output.
_CUT_OFF_FINISH_REASONS = frozenset({"length", "error"})


def _complete_summary(ctx: RunContext[None], summary: str) -> str:
    """Send a cut-off or blank summary back to the model once before the row fails.

    A partial summary stored under the current key is never re-submitted. A reply
    with no text at all doesn't reach this: PydanticAI fails it at once when it
    stopped at max_tokens (thinking used the whole budget) and otherwise asks
    again itself.
    """
    response = ctx.messages[-1]
    if (
        isinstance(response, ModelResponse)
        and response.finish_reason in _CUT_OFF_FINISH_REASONS
    ):
        msg = "The summary was cut off. Write the 1-3 sentence summary."
        raise ModelRetry(msg)
    if not summary.strip():
        msg = "The summary was empty. Write the 1-3 sentence summary."
        raise ModelRetry(msg)
    return summary


@dataclass(frozen=True, kw_only=True)
class Summarizer:
    """Summarizes one conversation per call under one prompt and model.

    :param use_case: the feedback-summary use case, from summary_use_case.
    :param prompt: the prompt the run fetched once at its start.
    :param run_id: the Dagster run, for the trace.
    """

    use_case: UseCase
    prompt: ManagedPrompt[TextTemplate]
    run_id: str | None = None

    @property
    def keys(self) -> BatchKeys:
        """The idempotency keys for this prompt and model."""
        return BatchKeys(model=self.use_case.model, prompt=self.prompt)

    def summarize(self, row: dict[str, Any]) -> LLMResult[str]:
        """Summarize one conversation.

        Its trace is filed under the conversation's pk as the Opik thread, so
        every summary of one conversation is listed together.

        :param row: a conversation with text.
        :returns: the result.
        :rtype: LLMResult[str]
        :raises LLMError: on a model failure, a content filter, a reply whose
            thinking used the whole max_tokens, or a summary that was still cut
            off or blank after one retry.
        """
        return complete_sync(
            self.use_case,
            self.prompt.format(conversation_text=row["conversation_text"]),
            output_type=TextOutput(_complete_summary),
            model_settings={
                "max_tokens": SUMMARY_MAX_TOKENS,
                "thinking": SUMMARY_THINKING,
            },
            attribution=Attribution(
                thread_id=row["feedback_conversation_pk"], run_id=self.run_id
            ),
            prompt=self.prompt,
        )

    def summarized_frame(
        self, succeeded: Sequence[tuple[dict[str, Any], LLMResult[str]]]
    ) -> pl.DataFrame:
        """Return the feedback_summaries rows for summarized conversations.

        :param succeeded: each conversation with its result.
        :rtype: pl.DataFrame
        """
        records = []
        for row, result in succeeded:
            provenance = self.keys.provenance(row["conversation_text"], result)
            records.append(
                {
                    **_identity(row),
                    "conversation_summary": result.output,
                    "summary_model_version": provenance.model,
                    "prompt_version": provenance.prompt_version,
                    "prompt_template_hash": provenance.prompt_template_hash,
                    "idempotency_key": provenance.idempotency_key,
                    "embedding_input": "summary",
                    "summarized_at": provenance.processed_at,
                }
            )
        return pl.DataFrame(records, schema=SUMMARIZE_CHECKPOINT_SCHEMA)

    def failed_frame(
        self,
        failures: Sequence[RowFailure[dict[str, Any]]],
        summarized: Mapping[str, dict[str, Any]],
    ) -> pl.DataFrame:
        """Return the feedback_summaries rows for conversations not to retry.

        ol-llm marks a failure that comes from the input under this prompt and
        model with RowFailure.retry_next_run=False: invalid output (e.g. a summary
        still blank or cut off after its retry), a content filter, an exceeded
        usage limit, or a 400/413/422 rejection of the row. Each row gets the
        failed text's idempotency key, so filter_unsummarized drops it until the
        text, the prompt, or the model changes, and summary_failure names the
        error class. Without the key, a failed conversation is submitted again,
        and fails the run when it is the only one, every time the asset runs.
        recorded_failures decides which failures reach this; a row rejection in
        BatchReport.request_rejections does not.

        A conversation summarized before keeps its stored row, with only the key
        and summary_failure replaced, the same as filter_unsummarized leaving a
        summary in place when the text goes missing. Its summary misses the
        failed turn, but its summary embedding and its cluster stay consistent:
        incremental assignment and reclustering skip the concatenated_turns arm,
        so moving it there would leave its old cluster assignment behind. Any
        other conversation gets no summary and every other provenance column
        null, as for a skipped row, so it is embedded from its concatenated turns.

        :param failures: the failures to record, each with retry_next_run False.
        :param summarized: the stored row of each of them that has a summary, by
            feedback_conversation_pk.
        :rtype: pl.DataFrame
        """
        records = []
        for failure in failures:
            row = failure.row
            marks = {
                "idempotency_key": self.keys.key(row["conversation_text"]),
                "summary_failure": type(failure.error).__name__,
            }
            stored = summarized.get(row["feedback_conversation_pk"])
            if stored is None:
                records.append(
                    {
                        **_identity(row),
                        **marks,
                        "embedding_input": "concatenated_turns",
                    }
                )
            else:
                records.append({**stored, **marks})
        return pl.DataFrame(records, schema=SUMMARIZE_CHECKPOINT_SCHEMA)


def recorded_failures(
    report: BatchReport[dict[str, Any]],
) -> list[RowFailure[dict[str, Any]]]:
    """Return the failures summarize_and_checkpoint writes to the table.

    Those are the ones ol-llm says not to retry under the same key, except its
    request_rejections: row rejections that were more likely rejections of the
    request every row makes (e.g. a parameter the model no longer takes). Fixing
    the request does not change a row's key, so recording those would keep the
    rows from being summarized after the fix. They are left out and retried next
    run, as is every failure ol-llm says to retry. summarize_and_checkpoint
    settles them with PROBE_CONVERSATION, so a rejection stays there only when the
    probe failed too: a run whose only conversation is rejected for its own text
    records it.

    :param report: what the batch did, from process_batch or BatchFailed.
    :rtype: list[RowFailure]
    """
    request_rejections = {id(failure) for failure in report.request_rejections}
    return [
        failure
        for failure in report.failures
        if not failure.retry_next_run and id(failure) not in request_rejections
    ]


def skipped_frame(rows: Sequence[dict[str, Any]]) -> pl.DataFrame:
    """Return the feedback_summaries rows for conversations with no text.

    Every provenance column stays null: summary_model_version is the "was this
    LLM-generated" signal, and a null key re-submits the row once it has text.

    :param rows: conversations needs_summary rejected.
    :rtype: pl.DataFrame
    """
    return pl.DataFrame(
        [{**_identity(row), "embedding_input": "concatenated_turns"} for row in rows],
        schema=SUMMARIZE_CHECKPOINT_SCHEMA,
    )


def _stored_summaries(
    catalog: Catalog, table_identifier: str, pks: Sequence[str]
) -> dict[str, dict[str, Any]]:
    """Return the stored row of each of pks that has a summary, by pk.

    A table from before a column was added lacks it, and the row's value for it
    stays null when failed_frame builds the frame.
    """
    return stored_checkpoint_rows(
        catalog,
        table_identifier,
        list(SUMMARIZE_CHECKPOINT_SCHEMA),
        pks,
        present="conversation_summary",
    )


def _identity(row: dict[str, Any]) -> dict[str, Any]:
    return {
        "feedback_conversation_pk": row["feedback_conversation_pk"],
        "source_slug": row["source_slug"],
        "conversation_ref": row["conversation_ref"],
        "turn_count": row["turn_count"],
    }


def summarize_and_checkpoint(  # noqa: PLR0913 -- each is an independent tuning knob
    unsummarized_df: pl.DataFrame,
    summarizer: Summarizer,
    checkpoint_target: tuple[Catalog, str],
    *,
    batch_size: int = SUMMARIZE_CHECKPOINT_BATCH_SIZE,
    max_concurrency: int = SUMMARIZE_MAX_CONCURRENCY,
    log: logging.Logger = logger,
) -> tuple[pl.DataFrame, BatchReport[dict[str, Any]]]:
    """Summarize unsummarized_df in chunks, upserting each as it completes.

    Conversations without text are upserted first as skipped rows. A
    conversation whose failure ol-llm says not to retry is upserted with its
    key and error class, keeping any summary it already had (see
    Summarizer.failed_frame and recorded_failures). Any other failed
    conversation is left out of the table, so the next run submits it again.
    process_batch stops the run when its circuit breaker opens (an outage, a
    rate limit that outlasts the retries, a rejected credential, or a run of
    rejected rows); everything upserted before that stays.

    :param unsummarized_df: the rows filter_unsummarized kept.
    :param summarizer: the run's summarizer.
    :param checkpoint_target: the catalog and "database.table" to upsert into.
    :param batch_size: conversations per chunk, so per upsert.
    :param max_concurrency: conversations of a chunk summarized at once.
    :param log: where to log progress, e.g. Dagster's context.log.
    :returns: every row upserted, and what the batch did.
    :rtype: tuple[pl.DataFrame, BatchReport]
    :raises BatchFailed: if the circuit opened, or every attempted call failed,
        after recording the failures recorded_failures returns for it.
    """
    catalog, table_identifier = checkpoint_target
    upserted: list[pl.DataFrame] = []

    def checkpoint(chunk_df: pl.DataFrame) -> None:
        # feedback_summaries is in non_dbt_singleton_tables()
        # (ol_orchestrate.lib.iceberg_maintenance), so nightly maintenance expires
        # the snapshots each chunk writes.
        written = upsert_chunk(catalog, table_identifier, chunk_df, JOIN_COLS)
        # An empty chunk comes back in SUMMARIZE_CHECKPOINT_SCHEMA order, not the
        # table's, and concat matches columns by position.
        if written.height:
            upserted.append(written)

    rows = unsummarized_df.to_dicts()
    checkpoint(skipped_frame([row for row in rows if not needs_summary(row)]))

    def failure_rows(failures: list[RowFailure[dict[str, Any]]]) -> pl.DataFrame:
        summarized = _stored_summaries(
            catalog,
            table_identifier,
            [failure.row["feedback_conversation_pk"] for failure in failures],
        )
        return summarizer.failed_frame(failures, summarized)

    def persist(chunk: Chunk[dict[str, Any], LLMResult[str]]) -> None:
        # A row rejection waits for the end of the batch, because only the final
        # report says whether it belongs to a run of rejections of the request
        # (BatchReport.request_rejections), which can span chunks. Unlike invalid
        # output it spent no tokens, so losing it to a crash costs nothing.
        recorded = [
            failure
            for failure in chunk.failed
            if not failure.retry_next_run and not rejects_the_row(failure.error)
        ]
        checkpoint(
            pl.concat(
                [
                    summarizer.summarized_frame(chunk.succeeded),
                    failure_rows(recorded),
                ]
            )
        )

    def record_row_rejections(report: BatchReport[dict[str, Any]]) -> None:
        rejections = [
            failure
            for failure in recorded_failures(report)
            if rejects_the_row(failure.error)
        ]
        if rejections:
            checkpoint(failure_rows(rejections))

    try:
        report = process_batch(
            [row for row in rows if needs_summary(row)],
            summarizer.summarize,
            persist,
            chunk_size=batch_size,
            max_workers=max_concurrency,
            logger=log,
            probe=PROBE_CONVERSATION,
        )
    except BatchFailed as exc:
        record_row_rejections(exc.report)
        raise
    record_row_rejections(report)
    if not upserted:
        return pl.DataFrame(schema=SUMMARIZE_CHECKPOINT_SCHEMA), report
    return pl.concat(upserted), report
