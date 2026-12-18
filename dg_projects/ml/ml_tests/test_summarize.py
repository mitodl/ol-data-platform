"""Tests for ml.lib.summarize."""

from dataclasses import dataclass
from pathlib import Path
from typing import Any

import boto3
import polars as pl
import pytest
from botocore.stub import Stubber
from ml.lib import summarize
from ml.lib.iceberg_helpers import table_exists, upsert_chunk
from ml.resources import opik_auth
from ol_llm import (
    BatchFailed,
    BatchKeys,
    LLMContentFiltered,
    LLMInvalidOutput,
    LLMRateLimited,
    LLMResult,
    ManagedPrompt,
    RowFailure,
    TextTemplate,
)
from ol_llm.pointers import PromptPointers
from ol_llm.testing import override_models
from pydantic_ai.exceptions import ModelHTTPError
from pydantic_ai.messages import ModelMessage, ModelResponse, TextPart, UserPromptPart
from pydantic_ai.models import override_allow_model_requests
from pydantic_ai.models.bedrock import BedrockConverseModel
from pydantic_ai.models.function import AgentInfo, FunctionModel
from pydantic_ai.providers.bedrock import BedrockProvider
from pyiceberg.catalog.sql import SqlCatalog

MODEL = "anthropic:claude-haiku-4-5"
TEXT = "turn one\n---\nturn two"
TEMPLATE = TextTemplate(template="Summarize: {{conversation_text}}", version="v4")
PROMPT = ManagedPrompt(name="feedback-summary", template=TEMPLATE, source="registry")
SUMMARIZER = summarize.Summarizer(
    use_case=summarize.summary_use_case(MODEL), prompt=PROMPT, run_id="run-1"
)


def _conversation_row(**overrides: object) -> dict[str, object]:
    conversation_ref = overrides.get("conversation_ref", "1")
    row = {
        # Distinct from conversation_ref -- these tests don't reimplement dbt's
        # surrogate-key hash, just a fake, stable, per-conversation pk.
        "feedback_conversation_pk": f"pk-{conversation_ref}",
        "source_slug": "zendesk",
        "conversation_ref": conversation_ref,
        "turn_count": 2,
        "conversation_text": TEXT,
        "conversation_text_chars": 600,
    }
    row.update(overrides)
    return row


def _sent_text(messages: list[ModelMessage]) -> str:
    return next(
        part.content
        for message in messages
        for part in getattr(message, "parts", ())
        if isinstance(part, UserPromptPart) and isinstance(part.content, str)
    )


def _summarize(messages: list[ModelMessage], _info: AgentInfo) -> ModelResponse:
    """Echo the conversation back, reject any containing "too long", filter any
    containing "blocked" the way Bedrock does, with no content, and answer any
    containing "blank" with a blank summary.
    """
    text = _sent_text(messages)
    if "too long" in text:
        raise ModelHTTPError(400, "claude-haiku-4-5", body="prompt is too long")
    if "blocked" in text:
        return ModelResponse(parts=[], finish_reason="content_filter")
    if "blank" in text:
        return ModelResponse(parts=[TextPart("  ")])
    return ModelResponse(parts=[TextPart(f"summary of: {text}")])


def _summarize_rejecting_the_probe(
    messages: list[ModelMessage], info: AgentInfo
) -> ModelResponse:
    """_summarize, but reject the probe conversation too, as a model does for a
    request it refuses whatever the conversation.
    """
    if summarize.PROBE_CONVERSATION["conversation_text"] in _sent_text(messages):
        raise ModelHTTPError(400, "claude-haiku-4-5", body="unsupported parameter")
    return _summarize(messages, info)


@dataclass(frozen=True, kw_only=True)
class _RateLimitedSummarizer(summarize.Summarizer):
    """Rate-limits any conversation containing "rate limited", without the batch
    profile's retries.
    """

    def summarize(self, row: dict[str, Any]) -> LLMResult[str]:
        if "rate limited" in row["conversation_text"]:
            msg = "429"
            raise LLMRateLimited(
                msg, use_case="feedback-summary", model=MODEL, retry_after=None
            )
        return super().summarize(row)


def test_needs_summary_summarizes_any_conversation_with_text() -> None:
    row = _conversation_row(turn_count=1, conversation_text_chars=10)

    assert summarize.needs_summary(row) is True


def test_needs_summary_rejects_null_conversation_text() -> None:
    """conversation_text can be null (redaction hasn't reached it yet) even when
    conversation_text_chars is set. Sending None to the LLM must never happen.
    """
    row = _conversation_row(conversation_text=None, conversation_text_chars=10_000)

    assert summarize.needs_summary(row) is False


def test_summary_use_case_is_on_the_batch_profile_in_the_ml_project() -> None:
    use_case = summarize.summary_use_case(MODEL)

    assert use_case.app == "dagster-ml"
    assert use_case.name == "feedback-summary"
    assert use_case.profile == "batch"
    assert use_case.model == MODEL


def test_fetch_summary_prompt_uses_the_embedded_default_with_tracing_off() -> None:
    prompt = summarize.fetch_summary_prompt()

    assert prompt.source == "embedded"
    assert prompt.template == summarize.SUMMARY_DEFAULT


def test_the_embedded_default_is_the_pointed_version() -> None:
    pointers = PromptPointers.load(Path(__file__).parents[1] / "prompts.toml")

    assert pointers.exports == summarize.PROMPTS_DIR
    assert (
        summarize.SUMMARY_DEFAULT.version
        == pointers.prompts[summarize.SUMMARY_PROMPT_NAME]
    )


def _stored(**columns: list[object]) -> pl.DataFrame:
    """feedback_summaries rows, by default written by this run's model at turn 2."""
    rows = len(columns["feedback_conversation_pk"])
    columns = {
        "turn_count": [2] * rows,
        "summary_model_version": [MODEL] * rows,
        **columns,
    }
    return pl.DataFrame(
        columns,
        schema_overrides={
            "idempotency_key": pl.String,
            "summary_model_version": pl.String,
        },
    )


def _key(text: str, keys: Any = None) -> str:
    return (keys or SUMMARIZER.keys).key(text)


def test_filter_unsummarized_keeps_new_conversations_with_or_without_text() -> None:
    source_df = pl.DataFrame(
        [
            _conversation_row(conversation_ref="1"),
            _conversation_row(conversation_ref="2", conversation_text=None),
        ]
    )
    already_summarized_df = pl.DataFrame(
        schema={
            "feedback_conversation_pk": pl.String,
            "turn_count": pl.Int64,
            "summary_model_version": pl.String,
        }
    )

    result = summarize.filter_unsummarized(
        source_df, already_summarized_df, SUMMARIZER.keys
    )

    assert result["conversation_ref"].to_list() == ["1", "2"]
    assert result.columns == source_df.columns


def test_filter_unsummarized_drops_conversations_summarized_with_the_same_key() -> None:
    row = _conversation_row(conversation_ref="1")
    source_df = pl.DataFrame([row])
    already_summarized_df = _stored(
        feedback_conversation_pk=["pk-1"],
        idempotency_key=[_key(TEXT)],
    )

    result = summarize.filter_unsummarized(
        source_df, already_summarized_df, SUMMARIZER.keys
    )

    assert result.height == 0


def test_filter_unsummarized_resubmits_when_the_text_prompt_or_model_changes() -> None:
    """A new turn, a prompt edit, and a model change each change the key."""
    row = _conversation_row(conversation_ref="1")
    source_df = pl.DataFrame([row])
    edited = ManagedPrompt(
        name="feedback-summary",
        template=TextTemplate(template="Summarize briefly: {{conversation_text}}"),
        source="registry",
    )
    stale_keys = [
        _key("an earlier version of the conversation"),
        _key(TEXT, BatchKeys(model=MODEL, prompt=edited)),
        _key(TEXT, BatchKeys(model="anthropic:claude-sonnet-5", prompt=PROMPT)),
    ]

    for stale_key in stale_keys:
        already_summarized_df = _stored(
            feedback_conversation_pk=["pk-1"], idempotency_key=[stale_key]
        )

        result = summarize.filter_unsummarized(
            source_df, already_summarized_df, SUMMARIZER.keys
        )

        assert result["conversation_ref"].to_list() == ["1"]


def test_filter_unsummarized_ignores_whether_the_prompt_came_from_opik() -> None:
    """An Opik outage at the start of a run must not re-summarize every row."""
    row = _conversation_row(conversation_ref="1")
    embedded = ManagedPrompt(
        name="feedback-summary",
        template=TextTemplate(template=TEMPLATE.template),
        source="embedded",
        degraded_reasons=("embedded_prompt",),
    )
    already_summarized_df = _stored(
        feedback_conversation_pk=["pk-1"],
        idempotency_key=[_key(TEXT)],
    )

    result = summarize.filter_unsummarized(
        pl.DataFrame([row]),
        already_summarized_df,
        BatchKeys(model=MODEL, prompt=embedded),
    )

    assert result.height == 0


def test_filter_unsummarized_resubmits_skipped_rows_once_they_have_text() -> None:
    source_df = pl.DataFrame(
        [
            _conversation_row(conversation_ref="1"),
            _conversation_row(conversation_ref="2", conversation_text=None),
        ]
    )
    already_summarized_df = _stored(
        feedback_conversation_pk=["pk-1", "pk-2"],
        summary_model_version=[None, None],
        idempotency_key=[None, None],
    )

    result = summarize.filter_unsummarized(
        source_df, already_summarized_df, SUMMARIZER.keys
    )

    assert result["conversation_ref"].to_list() == ["1"]


def test_filter_unsummarized_reads_a_table_from_before_the_key() -> None:
    source_df = pl.DataFrame(
        [
            _conversation_row(conversation_ref="1"),
            _conversation_row(conversation_ref="2", turn_count=3),
        ]
    )
    already_summarized_df = pl.DataFrame(
        {
            "feedback_conversation_pk": ["pk-1", "pk-2"],
            "turn_count": [2, 2],
            "summary_model_version": ["claude-haiku-4-5", "claude-haiku-4-5"],
        }
    )

    result = summarize.filter_unsummarized(
        source_df, already_summarized_df, SUMMARIZER.keys
    )

    assert result["conversation_ref"].to_list() == ["2"]


def test_filter_unsummarized_keeps_keyless_rows_with_the_same_turns() -> None:
    """Rows summarized before the key existed are not all redone on deploy or on
    a model change: neither their prompt_version nor their model is compared.
    """
    source_df = pl.DataFrame(
        [
            _conversation_row(conversation_ref="1"),
            _conversation_row(conversation_ref="2", turn_count=3),
            _conversation_row(conversation_ref="3"),
        ]
    )
    already_summarized_df = _stored(
        feedback_conversation_pk=["pk-1", "pk-2", "pk-3"],
        summary_model_version=[
            "claude-haiku-4-5",
            "claude-haiku-4-5",
            "claude-sonnet-4-5",
        ],
        prompt_version=["v2", "v2", "v2"],
        idempotency_key=[None, None, None],
    )

    result = summarize.filter_unsummarized(
        source_df, already_summarized_df, SUMMARIZER.keys
    )

    assert result["conversation_ref"].to_list() == ["2"]


def test_filter_unsummarized_keeps_a_summary_whose_text_went_missing() -> None:
    source_df = pl.DataFrame(
        [_conversation_row(conversation_ref="1", conversation_text=None)]
    )
    already_summarized_df = _stored(
        feedback_conversation_pk=["pk-1"], idempotency_key=[_key("the old text")]
    )

    result = summarize.filter_unsummarized(
        source_df, already_summarized_df, SUMMARIZER.keys
    )

    assert result.height == 0


def test_filter_unsummarized_requeues_failures_given_a_non_hash_key() -> None:
    """The requeue instruction at SUMMARY_MAX_TOKENS: a key no hash can equal
    resubmits an LLMInvalidOutput row with a prior summary and unchanged turns,
    which a null key would treat as a keyless summary and drop, and one that
    never had a summary.
    """
    source_df = pl.DataFrame(
        [
            _conversation_row(conversation_ref="1"),
            _conversation_row(conversation_ref="2"),
        ]
    )
    already_summarized_df = _stored(
        feedback_conversation_pk=["pk-1", "pk-2"],
        summary_model_version=[MODEL, None],
        idempotency_key=["force-retry", "force-retry"],
    )

    result = summarize.filter_unsummarized(
        source_df, already_summarized_df, SUMMARIZER.keys
    )

    assert result["conversation_ref"].to_list() == ["1", "2"]


def test_summarizer_sends_the_rendered_prompt_and_returns_the_summary() -> None:
    with override_models(FunctionModel(_summarize)):
        result = SUMMARIZER.summarize(_conversation_row(conversation_text="help"))

    assert result.output == "summary of: Summarize: help"
    assert result.model == MODEL
    assert result.prompt_version == "v4"


def test_summarizer_caps_the_summary_length_and_thinking() -> None:
    sent: list[AgentInfo] = []

    def record(messages: list[ModelMessage], info: AgentInfo) -> ModelResponse:
        sent.append(info)
        return _summarize(messages, info)

    with override_models(FunctionModel(record)):
        SUMMARIZER.summarize(_conversation_row())

    [info] = sent
    assert info.model_settings is not None
    assert info.model_settings["max_tokens"] == summarize.SUMMARY_MAX_TOKENS


def test_summarizer_sends_bedrock_haiku_low_effort() -> None:
    """The thinking setting reaches Bedrock as Anthropic's effort. FunctionModel
    drops it (its profile has no thinking), so this stubs Bedrock's Converse.
    """
    client = boto3.client(
        "bedrock-runtime",
        region_name="us-east-1",
        aws_access_key_id="test",  # pragma: allowlist secret
        aws_secret_access_key="test",  # pragma: allowlist secret
    )
    sent: list[dict[str, Any]] = []
    client.meta.events.register(
        "provide-client-params.bedrock-runtime.Converse",
        lambda params, **_: sent.append(params),
    )
    stubber = Stubber(client)
    stubber.add_response(
        "converse",
        {
            "output": {
                "message": {"role": "assistant", "content": [{"text": "A summary."}]}
            },
            "stopReason": "end_turn",
            "usage": {"inputTokens": 1, "outputTokens": 1, "totalTokens": 2},
            "metrics": {"latencyMs": 1},
        },
    )
    model = BedrockConverseModel(
        "us.anthropic.claude-haiku-5-5",
        provider=BedrockProvider(bedrock_client=client),
    )
    summarizer = summarize.Summarizer(
        use_case=summarize.summary_use_case("bedrock:us.anthropic.claude-haiku-5-5"),
        prompt=SUMMARIZER.prompt,
    )

    with (
        stubber,
        override_models(model),
        override_allow_model_requests(allow_model_requests=True),
    ):
        summarizer.summarize(_conversation_row())

    [params] = sent
    assert params["additionalModelRequestFields"]["output_config"] == {"effort": "low"}


def test_summarizer_fails_a_summary_that_stays_empty() -> None:
    """A thinking model can return no text at all; that row fails, not succeeds."""
    calls: list[int] = []

    def empty(_messages: list[ModelMessage], _info: AgentInfo) -> ModelResponse:
        calls.append(1)
        return ModelResponse(parts=[TextPart("  ")])

    with override_models(FunctionModel(empty)), pytest.raises(LLMInvalidOutput):
        SUMMARIZER.summarize(_conversation_row())

    # Sent back once (output_retries=1) before failing.
    assert len(calls) == 2


def test_summarizer_retries_a_summary_cut_off_at_max_tokens() -> None:
    """Thinking shares max_tokens, so a reply can stop mid-summary; the partial
    text is sent back, not stored.
    """
    replies = [
        ModelResponse(parts=[TextPart("The learner wanted")], finish_reason="length"),
        ModelResponse(parts=[TextPart("The learner wanted a refund.")]),
    ]

    def cut_off_once(_messages: list[ModelMessage], _info: AgentInfo) -> ModelResponse:
        return replies.pop(0)

    with override_models(FunctionModel(cut_off_once)):
        result = SUMMARIZER.summarize(_conversation_row())

    assert result.output == "The learner wanted a refund."


def test_summarizer_retries_a_summary_bedrock_marked_malformed() -> None:
    """Bedrock's malformed_model_output arrives as finish_reason "error"."""
    replies = [
        ModelResponse(parts=[TextPart("The learner")], finish_reason="error"),
        ModelResponse(parts=[TextPart("The learner wanted a refund.")]),
    ]

    def malformed_once(
        _messages: list[ModelMessage], _info: AgentInfo
    ) -> ModelResponse:
        return replies.pop(0)

    with override_models(FunctionModel(malformed_once)):
        result = SUMMARIZER.summarize(_conversation_row())

    assert result.output == "The learner wanted a refund."


def test_summarizer_fails_a_summary_cut_off_twice() -> None:
    def cut_off(_messages: list[ModelMessage], _info: AgentInfo) -> ModelResponse:
        return ModelResponse(parts=[TextPart("The learner")], finish_reason="length")

    with override_models(FunctionModel(cut_off)), pytest.raises(LLMInvalidOutput):
        SUMMARIZER.summarize(_conversation_row())


def test_summarized_frame_records_the_key_and_provenance() -> None:
    row = _conversation_row(conversation_ref="1")
    with override_models(FunctionModel(_summarize)):
        result = SUMMARIZER.summarize(row)

    frame = SUMMARIZER.summarized_frame([(row, result)])

    record = frame.row(0, named=True)
    assert frame.schema == pl.Schema(summarize.SUMMARIZE_CHECKPOINT_SCHEMA)
    assert record["conversation_summary"] == result.output
    assert record["summary_model_version"] == MODEL
    assert record["prompt_version"] == "v4"
    assert record["prompt_template_hash"] == PROMPT.template_hash
    assert record["idempotency_key"] == _key(TEXT)
    assert record["embedding_input"] == "summary"
    assert record["summarized_at"] is not None


def test_skipped_frame_types_its_null_columns() -> None:
    """Regression: Polars infers dtype=Null for an all-None Series, which Iceberg
    (format v2) rejects outright when writing the table.
    """
    frame = summarize.skipped_frame([_conversation_row(conversation_text=None)])

    record = frame.row(0, named=True)
    assert frame.schema == pl.Schema(summarize.SUMMARIZE_CHECKPOINT_SCHEMA)
    assert record["conversation_summary"] is None
    assert record["summary_model_version"] is None
    assert record["idempotency_key"] is None
    assert record["summary_failure"] is None
    assert record["embedding_input"] == "concatenated_turns"


TABLE = "some_db.feedback_summaries"


def _stored_rows(catalog: SqlCatalog) -> pl.DataFrame:
    return catalog.load_table(TABLE).scan().to_polars().sort("conversation_ref")


def test_summarize_and_checkpoint_upserts_skipped_rows_then_each_chunk(
    iceberg_catalog: SqlCatalog, monkeypatch: pytest.MonkeyPatch
) -> None:
    written: list[pl.DataFrame] = []

    def recording_upsert_chunk(*args: Any) -> pl.DataFrame:
        written.append(args[2])
        return upsert_chunk(*args)

    monkeypatch.setattr(summarize, "upsert_chunk", recording_upsert_chunk)
    df = pl.DataFrame(
        [
            *(_conversation_row(conversation_ref=str(i)) for i in range(5)),
            _conversation_row(conversation_ref="5", conversation_text=None),
        ]
    )

    with override_models(FunctionModel(_summarize)):
        result, report = summarize.summarize_and_checkpoint(
            df,
            SUMMARIZER,
            (iceberg_catalog, TABLE),
            batch_size=2,
            max_concurrency=1,
        )

    assert result.height == 6
    assert report.succeeded == 5
    # The skipped row, then chunks of 2, 2, and 1.
    assert [chunk.height for chunk in written] == [1, 2, 2, 1]
    assert written[0]["conversation_ref"].to_list() == ["5"]
    stored = _stored_rows(iceberg_catalog)
    assert stored["conversation_ref"].to_list() == [str(i) for i in range(6)]
    assert stored["embedding_input"].to_list() == ["summary"] * 5 + [
        "concatenated_turns"
    ]


def test_summarize_and_checkpoint_leaves_a_failed_conversation_out(
    iceberg_catalog: SqlCatalog,
) -> None:
    """A conversation whose failure ol-llm says to retry is not upserted, so the
    next run tries it again.
    """
    df = pl.DataFrame(
        [
            _conversation_row(conversation_ref="1", conversation_text="rate limited"),
            _conversation_row(conversation_ref="2"),
        ]
    )
    summarizer = _RateLimitedSummarizer(
        use_case=SUMMARIZER.use_case, prompt=SUMMARIZER.prompt
    )

    with override_models(FunctionModel(_summarize)):
        result, report = summarize.summarize_and_checkpoint(
            df,
            summarizer,
            (iceberg_catalog, TABLE),
            max_concurrency=1,
        )

    assert result["conversation_ref"].to_list() == ["2"]
    assert _stored_rows(iceberg_catalog)["conversation_ref"].to_list() == ["2"]
    assert len(report.failures) == 1
    assert report.failures[0].row["conversation_ref"] == "1"


def test_failed_frame_keeps_the_key_and_error_and_no_summary() -> None:
    error = LLMInvalidOutput("blank", use_case="feedback-summary", model=MODEL)
    frame = SUMMARIZER.failed_frame(
        [RowFailure(_conversation_row(conversation_ref="1"), error)], {}
    )

    record = frame.row(0, named=True)
    assert frame.schema == pl.Schema(summarize.SUMMARIZE_CHECKPOINT_SCHEMA)
    assert record["idempotency_key"] == _key(TEXT)
    assert record["summary_failure"] == "LLMInvalidOutput"
    assert record["conversation_summary"] is None
    assert record["summary_model_version"] is None
    assert record["prompt_template_hash"] is None
    assert record["embedding_input"] == "concatenated_turns"


def test_summarize_and_checkpoint_records_a_filtered_conversation(
    iceberg_catalog: SqlCatalog,
) -> None:
    df = pl.DataFrame(
        [
            _conversation_row(conversation_ref="1", conversation_text="blocked"),
            _conversation_row(conversation_ref="2"),
        ]
    )

    with override_models(FunctionModel(_summarize)):
        result, report = summarize.summarize_and_checkpoint(
            df, SUMMARIZER, (iceberg_catalog, TABLE), max_concurrency=1
        )

    assert result["conversation_ref"].sort().to_list() == ["1", "2"]
    assert type(report.failures[0].error) is LLMContentFiltered
    stored = _stored_rows(iceberg_catalog)
    assert stored["idempotency_key"].to_list() == [_key("blocked"), _key(TEXT)]
    assert stored["conversation_summary"].is_null().to_list() == [True, False]
    assert stored["summary_failure"].to_list() == ["LLMContentFiltered", None]


def test_summarize_and_checkpoint_records_a_rejected_conversation(
    iceberg_catalog: SqlCatalog,
) -> None:
    """A 400 for one row, in a batch where another row succeeded, is about the
    row, so it is recorded like a filtered one.
    """
    df = pl.DataFrame(
        [
            _conversation_row(conversation_ref="1", conversation_text="too long"),
            _conversation_row(conversation_ref="2"),
        ]
    )

    with override_models(FunctionModel(_summarize)):
        result, report = summarize.summarize_and_checkpoint(
            df, SUMMARIZER, (iceberg_catalog, TABLE), max_concurrency=1
        )

    assert result["conversation_ref"].sort().to_list() == ["1", "2"]
    assert report.request_rejections == []
    stored = _stored_rows(iceberg_catalog)
    assert stored["idempotency_key"].to_list() == [_key("too long"), _key(TEXT)]
    assert stored["summary_failure"].to_list() == ["LLMRejected", None]
    assert stored["embedding_input"].to_list() == ["concatenated_turns", "summary"]


def test_a_filtered_new_turn_keeps_the_stored_summary(
    iceberg_catalog: SqlCatalog,
) -> None:
    """A summarized conversation stays in the summary arm, so its embedding and
    cluster assignment stay consistent; only its key moves to the new text.
    """
    first = pl.DataFrame([_conversation_row(conversation_ref="1")])
    with override_models(FunctionModel(_summarize)):
        summarize.summarize_and_checkpoint(
            first, SUMMARIZER, (iceberg_catalog, TABLE), max_concurrency=1
        )
    before = _stored_rows(iceberg_catalog).row(0, named=True)
    new_turn = first.with_columns(
        pl.lit(f"{TEXT}\n---\nblocked").alias("conversation_text"),
        pl.lit(3).alias("turn_count"),
    )

    with (
        override_models(FunctionModel(_summarize)),
        pytest.raises(BatchFailed, match="1 of 1 rows failed"),
    ):
        summarize.summarize_and_checkpoint(
            new_turn, SUMMARIZER, (iceberg_catalog, TABLE), max_concurrency=1
        )

    after = _stored_rows(iceberg_catalog).row(0, named=True)
    assert after["idempotency_key"] == _key(f"{TEXT}\n---\nblocked")
    assert after["summary_failure"] == "LLMContentFiltered"
    marks = {"idempotency_key": None, "summary_failure": None}
    assert {**after, **marks} == {**before, **marks}
    assert after["embedding_input"] == "summary"


def test_a_conversation_filtered_alone_fails_one_run_not_every_run(
    iceberg_catalog: SqlCatalog,
) -> None:
    """Regression: a filtered conversation with nothing else new failed every run,
    because it was never stored and so was submitted again each time.
    """
    df = pl.DataFrame(
        [_conversation_row(conversation_ref="1", conversation_text="blocked")]
    )

    with (
        override_models(FunctionModel(_summarize)),
        pytest.raises(BatchFailed, match="1 of 1 rows failed"),
    ):
        summarize.summarize_and_checkpoint(
            df, SUMMARIZER, (iceberg_catalog, TABLE), max_concurrency=1
        )

    next_run = summarize.filter_unsummarized(
        df, _stored_rows(iceberg_catalog), SUMMARIZER.keys
    )
    assert next_run.height == 0
    edited = df.with_columns(pl.lit("blocked, then edited").alias("conversation_text"))
    assert (
        summarize.filter_unsummarized(
            edited, _stored_rows(iceberg_catalog), SUMMARIZER.keys
        ).height
        == 1
    )


def test_a_blank_summary_alone_fails_one_run_not_every_run(
    iceberg_catalog: SqlCatalog,
) -> None:
    """Regression: a conversation whose summary stayed blank after its retry, with
    nothing else new, failed every run, because it was never stored.
    """
    df = pl.DataFrame(
        [_conversation_row(conversation_ref="1", conversation_text="blank")]
    )

    with (
        override_models(FunctionModel(_summarize)),
        pytest.raises(BatchFailed, match="1 of 1 rows failed"),
    ):
        summarize.summarize_and_checkpoint(
            df, SUMMARIZER, (iceberg_catalog, TABLE), max_concurrency=1
        )

    stored = _stored_rows(iceberg_catalog)
    assert stored["summary_failure"].to_list() == ["LLMInvalidOutput"]
    assert stored["summary_model_version"].to_list() == [None]
    assert summarize.filter_unsummarized(df, stored, SUMMARIZER.keys).height == 0


def test_a_conversation_rejected_alone_fails_one_run_not_every_run(
    iceberg_catalog: SqlCatalog,
) -> None:
    """Regression: a conversation rejected (400) with nothing else new was read as
    a rejection of the request, never stored, and failed every run. The model
    accepts the probe conversation, so the rejection is the conversation's own.
    """
    df = pl.DataFrame(
        [_conversation_row(conversation_ref="1", conversation_text="too long")]
    )

    with (
        override_models(FunctionModel(_summarize)),
        pytest.raises(BatchFailed, match="1 of 1 rows failed") as excinfo,
    ):
        summarize.summarize_and_checkpoint(
            df, SUMMARIZER, (iceberg_catalog, TABLE), max_concurrency=1
        )

    assert excinfo.value.report.request_rejections == []
    stored = _stored_rows(iceberg_catalog)
    assert stored["conversation_ref"].to_list() == ["1"]
    assert stored["summary_failure"].to_list() == ["LLMRejected"]
    assert summarize.filter_unsummarized(df, stored, SUMMARIZER.keys).height == 0


def test_summarize_and_checkpoint_raises_when_every_call_fails(
    iceberg_catalog: SqlCatalog,
) -> None:
    """100% failure must not look like "nothing new to summarize". When the probe
    conversation is rejected too, the request is at fault, so no rejection is
    recorded and the next run, after the request is fixed, submits them again.
    """
    df = pl.DataFrame(
        [
            _conversation_row(conversation_ref=str(i), conversation_text="too long")
            for i in range(3)
        ]
    )

    with (
        override_models(FunctionModel(_summarize_rejecting_the_probe)),
        pytest.raises(BatchFailed, match="3 of 3 rows failed") as excinfo,
    ):
        summarize.summarize_and_checkpoint(
            df,
            SUMMARIZER,
            (iceberg_catalog, TABLE),
            max_concurrency=1,
        )

    assert len(excinfo.value.report.request_rejections) == 3
    assert summarize.recorded_failures(excinfo.value.report) == []
    assert not table_exists(iceberg_catalog, TABLE)


def _rejection_run() -> pl.DataFrame:
    """One rejection, a success, then ten rejections, enough to open the circuit."""
    return pl.DataFrame(
        [
            _conversation_row(conversation_ref="00", conversation_text="too long"),
            _conversation_row(conversation_ref="01"),
            *(
                _conversation_row(
                    conversation_ref=f"{i:02}", conversation_text="too long"
                )
                for i in range(2, 12)
            ),
        ]
    )


def test_a_run_of_rejections_is_not_recorded_but_an_earlier_one_is(
    iceberg_catalog: SqlCatalog,
) -> None:
    """The run of rejections that opens the circuit spans chunks, and only the
    final report names it; a rejection before a success is the row's own. The
    model rejects the probe too, so the run stays a rejection of the request.
    """
    with (
        override_models(FunctionModel(_summarize_rejecting_the_probe)),
        pytest.raises(BatchFailed, match="opened the circuit") as excinfo,
    ):
        summarize.summarize_and_checkpoint(
            _rejection_run(),
            SUMMARIZER,
            (iceberg_catalog, TABLE),
            batch_size=3,
            max_concurrency=1,
        )

    assert len(excinfo.value.report.request_rejections) == 10
    stored = _stored_rows(iceberg_catalog)
    assert stored["conversation_ref"].to_list() == ["00", "01"]
    assert stored["summary_failure"].to_list() == ["LLMRejected", None]


def test_a_run_of_rejections_the_probe_does_not_share_is_recorded(
    iceberg_catalog: SqlCatalog,
) -> None:
    """The model accepts the probe, so the run that opened the circuit is the
    rows' own rejections and every one is recorded.
    """
    with (
        override_models(FunctionModel(_summarize)),
        pytest.raises(BatchFailed, match="opened the circuit") as excinfo,
    ):
        summarize.summarize_and_checkpoint(
            _rejection_run(),
            SUMMARIZER,
            (iceberg_catalog, TABLE),
            batch_size=3,
            max_concurrency=1,
        )

    assert excinfo.value.report.request_rejections == []
    stored = _stored_rows(iceberg_catalog)
    assert stored.height == 12
    assert stored["summary_failure"].to_list().count("LLMRejected") == 11


def test_fetch_summary_prompt_warns_when_opik_differs_from_the_embedded_copy(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    monkeypatch.setattr(summarize, "get_prompt", lambda *_args, **_kwargs: PROMPT)

    with caplog.at_level("WARNING", logger="ml.lib.summarize"):
        prompt = summarize.fetch_summary_prompt()

    assert prompt is PROMPT
    assert "differs from the" in caplog.text


def test_fetch_summary_prompt_seeds_a_missing_label_then_fetches_again(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    labeled: list[tuple[str, str]] = []

    def _get_prompt(*_args: Any, **_kwargs: Any) -> ManagedPrompt[TextTemplate]:
        if not labeled:
            msg = "no qa label"
            raise LookupError(msg)
        return PROMPT

    monkeypatch.setattr(summarize, "get_prompt", _get_prompt)
    monkeypatch.setattr(
        summarize,
        "seed_prompt_environment",
        lambda name, template: labeled.append((name, template)),
    )

    assert summarize.fetch_summary_prompt() is PROMPT
    assert labeled == [("feedback-summary", summarize.SUMMARY_PROMPT)]


def test_fetch_summary_prompt_raises_when_production_has_no_label(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def _missing(*_args: Any, **_kwargs: Any) -> ManagedPrompt[TextTemplate]:
        msg = "no production label"
        raise LookupError(msg)

    monkeypatch.setattr(summarize, "get_prompt", _missing)
    monkeypatch.setattr(opik_auth, "PROMPT_ENVIRONMENT", "production")
    monkeypatch.setattr(opik_auth, "get_opik_client", object)

    with pytest.raises(opik_auth.PromptLabelMissingError, match="labeled production"):
        summarize.fetch_summary_prompt()


def test_summarize_and_checkpoint_updates_a_table_from_before_the_key_columns(
    iceberg_catalog: SqlCatalog,
) -> None:
    """A table created before idempotency_key and prompt_template_hash existed gets
    both appended, its stored conversations are replaced, and the returned frame
    is in the table's column order, which the io_manager's upsert casts by.
    """
    old_columns = [
        name
        for name in summarize.SUMMARIZE_CHECKPOINT_SCHEMA
        if name not in {"prompt_template_hash", "idempotency_key", "summary_failure"}
    ]
    existing = pl.DataFrame(
        [
            {
                **summarize._identity(_conversation_row(conversation_ref=ref)),
                "conversation_summary": "an old summary",
                "embedding_input": "summary",
            }
            for ref in ("1", "2")
        ],
        schema={
            name: summarize.SUMMARIZE_CHECKPOINT_SCHEMA[name] for name in old_columns
        },
    )
    iceberg_catalog.create_table(TABLE, schema=existing.to_arrow().schema).append(
        existing.to_arrow()
    )
    df = pl.DataFrame(
        [
            _conversation_row(conversation_ref="1"),
            _conversation_row(conversation_ref="3"),
        ]
    )

    with override_models(FunctionModel(_summarize)):
        result, _ = summarize.summarize_and_checkpoint(
            df,
            SUMMARIZER,
            (iceberg_catalog, TABLE),
            max_concurrency=1,
        )

    table_columns = iceberg_catalog.load_table(TABLE).schema().column_names
    assert table_columns == [
        *old_columns,
        "prompt_template_hash",
        "idempotency_key",
        "summary_failure",
    ]
    assert result.columns == table_columns
    stored = _stored_rows(iceberg_catalog)
    assert stored["conversation_ref"].to_list() == ["1", "2", "3"]
    assert stored["idempotency_key"].is_null().to_list() == [False, True, False]


def test_summarize_and_checkpoint_handles_a_table_in_another_column_order(
    iceberg_catalog: SqlCatalog,
) -> None:
    """Every conversation needs a summary, so the skipped frame is empty and keeps
    SUMMARIZE_CHECKPOINT_SCHEMA's order, while the written chunk comes back in the
    table's order. The empty frame must not reach the concat.
    """
    columns = list(reversed(summarize.SUMMARIZE_CHECKPOINT_SCHEMA))
    iceberg_catalog.create_table(
        TABLE,
        schema=pl.DataFrame(
            schema={
                name: summarize.SUMMARIZE_CHECKPOINT_SCHEMA[name] for name in columns
            }
        )
        .to_arrow()
        .schema,
    )
    df = pl.DataFrame([_conversation_row(conversation_ref="1")])

    with override_models(FunctionModel(_summarize)):
        result, _ = summarize.summarize_and_checkpoint(
            df,
            SUMMARIZER,
            (iceberg_catalog, TABLE),
            max_concurrency=1,
        )

    assert result.columns == columns
    assert result["conversation_ref"].to_list() == ["1"]
