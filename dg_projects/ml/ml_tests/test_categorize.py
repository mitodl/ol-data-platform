"""Tests for ml.lib.categorize."""

from collections.abc import Sequence

import polars as pl
import pytest
from anthropic import Anthropic, AnthropicBedrock
from anthropic.types import TextBlock, ThinkingBlock
from ml.lib import categorize
from ml_tests.fake_anthropic import FakeAnthropicClient, FakeMessage
from openai import OpenAI


class _FakeLLM:
    """Stands in for LLMClientFactory: a real one needs a Vault resource to build."""

    def __init__(
        self,
        client: Anthropic | AnthropicBedrock | OpenAI,
        client_class: str = "openai",
    ) -> None:
        self._client = client
        self.client_class = client_class

    def get_client(self) -> Anthropic | AnthropicBedrock | OpenAI:
        return self._client


def test_new_category_slug_matches_slugify_sql_shape() -> None:
    assert categorize.new_category_slug("Payment / Refund!!") == "payment_refund"


def test_new_category_slug_strips_leading_and_trailing_separators() -> None:
    assert categorize.new_category_slug("  Login Issue  ") == "login_issue"


def test_parse_category_response_reads_plain_json() -> None:
    result = categorize._parse_category_response(
        '{"category_label": "Login Issue", "category_description": "Can\'t log in."}'
    )

    assert result == {
        "category_label": "Login Issue",
        "category_description": "Can't log in.",
    }


def test_parse_category_response_strips_a_code_fence() -> None:
    text = (
        '```json\n{"category_label": "Login Issue", '
        '"category_description": "Can\'t log in."}\n```'
    )

    result = categorize._parse_category_response(text)

    assert result["category_label"] == "Login Issue"


def test_build_category_label_client_uses_default_model_for_anthropic() -> None:
    client = categorize.build_category_label_client(
        _FakeLLM(Anthropic(api_key="sk-ant-test"))  # pragma: allowlist secret
    )

    assert isinstance(client, categorize.AnthropicCategoryLabelClient)
    assert client.model_version == categorize.CATEGORY_MODEL_VERSION


def test_build_category_label_client_uses_bedrock_default_for_bedrock() -> None:
    client = categorize.build_category_label_client(
        _FakeLLM(AnthropicBedrock(aws_region="us-east-1"))
    )

    assert isinstance(client, categorize.AnthropicCategoryLabelClient)
    assert client.model_version == categorize.BEDROCK_CATEGORY_MODEL_VERSION


def test_build_category_label_client_dispatches_to_openai() -> None:
    client = categorize.build_category_label_client(
        _FakeLLM(OpenAI(api_key="sk-test")),  # pragma: allowlist secret
        model_version="gpt-4o-mini",
    )

    assert isinstance(client, categorize.OpenAICategoryLabelClient)
    assert client.model_version == "gpt-4o-mini"


def test_build_category_label_client_rejects_claude_model_for_real_openai() -> None:
    with pytest.raises(ValueError, match="looks like an Anthropic model id"):
        categorize.build_category_label_client(
            _FakeLLM(
                OpenAI(api_key="sk-test"),  # pragma: allowlist secret
                client_class="openai",
            ),
            model_version="claude-haiku-5-5",
        )


def test_build_category_label_client_allows_claude_model_for_openai_compatible() -> (
    None
):
    client = categorize.build_category_label_client(
        _FakeLLM(
            OpenAI(
                api_key="sk-test",  # pragma: allowlist secret
                base_url="https://parley.example.com",
            ),
            client_class="openai_compatible",
        ),
        model_version="claude-haiku-5-5",
    )

    assert isinstance(client, categorize.OpenAICategoryLabelClient)
    assert client.model_version == "claude-haiku-5-5"


def _conversation_row(
    cluster_key: str, text: str | None, tag: str | None
) -> dict[str, str | None]:
    return {
        "cluster_key": cluster_key,
        "conversation_text": text,
        "category_label": tag,
    }


def test_build_cluster_prompt_inputs_groups_by_cluster_key() -> None:
    df = pl.DataFrame(
        [
            _conversation_row("key-a", "turn a", "billing"),
            _conversation_row("key-b", "turn b", "login"),
        ]
    )

    result = categorize.build_cluster_prompt_inputs(df)

    assert set(result.keys()) == {"key-a", "key-b"}


def test_build_cluster_prompt_inputs_picks_most_common_tag() -> None:
    df = pl.DataFrame(
        [
            _conversation_row("key-a", "a", "billing"),
            _conversation_row("key-a", "b", "billing"),
            _conversation_row("key-a", "c", "login"),
        ]
    )

    result = categorize.build_cluster_prompt_inputs(df, dominant_tag_count=1)

    assert result["key-a"]["dominant_tags"] == ["billing"]
    assert result["key-a"]["total_conversations"] == 3


def test_build_cluster_prompt_inputs_caps_sample_size() -> None:
    df = pl.DataFrame(
        [_conversation_row("key-a", f"turn {i}", None) for i in range(20)]
    )

    result = categorize.build_cluster_prompt_inputs(df, sample_size=5)

    assert len(result["key-a"]["samples"]) == 5


def test_build_cluster_prompt_inputs_drops_null_text_from_samples() -> None:
    df = pl.DataFrame(
        [
            _conversation_row("key-a", None, "billing"),
            _conversation_row("key-a", "real text", "billing"),
        ]
    )

    result = categorize.build_cluster_prompt_inputs(df)

    assert result["key-a"]["samples"] == ["real text"]


class _FakeCategoryClient:
    model_version = "test-model"

    def __init__(self, responses: dict[int, dict[str, str]]) -> None:
        self._responses = responses
        self.trace_metadata_calls: list[dict[str, object]] = []

    def propose(
        self,
        dominant_tags: list[str],  # noqa: ARG002
        samples: list[str],
        *,
        trace_metadata: dict[str, object],
        taken_labels: Sequence[str] = (),  # noqa: ARG002
    ) -> dict[str, str]:
        # Keyed by sample count so each test cluster gets a distinct canned reply.
        self.trace_metadata_calls.append(trace_metadata)
        return self._responses[len(samples)]


def test_propose_categories_builds_one_row_per_cluster() -> None:
    cluster_prompt_inputs = {
        "key-a": {
            "samples": ["a", "b"],
            "dominant_tags": ["billing"],
            "total_conversations": 2,
        },
        "key-b": {"samples": ["c"], "dominant_tags": [], "total_conversations": 1},
    }
    client = _FakeCategoryClient(
        {
            2: {"category_label": "Billing Issue", "category_description": "desc"},
            1: {"category_label": "Login Issue", "category_description": "desc2"},
        }
    )

    result = categorize.propose_categories(cluster_prompt_inputs, client, "run-1")

    assert result.height == 2
    assert set(result["category_slug"].to_list()) == {"billing_issue", "login_issue"}
    assert result["cluster_run_id"].to_list() == ["run-1", "run-1"]
    assert set(result["cluster_key"].to_list()) == {"key-a", "key-b"}
    # each call is tagged with the cluster it was proposing a category for
    assert {"cluster_key": "key-a", "cluster_run_id": "run-1"} in (
        client.trace_metadata_calls
    )
    assert {"cluster_key": "key-b", "cluster_run_id": "run-1"} in (
        client.trace_metadata_calls
    )


def test_propose_categories_joins_the_category_when_a_label_is_in_use() -> None:
    """Reusing an in-use label joins that category, with its exact spelling."""

    class _JoiningClient:
        model_version = "test-model"

        def __init__(self) -> None:
            self.taken_label_calls: list[list[str]] = []

        def propose(
            self,
            dominant_tags: list[str],  # noqa: ARG002
            samples: list[str],  # noqa: ARG002
            *,
            trace_metadata: dict[str, object],  # noqa: ARG002
            taken_labels: Sequence[str] = (),
        ) -> dict[str, str]:
            self.taken_label_calls.append(list(taken_labels))
            return {
                "category_label": "seeks course recommendations",
                "category_description": "d",
            }

    client = _JoiningClient()
    result = categorize.propose_categories(
        {"key-a": {"samples": ["x"], "dominant_tags": [], "total_conversations": 1}},
        client,
        "run-1",
        existing_labels=["Seeks course recommendations"],
    )

    assert result["category_label"].to_list() == ["Seeks course recommendations"]
    assert client.taken_label_calls == [["Seeks course recommendations"]]


def test_propose_categories_skips_a_cluster_with_no_samples() -> None:
    cluster_prompt_inputs = {
        "key-a": {"samples": [], "dominant_tags": [], "total_conversations": 0},
    }
    client = _FakeCategoryClient({})

    result = categorize.propose_categories(cluster_prompt_inputs, client, "run-1")

    assert result.height == 0


def test_propose_categories_skips_a_cluster_whose_call_fails() -> None:
    class _FailingClient:
        model_version = "test-model"

        def propose(
            self,
            dominant_tags: list[str],  # noqa: ARG002
            samples: list[str],  # noqa: ARG002
            *,
            trace_metadata: dict[str, object],  # noqa: ARG002
            taken_labels: Sequence[str] = (),  # noqa: ARG002
        ) -> dict[str, str]:
            msg = "boom"
            raise ValueError(msg)

    cluster_prompt_inputs = {
        "key-a": {"samples": ["a"], "dominant_tags": [], "total_conversations": 1},
    }

    result = categorize.propose_categories(
        cluster_prompt_inputs, _FailingClient(), "run-1"
    )

    assert result.height == 0


def test_anthropic_category_client_reads_the_json_after_a_thinking_block() -> None:
    """claude-haiku-5-5 thinks by default, so the reply opens with a thinking block."""
    fake = FakeAnthropicClient(
        FakeMessage(
            [
                ThinkingBlock(type="thinking", thinking="", signature="sig"),
                TextBlock(
                    type="text",
                    text='{"category_label": "Login", "category_description": "d"}',
                ),
            ]
        )
    )
    client = categorize.AnthropicCategoryLabelClient(fake, "claude-haiku-5-5")

    assert client.propose(["login"], ["sample"], trace_metadata={}) == {
        "category_label": "Login",
        "category_description": "d",
    }
    assert fake.requests[0]["output_config"] == {"effort": categorize.CATEGORY_EFFORT}


def test_anthropic_category_client_raises_on_a_refusal() -> None:
    client = categorize.AnthropicCategoryLabelClient(
        FakeAnthropicClient(
            FakeMessage([TextBlock(type="text", text="{")], stop_reason="refusal")
        ),
        "claude-haiku-5-5",
    )

    with pytest.raises(ValueError, match="stop_reason=refusal"):
        client.propose(["login"], ["sample"], trace_metadata={})
