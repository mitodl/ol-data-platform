"""A stand-in for LLMClientFactory shared by the feedback LLM tests."""

from anthropic import Anthropic, AnthropicBedrock
from openai import OpenAI


class FakeLLM:
    """Stands in for LLMClientFactory: a real one needs a Vault resource to build."""

    def __init__(
        self,
        client: Anthropic | AnthropicBedrock | OpenAI,
        client_class: str = "openai",
    ) -> None:
        """Wrap client; client_class names the factory's configured backend."""
        self._client = client
        self.client_class = client_class

    def get_client(self) -> Anthropic | AnthropicBedrock | OpenAI:
        """Return the wrapped client."""
        return self._client
