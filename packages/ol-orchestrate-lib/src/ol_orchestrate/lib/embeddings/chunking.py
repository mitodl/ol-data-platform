"""Chunkers: deterministic, parameter-pinned ways to split a document into chunks.

A chunker is configuration, not code: its parameters are its identity, and
``chunker_id`` is built from them, so two strategies that chunk the same way
share chunk rows and a change of parameters is a new id rather than a silent
change. ``Chunker`` is the union a strategy file names a chunker with.
"""

import json
from functools import cache
from typing import Annotated, Any, Literal, Self

import tiktoken
from langchain_text_splitters import (
    MarkdownHeaderTextSplitter,
    RecursiveCharacterTextSplitter,
    RecursiveJsonSplitter,
)
from pydantic import BaseModel, ConfigDict, Field, model_validator

from ol_orchestrate.lib.embeddings.documents import Document

MAX_MARKDOWN_HEADER_LEVEL = 6


class Chunk(BaseModel):
    """One piece of a document.

    :param chunk_number: the chunk's index among all the pieces the splitter
        produced, counting empty ones that were dropped
    :param text: the chunk's text
    """

    model_config = ConfigDict(frozen=True)

    chunk_number: int
    text: str


@cache
def _token_splitter(
    encoding: str, chunk_size: int, chunk_overlap: int
) -> RecursiveCharacterTextSplitter:
    return RecursiveCharacterTextSplitter.from_tiktoken_encoder(
        encoding_name=encoding, chunk_size=chunk_size, chunk_overlap=chunk_overlap
    )


class TokenChunker(BaseModel):
    """Recursive character splitting measured in tokens of a tiktoken encoding.

    With ``markdown_header_levels`` set, a markdown document is first split on
    headers of levels 1 to ``markdown_header_levels`` (headers kept in the text),
    and a chunk that lost its heading to the token split gets the header path
    prepended. Other documents, and markdown with the levels at 0, are split on
    tokens only.

    :param encoding: the tiktoken encoding that measures chunk size
    :param chunk_size: tokens per chunk
    :param chunk_overlap: tokens shared by consecutive chunks
    :param markdown_header_levels: deepest header level to split markdown on
    """

    model_config = ConfigDict(frozen=True)

    kind: Literal["token"] = "token"
    encoding: str
    chunk_size: int = Field(gt=0)
    chunk_overlap: int = Field(ge=0)
    markdown_header_levels: int = Field(default=0, ge=0, le=MAX_MARKDOWN_HEADER_LEVEL)

    @model_validator(mode="after")
    def _check_overlap(self) -> Self:
        if self.chunk_overlap >= self.chunk_size:
            msg = "chunk_overlap must be smaller than chunk_size"
            raise ValueError(msg)
        return self

    @property
    def chunker_id(self) -> str:
        """``token:{encoding}:{size}:{overlap}``, plus ``:md{levels}`` if set.

        :rtype: str
        """
        base = f"token:{self.encoding}:{self.chunk_size}:{self.chunk_overlap}"
        return (
            f"{base}:md{self.markdown_header_levels}"
            if self.markdown_header_levels
            else base
        )

    def chunk(self, document: Document) -> list[Chunk]:
        """Split a document's text, dropping empty chunks but not their numbers.

        :param document: the document
        :returns: the non-empty chunks; none for a document without text
        :rtype: list[Chunk]
        """
        if not document.text:
            return []
        splitter = _token_splitter(self.encoding, self.chunk_size, self.chunk_overlap)
        if document.format == "markdown" and self.markdown_header_levels:
            pieces = self._split_markdown(document.text, splitter)
        else:
            pieces = splitter.split_text(document.text)
        return [
            Chunk(chunk_number=number, text=piece)
            for number, piece in enumerate(pieces)
            if piece
        ]

    def _split_markdown(
        self, text: str, splitter: RecursiveCharacterTextSplitter
    ) -> list[str]:
        headers = [
            ("#" * level, f"Header {level}")
            for level in range(1, self.markdown_header_levels + 1)
        ]
        header_splitter = MarkdownHeaderTextSplitter(
            headers_to_split_on=headers, strip_headers=False
        )
        pieces = []
        for doc in splitter.split_documents(header_splitter.split_text(text)):
            lost_headers = [
                doc.metadata[name]
                for prefix, name in headers
                if name in doc.metadata
                and not doc.page_content.startswith(f"{prefix} {doc.metadata[name]}")
            ]
            if lost_headers:
                pieces.append(f"{' > '.join(lost_headers)}\n\n{doc.page_content}")
            else:
                pieces.append(doc.page_content)
        return pieces


class WholeDocumentChunker(BaseModel):
    """The whole document as one chunk, cut to a token limit.

    The limit is required because a model rejects an input over its own limit
    (8,191 tokens for OpenAI's), which would fail the whole request. Learn cuts
    a resource's text to the model limit the same way.

    :param encoding: the tiktoken encoding that counts ``max_tokens``
    :param max_tokens: keep only the first this many tokens
    """

    model_config = ConfigDict(frozen=True)

    kind: Literal["whole"] = "whole"
    encoding: str
    max_tokens: int = Field(gt=0)

    @property
    def chunker_id(self) -> str:
        """``whole:{encoding}:{max_tokens}``.

        :rtype: str
        """
        return f"whole:{self.encoding}:{self.max_tokens}"

    def chunk(self, document: Document) -> list[Chunk]:
        """Return the document's text, cut to ``max_tokens``, as chunk 0.

        Special-token strings such as ``<|endoftext|>`` are counted as text.

        :param document: the document
        :returns: one chunk, or none for a document without text
        :rtype: list[Chunk]
        """
        if not document.text:
            return []
        text = document.text
        encoding = tiktoken.get_encoding(self.encoding)
        tokens = encoding.encode(text, disallowed_special=())
        if len(tokens) > self.max_tokens:
            text = encoding.decode(tokens[: self.max_tokens])
        return [Chunk(chunk_number=0, text=text)]


def json_to_markdown(obj: Any, indent: int = 0) -> str:
    """Render a JSON value as markdown, as MIT Learn's ``json_to_markdown`` does.

    A copy of mit-learn's ``learning_resources.utils.json_to_markdown``, whose
    output is the text Learn embeds for a resource's metadata: an object is a
    bold title-cased heading per non-null key, a list of objects a table, any
    other list bullets.

    :param obj: a value parsed from JSON
    :param indent: the nesting depth, two spaces each
    :rtype: str
    """
    markdown = ""
    indent_str = " " * (indent * 2)
    if isinstance(obj, dict):
        for key, value in obj.items():
            if value is not None:
                markdown += f"\n{indent_str}**{key.replace('_', ' ').title()}**\n\n"
                markdown += json_to_markdown(value, indent + 1)
    elif isinstance(obj, list):
        if all(isinstance(item, dict) for item in obj):
            keys = sorted({key for item in obj for key in item})
            markdown += f"| {' | '.join(keys)} |\n"
            markdown += f"| {' | '.join(['---'] * len(keys))} |\n"
            for item in obj:
                row = [
                    str(item.get(key, "N/A"))
                    .replace("[", "")
                    .replace("]", "")
                    .replace("{", "")
                    .replace("}", "")
                    for key in keys
                ]
                markdown += f"| {' | '.join(row)} |\n"
        else:
            for item in obj:
                markdown += (
                    f"{indent_str}- {json_to_markdown(item, indent + 1).strip()}\n"
                )
    elif obj is None:
        markdown += f"{indent_str}N/A\n\n"
    else:
        markdown += f"{indent_str}{obj}\n\n"
    return markdown


class JsonMarkdownChunker(BaseModel):
    """A JSON object split into sub-objects, each rendered as markdown.

    The document's text is a JSON object with a ``heading`` string and a
    ``fields`` object. ``fields`` is split with langchain's
    ``RecursiveJsonSplitter`` into pieces of at most ``max_chunk_chars``
    characters of JSON (lists kept whole), and each chunk is the heading, a
    blank line and the piece rendered by :func:`json_to_markdown`. This is how
    MIT Learn chunks a resource's metadata document (``render_chunks`` of its
    ``LearningResourceMetadataDisplaySerializer``).

    :param max_chunk_chars: the splitter's ``max_chunk_size``, in characters of
        the piece's JSON
    """

    model_config = ConfigDict(frozen=True)

    kind: Literal["json_markdown"] = "json_markdown"
    max_chunk_chars: int = Field(gt=0)

    @property
    def chunker_id(self) -> str:
        """``json_markdown:{max_chunk_chars}``.

        :rtype: str
        """
        return f"json_markdown:{self.max_chunk_chars}"

    def chunk(self, document: Document) -> list[Chunk]:
        """Split the document's ``fields`` and render each piece under its heading.

        :param document: a ``json`` document
        :returns: the chunks; none for a document without text or fields
        :rtype: list[Chunk]
        :raises ValueError: when the document is not ``json``
        """
        if document.format != "json":
            msg = f"{self.chunker_id} chunks json documents, not {document.format}"
            raise ValueError(msg)
        if not document.text:
            return []
        parsed = json.loads(document.text)
        heading = parsed["heading"]
        pieces = RecursiveJsonSplitter(max_chunk_size=self.max_chunk_chars).split_text(
            json_data=parsed["fields"], convert_lists=False
        )
        return [
            Chunk(
                chunk_number=number,
                text=f"{heading}\n\n{json_to_markdown(json.loads(piece))}",
            )
            for number, piece in enumerate(pieces)
        ]


Chunker = Annotated[
    TokenChunker | WholeDocumentChunker | JsonMarkdownChunker,
    Field(discriminator="kind"),
]
