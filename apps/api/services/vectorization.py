"""Semantic chunking and embedding service for RAG/vector destinations.

Implements research-backed chunking defaults (256–1024 tokens, 10–20% overlap,
structure-aware splitting where available) and batched embedding with both
managed (OpenAI) and local (sentence-transformers) backends. Embedding outputs
are cached by content hash to avoid re-embedding unchanged rows.
"""

from __future__ import annotations

from contextvars import ContextVar

import hashlib
import json
import logging
import os
import threading
from services.brand_env import getenv_brand
from functools import lru_cache
from typing import Any, Callable, Mapping, Protocol

from services.value_serializer import sanitize_json_value


class Embedder(Protocol):
    """Minimal interface for an embedding model."""

    def embed(self, texts: list[str]) -> list[list[float]]:
        ...

    @property
    def dimension(self) -> int:
        ...


class _SentenceTransformerEmbedder:
    """Local embedding backend using sentence-transformers (lazy-loaded)."""

    def __init__(self, model_name: str = "all-MiniLM-L6-v2"):
        self.model_name = model_name
        self._model: Any = None
        self._dimension: int | None = None

    def _load(self) -> Any:
        if self._model is None:
            from sentence_transformers import SentenceTransformer

            self._model = SentenceTransformer(self.model_name)
            dim_method = getattr(self._model, "get_embedding_dimension", None) or getattr(self._model, "get_sentence_embedding_dimension")
            self._dimension = int(dim_method())
        return self._model

    @property
    def dimension(self) -> int:
        if self._dimension is None:
            self._load()
        return self._dimension or 384

    def embed(self, texts: list[str]) -> list[list[float]]:
        model = self._load()
        if not texts:
            return []
        # .tolist() guarantees native Python floats, avoiding np.float32 JSON
        # serialization failures in the durable embedding cache and writers.
        embeddings = model.encode(texts, show_progress_bar=False, convert_to_numpy=True)
        if embeddings.ndim == 1:
            return [embeddings.tolist()]
        return embeddings.tolist()


class _OpenAIEmbedder:
    """Managed OpenAI embedding backend (text-embedding-3-small by default)."""

    backend = "openai"

    def __init__(self, model_name: str = "text-embedding-3-small", api_key: str = ""):
        self.model_name = model_name
        self.api_key = api_key or os.environ.get("OPENAI_API_KEY", "")
        self._dimension: int | None = None

    @property
    def dimension(self) -> int:
        # Known dimensions for OpenAI embedding models.
        return {
            "text-embedding-3-small": 1536,
            "text-embedding-3-large": 3072,
            "text-embedding-ada-002": 1536,
        }.get(self.model_name, 1536)

    def embed(self, texts: list[str]) -> list[list[float]]:
        from services.embedding_providers import EmbeddingRunner, usage_for_provider
        from services.embedding_providers.config import resolve_provider

        extra = {"embedding_api_key": self.api_key} if self.api_key else {}
        provider = resolve_provider(f"openai/{self.model_name}", extra)
        usage = usage_for_provider(provider)
        return EmbeddingRunner(provider, usage=usage).embed(texts)


class _HashEmbedder:
    """Deterministic content-hash vectors for offline/CI proofs.

    Not a semantic model — same text always yields the same float vector.
    Used when ``model`` is ``hash/...`` so cache layers can be proven without
    network downloads or API keys.
    """

    def __init__(self, dimension: int = 32):
        self._dimension = max(8, int(dimension))

    @property
    def dimension(self) -> int:
        return self._dimension

    def embed(self, texts: list[str]) -> list[list[float]]:
        out: list[list[float]] = []
        for text in texts:
            digest = hashlib.sha256(text.encode("utf-8")).digest()
            # Expand digest if dimension > 32.
            raw = digest
            while len(raw) < self._dimension:
                raw += hashlib.sha256(raw).digest()
            out.append([(b / 127.5) - 1.0 for b in raw[: self._dimension]])
        return out


class _CatalogFallbackEmbedder:
    """TF-IDF vectors when sentence-transformers is not installed.

    The RAG embedding service already falls back this way. Transfer destinations
    used to raise ``ModuleNotFoundError`` and fail the job. The row metadata is
    stamped ``_df_embedding_backend=tfidf_fallback`` so the write is not described
    as MiniLM. A pinned ``hash/`` or ``openai/`` model never uses this class.
    """

    def __init__(self) -> None:
        from src.ai.rag.embedding_service import get_embedding_service

        self._svc = get_embedding_service()
        self.backend = str(getattr(self._svc, "backend", "") or "tfidf_fallback")

    @property
    def dimension(self) -> int:
        return int(self._svc.dimension)

    def embed(self, texts: list[str]) -> list[list[float]]:
        if not texts:
            return []
        raw = self._svc.embed(texts)
        data = raw.tolist() if hasattr(raw, "tolist") else list(raw)
        if data and isinstance(data[0], (int, float)):
            return [[float(x) for x in data]]
        return [[float(x) for x in row] for row in data]


#: The explicit, non-semantic choice. Picking it at Map is the only way a
#: vector load gets TF-IDF vectors (CLM-11).
TFIDF_MODEL = "tfidf/local"
_DEFAULT_SEMANTIC_MODEL = "sentence-transformers/all-MiniLM-L6-v2"


def sentence_transformers_installed() -> bool:
    try:
        import sentence_transformers  # noqa: F401
    except ImportError:
        return False
    return True


def semantic_model_missing_message(model_name: str) -> str:
    return (
        f"The embedding model {model_name} is not installed on this server, and "
        "Datawrap does not substitute another model silently. Choose the embedding "
        "provider for this destination (openai/, azure/, cohere/, bedrock/ or "
        f"openai-compatible/), or choose {TFIDF_MODEL} to store non-semantic TF-IDF "
        "vectors on purpose."
    )


def _sentence_transformer_or_fallback(model_name: str) -> Embedder:
    """Local MiniLM when the library is installed; otherwise refuse (CLM-11).

    A load used to fall back to TF-IDF vectors (32 dimensions, not 384) and
    still read as MiniLM. The fallback is now an explicit choice
    (``tfidf/local``), never a substitution.
    """
    short = model_name.split("/", 1)[1] if model_name.startswith("sentence-transformers/") else model_name
    if not sentence_transformers_installed():
        from services.embedding_providers.base import EmbeddingConfigError

        raise EmbeddingConfigError(semantic_model_missing_message(model_name))
    return _SentenceTransformerEmbedder(model_name=short)


def embedding_provider_refusal(model: str | None) -> str | None:
    """Why a vector write cannot embed with ``model`` here, or None (Validate asks)."""
    resolved = str(model or getenv_brand("EMBEDDING_MODEL", "") or _DEFAULT_SEMANTIC_MODEL).strip()
    if resolved.startswith("sentence-transformers/") or "/" not in resolved and not resolved.startswith(
        "text-embedding-"
    ):
        if not sentence_transformers_installed():
            return semantic_model_missing_message(resolved)
    return None


_VECTOR_DESTS = frozenset({"pgvector", "qdrant", "weaviate", "pinecone", "milvus"})


def refuse_unchosen_embedding_provider(probe: dict[str, Any], endpoint: Any) -> None:
    """Validate (G2) refuses a vector destination whose embedding model cannot run."""
    if str(probe.get("db_type") or "").lower() not in _VECTOR_DESTS:
        return
    extra = dict(getattr(endpoint, "extra", None) or {})
    reason = embedding_provider_refusal(extra.get("embedding_model"))
    if not reason:
        return
    probe["can_write"] = False
    probe["embedding_provider_refusal"] = reason
    probe["message"] = reason
    # G2 reads this, not can_write alone: without it the gate fell through to
    # "INSERT privilege denied" while the probe said can_write=true (DW-D445).
    # Appended, never replacing: a key or vector-type denial stays listed (L3).
    privilege = dict(probe.get("privilege_probe") or {})
    privilege["write_refusals"] = [
        *list(privilege.get("write_refusals") or []),
        {"check": "embedding_provider", "detail": reason},
    ]
    probe["privilege_probe"] = privilege


@lru_cache(maxsize=8)
def _get_embedder(name: str | None = None) -> Embedder:
    """Return a cached embedder instance by model name or env default."""
    default = getenv_brand("EMBEDDING_MODEL", "sentence-transformers/all-MiniLM-L6-v2")
    model_name = name or default

    if model_name.startswith("openai/"):
        return _OpenAIEmbedder(model_name=model_name.split("/", 1)[1])
    if model_name.startswith("tfidf/"):
        # Chosen explicitly at Map: rows are stamped _df_embedding_backend.
        return _CatalogFallbackEmbedder()
    if model_name.startswith("hash/") or model_name.startswith("deterministic/"):
        # Optional suffix is dimension, e.g. hash/32
        suffix = model_name.split("/", 1)[1]
        dim = 32
        if suffix.isdigit():
            dim = int(suffix)
        return _HashEmbedder(dimension=dim)
    if model_name.startswith("sentence-transformers/"):
        return _sentence_transformer_or_fallback(model_name)
    if model_name.startswith(
        ("azure/", "openai-compatible/", "cohere/", "bedrock/")
    ):
        provider = {
            "azure/": "azure_openai",
            "openai-compatible/": "openai_compatible",
            "cohere/": "cohere",
            "bedrock/": "bedrock",
        }
        prefix = next(key for key in provider if model_name.startswith(key))
        return _ConfiguredProviderEmbedder(model_name, provider[prefix])
    if model_name in {"text-embedding-3-small", "text-embedding-3-large", "text-embedding-ada-002"}:
        return _OpenAIEmbedder(model_name=model_name)
    return _sentence_transformer_or_fallback(model_name)


class _ConfiguredProviderEmbedder:
    def __init__(self, model: str, backend: str) -> None:
        self.model = model
        self.backend = backend
        self._dimension = 0

    @property
    def dimension(self) -> int:
        return self._dimension

    def embed(self, texts: list[str]) -> list[list[float]]:
        from services.embedding_providers import EmbeddingRunner, usage_for_provider
        from services.embedding_providers.config import resolve_provider

        provider = resolve_provider(self.model, {})
        usage = usage_for_provider(provider)
        vectors = EmbeddingRunner(provider, usage=usage).embed(texts)
        if vectors:
            self._dimension = len(vectors[0])
        return vectors


def chunk_text(
    text: str,
    chunk_size: int = 512,
    chunk_overlap: int = 50,
    split_on: Callable[[str], list[str]] | None = None,
) -> list[str]:
    """Split text into overlapping chunks.

    By default we split on paragraph boundaries, then recursively on sentences,
    then on whitespace. This respects document structure better than purely
    character-based splitting.
    """
    from services.chunkers import ChunkerConfig, chunk

    return [
        part.text
        for part in chunk(
            text,
            ChunkerConfig(
                strategy="recursive",
                chunk_size=chunk_size,
                chunk_overlap=chunk_overlap,
            ),
            split_on=split_on,
        )
    ]


# In-process L1 cache for repeated identical content within a process.
_EMBEDDING_CACHE: dict[str, list[float]] = {}
_EMBEDDING_DIMENSIONS: dict[tuple[str, str], int] = {}
_EMBEDDING_DIMENSIONS_LOCK = threading.Lock()

# Set when this task embedded with a fallback instead of the configured model.
# ``_writer_diagnostics`` copies it onto the job warning list and clears it,
# so the operator sees the substitution on the run rather than only inside
# row metadata.
_embedding_fallback_notice: ContextVar[str | None] = ContextVar(
    "df_embedding_fallback_notice", default=None
)


def note_embedding_fallback(backend: str, model: str | None = None) -> None:
    """Record that this write did not use the configured semantic model."""
    name = str(backend or "").strip()
    if not name or name == "sentence_transformers":
        return
    configured = str(model or "sentence-transformers/all-MiniLM-L6-v2")
    if configured.startswith("tfidf/"):
        _embedding_fallback_notice.set(
            f"Vector embeddings are TF-IDF ({configured} was chosen for this destination): "
            "they are not semantic. Each row is stamped _df_embedding_backend."
        )
        return
    _embedding_fallback_notice.set(
        f"Vector embeddings used the {name} fallback instead of {configured}. "
        "Install requirements-rag.txt for MiniLM. Each row is stamped "
        "_df_embedding_backend so this is not a silent model substitution."
    )


def take_embedding_fallback_notice() -> str | None:
    """Return the fallback warning once, for the job that just embedded."""
    notice = _embedding_fallback_notice.get()
    if notice:
        _embedding_fallback_notice.set(None)
    return notice


def attach_embedding_fallback_warning(warnings: list[Any] | None) -> list[Any]:
    """Put this write's fallback notice on the job warning list.

    The embedder is cached, so construction notes the substitution only once
    per process. Each embed re-notes it. The notice is inserted first so a
    ten-warning cap cannot drop the only line that says MiniLM was not used.
    """
    out = list(warnings or [])
    notice = take_embedding_fallback_notice()
    if notice and notice not in out:
        out.insert(0, notice)
    return out


def _note_cached_fallback(embedder: Any, model: str | None) -> None:
    """Re-arm the job warning when a cached embedder is already the fallback."""
    backend = str(getattr(embedder, "backend", "") or "")
    if backend and backend != "sentence_transformers":
        note_embedding_fallback(backend, model)


def _cache_key(text: str, model: str | None, backend: str = "") -> str:
    return hashlib.sha256(
        f"{backend}|{model or 'default'}|{text}".encode("utf-8")
    ).hexdigest()


def _annotate_embed_backend(meta: dict[str, Any], model: str | None) -> None:
    """Name a non-semantic fallback on the row the destination stores."""
    backend = str(getattr(_get_embedder(model), "backend", "") or "")
    if backend and backend != "sentence_transformers":
        meta["_df_embedding_backend"] = backend
        note_embedding_fallback(backend, model)


def clear_memory_cache() -> int:
    """Drop the process-local L1 embedding cache. Returns prior size."""
    n = len(_EMBEDDING_CACHE)
    _EMBEDDING_CACHE.clear()
    return n


def embed(
    texts: list[str],
    model: str | None = None,
    use_cache: bool = True,
    *,
    durable: bool | None = None,
    usage: Any = None,
    embedding_extra: dict[str, Any] | None = None,
) -> list[list[float]]:
    """Return embeddings for a list of texts, using the configured model.

    Caching layers (when ``use_cache`` is True):
      1. Process-local dict (L1)
      2. SQLite durable store (L2) when ``durable`` is True (default from env)
    """
    if not texts:
        return []

    from services.embedding_cache import (
        durable_cache_enabled_by_default,
        get_cached,
        put_cached,
    )

    use_durable = durable_cache_enabled_by_default() if durable is None else bool(durable)
    from services.embedding_providers import EmbeddingRunner, usage_for_provider
    from services.embedding_providers.config import resolve_provider
    from services.embedding_providers.runtime import provider_rate_limit_kwargs

    resolved_model = model or getenv_brand(
        "EMBEDDING_MODEL", "sentence-transformers/all-MiniLM-L6-v2"
    )
    provider = resolve_provider(resolved_model, embedding_extra or {})
    rate_limit_options = provider_rate_limit_kwargs(embedding_extra or {})
    if usage is None:
        usage = usage_for_provider(provider)
    embedder = _get_embedder(resolved_model)
    _note_cached_fallback(embedder, model)
    if not use_cache:
        usage.cache_misses += len(texts)
        vectors = EmbeddingRunner(
            provider, usage=usage, **rate_limit_options
        ).embed(texts)
        _validate_provider_dimension(provider, vectors)
        return vectors

    results: list[list[float] | None] = [None] * len(texts)
    missing_l1: list[tuple[int, str, str]] = []  # idx, text, key
    for i, text in enumerate(texts):
        embedder_backend = str(
            getattr(embedder, "backend", "") or provider.provider_name
        )
        key = _cache_key(text, model or resolved_model, embedder_backend)
        if key in _EMBEDDING_CACHE:
            results[i] = list(_EMBEDDING_CACHE[key])
            usage.cache_hits += 1
        else:
            missing_l1.append((i, text, key))

    if missing_l1 and use_durable:
        durable_hits = get_cached([key for _, _, key in missing_l1])
        still_missing: list[tuple[int, str, str]] = []
        for i, text, key in missing_l1:
            if key in durable_hits:
                vector = list(durable_hits[key])
                _EMBEDDING_CACHE[key] = vector
                results[i] = vector
                usage.cache_hits += 1
            else:
                still_missing.append((i, text, key))
        missing_l1 = still_missing

    if missing_l1:
        usage.cache_misses += len(missing_l1)
        embedded = EmbeddingRunner(
            provider, usage=usage, **rate_limit_options
        ).embed(
            [text for _, text, _ in missing_l1]
        )
        _validate_provider_dimension(provider, embedded)
        to_persist: list[tuple[str, str, list[float]]] = []
        for (i, text, key), vector in zip(missing_l1, embedded):
            _EMBEDDING_CACHE[key] = vector
            results[i] = vector
            if use_durable:
                to_persist.append((key, model or "default", vector))
        if to_persist:
            put_cached(to_persist)

    out: list[list[float]] = []
    for v in results:
        if v is None:
            raise RuntimeError("embedding cache produced incomplete results")
        out.append(v)
    return out


def _validate_provider_dimension(provider: Any, vectors: list[list[float]]) -> None:
    if not vectors:
        return
    key = (str(provider.provider_name), str(provider.model))
    dimension = len(vectors[0])
    with _EMBEDDING_DIMENSIONS_LOCK:
        prior = _EMBEDDING_DIMENSIONS.setdefault(key, dimension)
    if prior != dimension:
        from services.embedding_providers.base import EmbeddingResponseError

        raise EmbeddingResponseError("Embedding response dimension drift detected")


CONTENT_STORE_LIMIT = 4000

#: Options whose presence declares that the operator wants text chunked.
_CHUNKING_DECLARATIONS = ("content_column", "chunk_size", "chunk_strategy", "chunk_unit")


def vector_chunking_declared(extra: Mapping[str, Any] | None) -> bool:
    """True when the destination declared chunked documents (D231).

    A table source is one object per row unless the operator names a content
    column, a chunking option, or ``vector_layout=document``; chunking an
    undeclared long cell turned a 30-row source into 159 objects. An explicit
    ``skip_chunking`` always wins.
    """
    cfg = extra or {}
    if "skip_chunking" in cfg and cfg.get("skip_chunking") is not None:
        return not bool(cfg.get("skip_chunking"))
    if str(cfg.get("vector_layout") or "").strip().lower() == "document":
        return True
    return any(cfg.get(key) not in (None, "") for key in _CHUNKING_DECLARATIONS)


def _is_store_compatible_vector_id(value: str) -> bool:
    """True when source PK can be used as vector-store document id."""
    text = (value or "").strip()
    if not text or len(text) > 128:
        return False
    # UUID / hex / alphanumeric / safe punct — refuse whitespace and control chars.
    if any(ch.isspace() for ch in text):
        return False
    return all(ch.isalnum() or ch in "-_.:@" for ch in text)


def _stable_vector_row_id(
    source_id: str,
    chunk_index: int,
    content: str,
    *,
    multi_chunk: bool,
) -> str:
    """Prefer source PK for upsert identity; hash only when PK missing/incompatible.

    Content must not be part of the id when a source PK exists — otherwise an
    edit creates a new vector id and leaves the old entity orphaned.
    """
    from services.vector_embedding import coerce_chunk_index

    sid = (source_id or "").strip()
    chunk = coerce_chunk_index(chunk_index)
    if sid:
        if not multi_chunk and chunk == 0 and _is_store_compatible_vector_id(sid):
            return sid
        return hashlib.sha256(f"{sid}:{chunk}".encode("utf-8")).hexdigest()[:32]
    return hashlib.sha256(
        f":{chunk}:{content}".encode("utf-8")
    ).hexdigest()[:32]


def _bounded_vector_content(
    content: str,
    metadata: dict[str, Any],
) -> tuple[str, dict[str, Any]]:
    """Cap stored content; stamp metadata when truncated (never silent shrink)."""
    text = content or ""
    if len(text) <= CONTENT_STORE_LIMIT:
        return text, metadata
    meta = dict(metadata or {})
    meta["_df_content_truncated"] = True
    meta["_df_content_original_len"] = len(text)
    meta["_df_content_store_limit"] = CONTENT_STORE_LIMIT
    return text[:CONTENT_STORE_LIMIT], meta


def vector_identity_columns(
    pk_cols: list[str] | None,
    mappings: list[dict] | None,
    records: list[dict[str, Any]] | None,
) -> list[str] | None:
    """One record-field name per destination PK component, or ``None``.

    Document identity must come from the contract PK, not just a column
    literally named ``id``: an ``employees(employee_id)`` source has no ``id``
    key, so every row fell back to a content-hash document id and two records
    with identical embedded text collided inside one upsert batch
    (``ON CONFLICT ... cannot affect row a second time``, QA MX2-17).

    Records stay source-header keyed with target overlays, so a PK component
    renamed on Map checks the mapped source spelling.
    """
    if not pk_cols:
        return None
    record_keys = set(records[0]) if records else set()
    source_by_target = {
        str(m.get("target") or "").strip(): str(m.get("source") or "").strip()
        for m in (mappings or [])
        if str(m.get("target") or "").strip()
    }
    out: list[str] = []
    for pk in pk_cols:
        pk_name = str(pk)
        src_name = source_by_target.get(pk_name)
        if pk_name in record_keys or not src_name:
            out.append(pk_name)
        else:
            out.append(src_name)
    return out or None


def _document_contract_text(
    record: Mapping[str, Any],
    content_column: str | None,
    embedding_column: str | None,
    exclude: set[str],
    fields: list[str] | None = None,
) -> str:
    """One declared rule for every row's embedded text (D209).

    ``fields`` are the mapped fields: the row JSON is those, not every header
    the reader carried along.
    """
    from services.document_chunking import PRECHUNKED_FLAG
    from services.value_serializer import is_reader_null_cell

    if content_column:
        value = record.get(content_column)
        return "" if value is None or is_reader_null_cell(value) else str(value)
    if embedding_column:
        return ""
    keep = set(fields or record.keys())
    safe = {
        k: (None if is_reader_null_cell(v) else v)
        for k, v in record.items()
        if k in keep and k not in exclude and k != PRECHUNKED_FLAG and k != embedding_column
    }
    return json.dumps(
        {k: sanitize_json_value(v) for k, v in safe.items()},
        ensure_ascii=False,
        separators=(",", ":"),
        sort_keys=True,
        default=sanitize_json_value,
        allow_nan=False,
    )


def vectorize_records(
    records: list[dict[str, Any]],
    *,
    content_column: str | None = None,
    embedding_column: str | None = None,
    metadata_columns: list[str] | None = None,
    exclude_pii_columns: list[str] | None = None,
    model: str | None = None,
    chunk_size: int = 512,
    chunk_overlap: int = 50,
    skip_chunking: bool = False,
    chunk_strategy: str = "recursive",
    chunk_unit: str = "chars",
    chunk_tokenizer: Any = None,
    text_template: str | None = None,
    durable_embedding_cache: bool | None = None,
    identity_columns: list[str] | None = None,
    usage: Any = None,
    embedding_extra: dict[str, Any] | None = None,
    existing_vector_docs: Mapping[str, Mapping[str, Any]] | None = None,
    doc_fingerprint_digest: str | None = None,
    skip_unchanged: bool = True,
    document_contract: bool = False,
    document_fields: list[str] | None = None,
) -> list[dict[str, Any]]:
    """Expand records into vector rows: id, content, embedding, metadata, source_id, chunk_index.

    ``document_contract`` (pgvector document layout, D209): the embedded text
    follows one rule for every row — the template, else ``content_column``
    (NULL / '' → empty content, no embedding), else the whole row as JSON —
    and metadata carries every mapped field with SQL NULL as ``None``.

    If ``embedding_column`` is supplied and contains a numeric vector or string
    representation, it is used directly. Otherwise the ``content_column`` is
    chunked and embedded — unless ``skip_chunking`` is True or the record carries
    ``_df_prechunked`` (document chunking already produced RAG-sized rows).

    If ``content_column`` is not supplied, the first textual column with a
    ``text`` semantic type or the longest string value is used.

    ``exclude_pii_columns`` are stripped from metadata and rejected as content
    (fail-closed — never embed or store excluded PII in the vector store).
    """
    from services.document_chunking import PRECHUNKED_FLAG
    from services.chunkers import ChunkerConfig, chunk as chunk_records
    from services.vector_sync import (
        vector_document_hash,
        vector_document_is_unchanged,
        vector_identity_issue,
        vector_metadata_hash,
        vector_record_key,
    )
    if identity_columns:
        from services.cdc_identity import is_present_cdc_row_key

        for record in records:
            missing = [col for col in identity_columns if not is_present_cdc_row_key(record.get(col))]
            if missing:
                raise ValueError(f"Vector identity is missing or blank for column(s): {', '.join(missing)}")
            issue = vector_identity_issue([record.get(col) for col in identity_columns])
            if issue:
                raise ValueError(f"Vector identity refused: {issue}")
    from services.vector_template import (
        TemplateConfigError,
        TemplateFieldMissingError,
        TemplateFieldRenderError,
        _parse_template,
        render_record_template,
    )

    exclude = {str(c) for c in (exclude_pii_columns or []) if c}
    if text_template is not None:
        excluded_folded = {field.casefold() for field in exclude}
        for _, field, _ in _parse_template(text_template):
            if field in exclude or (
                field is not None and field.casefold() in excluded_folded
            ):
                raise TemplateConfigError(
                    f"Template field {field!r} is excluded by the PII policy"
                )
    chunker_config = ChunkerConfig(
        strategy=chunk_strategy,
        chunk_size=chunk_size,
        chunk_overlap=chunk_overlap,
        unit=chunk_unit,
        tokenizer=chunk_tokenizer if isinstance(chunk_tokenizer, str) else None,
    )
    if content_column and content_column in exclude:
        raise ValueError(
            f"content_column '{content_column}' is excluded as PII — "
            "choose a non-PII text column or remove it from exclude_pii_columns"
        )

    rows: list[dict[str, Any]] = []
    prechunked_counts: dict[str, int] = {}
    for record in records:
        if skip_chunking or str(record.get(PRECHUNKED_FLAG) or "") in {
            "1",
            "true",
            "True",
        }:
            key = vector_record_key(record, identity_columns)
            if key:
                prechunked_counts[key] = prechunked_counts.get(key, 0) + 1
    for record in records:
        row_start = len(rows)
        rec = {k: v for k, v in record.items() if v is not None}
        prechunked = skip_chunking or str(rec.get(PRECHUNKED_FLAG) or "") in {"1", "true", "True"}

        content = ""
        template_error = ""
        if document_contract and text_template is None:
            content = _document_contract_text(
                record, content_column, embedding_column, exclude, document_fields
            )
        elif text_template is not None:
            try:
                content = render_record_template(text_template, rec)
            except (TemplateFieldMissingError, TemplateFieldRenderError) as exc:
                template_error = str(exc)
        elif content_column and content_column in rec:
            content = str(rec[content_column])
        else:
            # Prefer columns flagged as text/embedding content by heuristic.
            # Never auto-pick an excluded PII column as embed content.
            candidates = [
                k for k, v in rec.items()
                if isinstance(v, str)
                and len(v) > 20
                and k != PRECHUNKED_FLAG
                and k not in exclude
            ]
            if candidates:
                content = max((str(rec[c]) for c in candidates), key=len)
            elif "content" in rec and "content" not in exclude:
                content = str(rec["content"])
            else:
                # Universal fallback: embed a concise JSON representation of the
                # record so vector destinations never fail on short/numeric rows.
                safe_rec = {k: v for k, v in rec.items() if k not in exclude and k != PRECHUNKED_FLAG}
                raw_json = json.dumps(
                    {k: sanitize_json_value(v) for k, v in safe_rec.items()},
                    ensure_ascii=False,
                    separators=(",", ":"),
                    sort_keys=True,
                    default=sanitize_json_value,
                    allow_nan=False,
                )
                content = raw_json

        embedding = None
        embed_column_parse_failed = False
        embed_column_parse_reason = ""
        if embedding_column and embedding_column in rec:
            from services.vector_embedding import coerce_embedding

            bound, err = coerce_embedding(rec[embedding_column])
            if err:
                # Never fall through to hash/model re-embed. Same binder the
                # vector writers use — float(x) invented Auto 1.234 / 2**53+1.
                embed_column_parse_failed = True
                embed_column_parse_reason = (
                    f"embedding_column '{embedding_column}' {err} — "
                    "refuse silent re-embed"
                )
            else:
                embedding = bound

        # Contract identity is the document id's first choice: an employees
        # table whose PK is ``employee_id`` has no ``id`` key, so every row
        # used to hash to the *content* — two records with identical embedded
        # text produced the same vector id and the ON CONFLICT batch failed
        # "cannot affect row a second time" (QA MX2-17). Composite keys join
        # with a unit separator so ("ab","c") never equals ("a","bc").
        source_id = vector_record_key(rec, identity_columns)
        metadata = (dict(record) if document_contract else rec.copy())
        if content_column and content_column in metadata and not document_contract:
            del metadata[content_column]
        if embedding_column and embedding_column in metadata:
            del metadata[embedding_column]
        metadata.pop(PRECHUNKED_FLAG, None)
        for col in exclude:
            metadata.pop(col, None)
        if metadata_columns:
            allowed = set(metadata_columns) - exclude
            metadata = {k: v for k, v in metadata.items() if k in allowed}

        existing_chunk_index = 0
        chunk_index_error = ""
        try:
            from services.vector_embedding import coerce_chunk_index

            existing_chunk_index = coerce_chunk_index(rec.get("chunk_index"))
        except ValueError as exc:
            # Never invent chunk 0 from garbage — stamp for writer quarantine.
            chunk_index_error = str(exc)
            existing_chunk_index = 0

        prepared_chunks = None
        if content and not prechunked and not embedding and not template_error:
            prepared_chunks = chunk_records(
                content,
                chunker_config,
                tokenizer=chunk_tokenizer
                if not isinstance(chunk_tokenizer, str)
                else None,
            )
            if not prepared_chunks:
                from services.chunkers import Chunk

                prepared_chunks = [Chunk(content, 0)]
        doc_chunk_count = (
            prechunked_counts.get(source_id, 1)
            if prechunked
            else len(prepared_chunks)
            if prepared_chunks is not None
            else 1
        )
        metadata_hash = vector_metadata_hash(metadata)
        # The persisted document hash excludes supplied vector values.
        if (
            not template_error
            and not chunk_index_error
            and not embed_column_parse_failed
            and not embedding_column
            and doc_fingerprint_digest
            and vector_document_is_unchanged(
                (existing_vector_docs or {}).get(source_id),
                doc_hash=vector_document_hash(content, doc_fingerprint_digest),
                chunk_count=doc_chunk_count,
                metadata_hash=metadata_hash,
                enabled=skip_unchanged,
            )
        ):
            rows.append(
                {
                    "source_id": source_id,
                    "_df_unchanged_skipped": True,
                }
            )
            continue

        if template_error:
            bounded, meta = _bounded_vector_content("", metadata)
            rows.append({
                "id": _stable_vector_row_id(
                    source_id, existing_chunk_index, "template-reject", multi_chunk=False
                ),
                "content": bounded,
                "embedding": None,
                "metadata": meta,
                "source_id": source_id,
                "chunk_index": existing_chunk_index,
                "_df_embed_error": template_error,
            })
        elif chunk_index_error:
            bounded, meta = _bounded_vector_content(content, metadata)
            rows.append({
                "id": _stable_vector_row_id(
                    source_id, existing_chunk_index, bounded, multi_chunk=False
                ),
                "content": bounded,
                "embedding": None,
                "metadata": meta,
                "source_id": source_id,
                "chunk_index": rec.get("chunk_index"),
                "_df_embed_error": chunk_index_error,
            })
        elif embed_column_parse_failed:
            # Operator mapped an embedding column — never invent a content embedding
            # when that column is present but unparseable (silent fidelity invent).
            bounded, meta = _bounded_vector_content(content, metadata)
            rows.append({
                "id": _stable_vector_row_id(
                    source_id, existing_chunk_index, bounded, multi_chunk=False
                ),
                "content": bounded,
                "embedding": None,
                "metadata": meta,
                "source_id": source_id,
                "chunk_index": existing_chunk_index,
                "_df_embed_error": embed_column_parse_reason,
            })
        elif embedding:
            bounded, meta = _bounded_vector_content(content, metadata)
            rows.append({
                "id": _stable_vector_row_id(
                    source_id, existing_chunk_index, bounded, multi_chunk=False
                ),
                "content": bounded,
                "embedding": embedding,
                "metadata": meta,
                "source_id": source_id,
                "chunk_index": existing_chunk_index,
            })
        elif content and prechunked:
            vectors = embed(
                [content], model=model, durable=durable_embedding_cache,
                usage=usage, embedding_extra=embedding_extra,
            )
            vector = vectors[0] if vectors else None
            bounded, meta = _bounded_vector_content(content, metadata)
            _annotate_embed_backend(meta, model)
            rows.append({
                "id": _stable_vector_row_id(
                    source_id, existing_chunk_index, bounded, multi_chunk=False
                ),
                "content": bounded,
                "embedding": vector,
                "metadata": meta,
                "source_id": source_id,
                "chunk_index": existing_chunk_index,
            })
        elif content:
            chunks = prepared_chunks or []
            multi = len(chunks) > 1
            embeddings = embed(
                [part.text for part in chunks], model=model,
                durable=durable_embedding_cache,
                usage=usage, embedding_extra=embedding_extra,
            )
            for part, vector in zip(chunks, embeddings):
                bounded, meta = _bounded_vector_content(part.text, metadata)
                if part.section is not None:
                    meta["_df_section"] = part.section
                _annotate_embed_backend(meta, model)
                rows.append({
                    "id": _stable_vector_row_id(
                        source_id, part.index, bounded, multi_chunk=multi
                    ),
                    "content": bounded,
                    "embedding": vector,
                    "metadata": meta,
                    "source_id": source_id,
                    "chunk_index": part.index,
                })
        else:
            # No content and no embedding: still index metadata as a sparse row.
            # Fingerprint metadata — a fixed "metadata" token collided every row
            # when source PK was missing (silent upsert overwrite).
            meta_fp = json.dumps(
                metadata or {},
                ensure_ascii=False,
                separators=(",", ":"),
                sort_keys=True,
                default=str,
            )
            rows.append({
                "id": _stable_vector_row_id(
                    source_id, 0, meta_fp or "{}", multi_chunk=False
                ),
                "content": "",
                "embedding": None,
                "metadata": metadata,
                "source_id": source_id,
                "chunk_index": 0,
                # The declared rule gave this row no text: a document with
                # no vector (NULL), never a fabricated one (D209).
                **({"_df_empty_text": True} if document_contract else {}),
            })
        for row in rows[row_start:]:
            if not row.get("_df_embed_error"):
                row["_df_document_text"] = content
                row["_df_chunk_count"] = doc_chunk_count
                row["_df_metadata_hash"] = metadata_hash
    # Two records can still collapse to the same vector id — identical embedded
    # content under the no-PK hash path, or two chunks of one record that are
    # byte-identical. A single INSERT ... ON CONFLICT DO UPDATE refuses to touch
    # the same row twice ("cannot affect row a second time", QA MX2-17). Last
    # wins, matching the DO UPDATE semantics the statement encodes anyway.
    # An unchanged-skip marker has no id: each one names its own document and
    # is never collapsed (D285: all but the last were dropped from the census).
    seen_ids: dict[str, int] = {}
    for idx, row in enumerate(rows):
        seen_ids[str(row.get("id") or f"\0{idx}")] = idx
    if len(seen_ids) < len(rows):
        keep = set(seen_ids.values())
        rows = [row for idx, row in enumerate(rows) if idx in keep]
    return rows
