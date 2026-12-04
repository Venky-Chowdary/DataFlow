"""The image Validate must judge when a pre-load transform is approved.

Execute shapes rows on the read, before any writer sees them, so the rows the
destination is offered are the transformed rows. Validate was still judging the
raw source: an operator who added ``strip_characters`` to remove a control
character watched Validate block on that control character, on a value the write
would never have carried. That is the worst kind of gate — it refuses work the
engine would have done correctly, and it teaches the operator that the transform
step does nothing.

This module resolves the one image both phases agree on: the recipe applied to
the rows Validate holds, the column set it produces, and the types those columns
now carry. It changes no gate; it only makes every gate ask its question about
the values that will actually be written.
"""

from __future__ import annotations

from collections.abc import Iterable
from dataclasses import dataclass, field
from typing import Any, Mapping, Sequence

from services.schema_inference import infer_schema_map
from services.set_graph import block_message
from services.shape_engine import ShapeRowError
from services.shape_models import ShapeError, ShapeRecipe


class ShapePreflightRefused(ValueError):
    """The approved recipe cannot run on the rows Validate holds."""


@dataclass(frozen=True, slots=True)
class ShapedPreflightImage:
    """What Validate should judge, and the evidence for why it differs."""

    applied: bool
    recipe_hash: str
    columns: list[str]
    column_types: dict[str, str]
    sample_rows: list[dict[str, Any]] | None
    rows_in: int = 0
    rows_out: int = 0
    rows_removed: int = 0
    rows_diverted: int = 0
    retyped_columns: dict[str, str] = field(default_factory=dict)

    def note(self) -> str:
        """One operator-facing line describing what Validate judged."""
        if not self.applied:
            return ""
        parts = [f"Transform recipe {self.recipe_hash} applied before the gates"]
        if self.rows_removed:
            parts.append(f"{self.rows_removed} sampled row(s) removed by transform")
        if self.rows_diverted:
            parts.append(f"{self.rows_diverted} sampled row(s) diverted by transform")
        if self.retyped_columns:
            named = ", ".join(
                f"{name} → {carrier}" for name, carrier in sorted(self.retyped_columns.items())
            )
            parts.append(f"transformed column type(s) re-read from the transformed sample: {named}")
        return " — ".join(parts)


def shaped_preflight_image(
    recipe_payload: Any,
    *,
    columns: Sequence[str],
    column_types: Mapping[str, str],
    sample_rows: Sequence[Mapping[str, Any]] | None,
    typed_values: bool = False,
    flatten_record: Mapping[str, Any] | None = None,
) -> ShapedPreflightImage:
    """Apply an approved recipe to the Validate image, or pass it through.

    Raises :class:`ShapePreflightRefused` when the recipe is unrunnable or
    refuses one of the rows Validate holds — Validate fails closed rather than
    scoring a program Execute would abort on.

    ``typed_values`` is the source's value model, the same flag Execute's
    runner carries: a database's '' and whitespace are stored values, a
    file's empty cell is NULL. Judging a database sample under file rules
    predicted values the write never produced.

    ``flatten_record`` is a document source's own reader record
    (``services.preflight_sample.source_flatten_record``): a dropped field
    drops the columns flattened out of a real sub-document, as at Execute.
    """
    declared = [str(c) for c in columns]
    declared_types = {str(k): str(v) for k, v in (column_types or {}).items()}
    rows = [dict(r) for r in (sample_rows or [])]
    passthrough = ShapedPreflightImage(
        applied=False,
        recipe_hash="",
        columns=declared,
        column_types=declared_types,
        sample_rows=None if sample_rows is None else rows,
    )

    record = flatten_record if isinstance(flatten_record, Mapping) else {}
    try:
        recipe = ShapeRecipe.parse(
            recipe_payload,
            source_columns=declared or None,
            # A dropped document field drops its flattened columns (D443): the
            # plan shows the column set Execute writes.
            column_lineage=record.get("lineage"),
            document_fields=record.get("fields"),
        )
    except ShapeError as exc:
        raise ShapePreflightRefused(
            f"The approved transform recipe cannot run against this source: {exc}"
        ) from exc
    blocked = block_message(recipe.set_graph)
    if blocked:
        raise ShapePreflightRefused(blocked)
    if not recipe.enabled_steps:
        return passthrough

    from services.shape_apply import ShapeRunner

    runner = ShapeRunner(recipe, typed_values=typed_values)
    # Validate counts diverted rows; it never persists them.
    runner._engine.keep_diverted_records = False
    effect = runner.effect
    try:
        # Buffering steps emit at end-of-stream — the sample is the stream.
        shaped = list(runner.population(rows))
    except ShapeRowError as exc:
        raise ShapePreflightRefused(
            f"The approved transform recipe refused a sampled row: {exc}"
        ) from exc

    out_columns = list(recipe.output_columns) or _columns_of(shaped) or declared
    out_types, retyped = shaped_column_types(
        out_columns,
        declared_types=declared_types,
        touched=recipe.touched_columns,
        rows=shaped,
        recipe=recipe,
        typed_values=typed_values,
    )
    return ShapedPreflightImage(
        applied=True,
        recipe_hash=recipe.recipe_hash,
        columns=out_columns,
        column_types=out_types,
        sample_rows=None if sample_rows is None else shaped,
        rows_in=effect.rows_in,
        rows_out=effect.rows_out,
        rows_removed=effect.rows_shaped_out,
        rows_diverted=effect.rows_diverted,
        retyped_columns=retyped,
    )


def _columns_of(rows: Sequence[Mapping[str, Any]]) -> list[str]:
    seen: list[str] = []
    for row in rows:
        for key in row:
            name = str(key)
            if name not in seen:
                seen.append(name)
    return seen


def shaped_column_types(
    columns: Sequence[str],
    *,
    declared_types: Mapping[str, str],
    touched: frozenset[str],
    rows: Sequence[Mapping[str, Any]],
    recipe: ShapeRecipe | None = None,
    typed_values: bool = False,
) -> tuple[dict[str, str], dict[str, str]]:
    """Types for the transformed image: declared where untouched, re-read where not.

    A column no step wrote keeps the type the source declared — inference from a
    sample is weaker evidence than the catalog. A column the recipe wrote (a cast,
    a parse, a derived column) no longer holds the declared carrier, so its type is
    re-read from the transformed values through the same inference every other read
    path uses. The recipe's scale ceiling is then applied so Validate and Execute
    report the same carrier — a column rounded to whole numbers is ``INTEGER``,
    not a leftover ``DECIMAL(p,s)`` that Map would refuse into an existing INT.
    """
    from services.shape_apply import apply_shape_type_ceilings, recipe_output_schema

    if recipe is not None:
        # One rule with Execute (shaped_schema): the carrier Map is shown is
        # the carrier the writer creates.
        resolved = recipe_output_schema(
            recipe, columns, rows, declared_types, typed_values=typed_values
        )
        retyped = {
            name: carrier
            for name, carrier in resolved.items()
            if declared_types.get(name, carrier) != carrier
        }
        return resolved, retyped

    resolved: dict[str, str] = {}
    retyped: dict[str, str] = {}
    needs_inference = [
        name for name in columns if name in touched or name not in declared_types
    ]
    inferred: dict[str, str] = {}
    if needs_inference and rows:
        samples: dict[str, list[str]] = {}
        for name in needs_inference:
            values: list[str] = []
            for row in rows:
                value = row.get(name)
                if value is None:
                    continue
                values.append(str(value))
            samples[name] = values
        inferred, _intel = infer_schema_map(samples)

    for name in columns:
        if name in needs_inference:
            carrier = str(inferred.get(name) or "").strip()
            if carrier:
                resolved[name] = carrier
                continue
            # Nothing to read from (an all-null derived column in this sample):
            # keep the declared carrier if there is one and say nothing more.
            if name in declared_types:
                resolved[name] = declared_types[name]
            continue
        resolved[name] = declared_types[name]
    if recipe is not None:
        resolved = apply_shape_type_ceilings(resolved, recipe)
    for name, carrier in resolved.items():
        if declared_types.get(name, carrier) != carrier:
            retyped[name] = carrier
    return resolved, retyped


def shaped_population_rows(
    recipe_payload: Any,
    rows: Iterable[Mapping[str, Any]] | None,
    *,
    source_columns: Sequence[str] | None = None,
    typed_values: bool = False,
) -> Iterable[Mapping[str, Any]] | None:
    """Apply the approved recipe to a stored-file population, or pass it through.

    Validate must scan the image Execute will write. A ``round`` step that
    makes a decimal fit would be blocked if we scanned the raw upload.

    ``source_columns`` are the columns the recipe *reads* (the raw file's
    header), never the shaped image's: a rename or derive step checked
    against its own output refused the recipe with HTTP 500.
    """
    if rows is None:
        return None
    from itertools import chain

    from services.shape_apply import build_shape_runner

    if source_columns is None:
        # The walked rows say what the recipe reads: their own keys.
        it = iter(rows)
        first = next(it, None)
        if first is None:
            return iter(())
        source_columns = list(first)
        rows = chain([first], it)
    runner = build_shape_runner(
        recipe_payload, source_columns=source_columns, typed_values=typed_values
    )
    if runner is None:
        return rows
    return runner.population(rows)
