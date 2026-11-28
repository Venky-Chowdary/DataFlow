"""Bind a Transform Library recipe to a transfer/schedule.

A schedule never stores recipe steps twice — it stores the *binding*:
recipe id, the version it resolved to, the mode (``pin`` vs ``follow``), and
the parameter values. Resolution compiles the recipe into the canonical
``shape_recipe`` payload the engine already executes, so a bound recipe and
a hand-authored shape recipe share one path, one hash gate, one proof.

``pin``   — the version resolved at bind time is baked in. A later library
            edit never reaches the schedule.
``follow``— each run re-resolves the latest version. If that changes the
            recipe the Validate-approved hash no longer matches and the run
            refuses, naming the drift — an upgrade is never silent.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

from services.shape_models import ShapeError, ShapeRecipe
from services.transform_recipe import TransformRecipe, compile_recipe

BINDING_MODES = frozenset({"pin", "follow"})


@dataclass
class ResolvedBinding:
    recipe: TransformRecipe
    payload: dict[str, Any]
    recipe_hash: str
    bound_version: int


def resolve_recipe_binding(
    recipe_id: str,
    *,
    version: int | None = None,
    params: dict[str, Any] | None = None,
    source_columns: list[str] | None = None,
    workspace_id: str | None = None,
) -> ResolvedBinding:
    """Resolve ``recipe_id`` (+version/params) into an engine-ready payload.

    Raises ValueError naming the exact refusal — draft recipe, missing
    version, unbound parameter, contract drift, or an op that cannot compile.
    Callers surface it as a 422/refusal; a recipe that cannot resolve never
    reaches a run.
    """
    from services.transform_library import get_transform_library

    recipe = get_transform_library().get(
        recipe_id, workspace_id=workspace_id, version=version
    )
    if recipe is None:
        raise ValueError(
            f"Transform recipe {recipe_id}"
            + (f" version {version}" if version else "")
            + " not found — pick a transform from the Library dropdown, "
            "or create it first"
        )
    if recipe.status != "active":
        issues = "; ".join(recipe.issues) or "not validated"
        raise ValueError(
            f"Transform recipe '{recipe.name}' is a draft and cannot bind "
            f"({issues}) — fix and validate it in the Library first"
        )
    if not recipe.enabled:
        raise ValueError(
            f"Transform recipe '{recipe.name}' is disabled — enable it in "
            "the Library before binding it to a transfer"
        )
    payload, shape = compile_recipe(
        recipe, source_columns=source_columns, params=params
    )
    return ResolvedBinding(
        recipe=recipe,
        payload=payload,
        recipe_hash=shape.recipe_hash,
        bound_version=recipe.version,
    )


def _recipe_steps(shape: Any) -> list[Any]:
    if not isinstance(shape, dict):
        return []
    steps = shape.get("steps")
    return list(steps) if isinstance(steps, list) else []


def _read_column_names(columns: Any) -> list[str] | None:
    """The source read's column names, or ``None`` when the caller holds none."""
    names = [str(name).strip() for name in (columns or []) if str(name).strip()]
    return names or None


def _program_hash(steps: list[Any]) -> str:
    """The identity of staged steps, or ``""`` when they are not a program."""
    try:
        return ShapeRecipe.parse({"steps": steps}).recipe_hash
    except ValueError:
        return ""


def compile_transfer_recipe(request: Any, *, read_columns: Any = None) -> bool:
    """Compile ``transform_recipe_id`` into ``shape_recipe``, or refuse.

    Execute reads ``shape_recipe`` only. A run that stored the library id and
    left ``shape_recipe`` empty shipped the raw rows under a verified badge
    (D400). Pin mode bakes the version resolved here. A library edit between
    stage and confirm changes the hash and is refused — the new recipe is
    not applied silently. An empty id does nothing. Returns True when this
    call attached the compiled recipe.

    The recipe runs on the read, before Map, so its column contract is the
    source read (``read_columns``), never Map's mapping sources. Those are the
    recipe's output: after ``rename note -> memo`` Map holds ``memo``, and
    checking the recipe against Map refused the rename preview had just run
    (D400). Validate passes the source columns it judges. Execute holds none
    before the read, so here it checks the program's identity, and the read
    checks the columns it actually got (``build_shape_runner``).

    Staged ``shape_recipe`` steps are kept only when they are the pinned
    version's program (the same ``recipe_hash``), so Execute runs exactly the
    version preview and Validate ran.
    """
    recipe_id = str(getattr(request, "transform_recipe_id", "") or "").strip()
    if not recipe_id:
        return False
    mode = str(getattr(request, "transform_recipe_version_mode", "") or "pin").strip().lower() or "pin"
    if mode not in BINDING_MODES:
        raise ValueError(
            f"transform_recipe_version_mode must be one of {sorted(BINDING_MODES)}"
        )
    version = int(getattr(request, "transform_recipe_version", 0) or 0) or None
    params = getattr(request, "transform_recipe_params", None) or None
    read = _read_column_names(read_columns)
    try:
        bound = resolve_recipe_binding(
            recipe_id,
            version=version if mode == "pin" else None,
            params=params if isinstance(params, dict) else None,
            source_columns=read,
            # "" is the unassigned bucket, never "every workspace": the lookup
            # stays inside the run's workspace, as the Library route's does.
            workspace_id=str(getattr(request, "workspace_id", "") or "").strip(),
        )
    except ShapeError as exc:
        if read is None:
            raise
        raise ValueError(
            f"Transform recipe {recipe_id} cannot run on this source. {exc}. "
            "Fix the step in the Library, or pick the source that has this "
            "column, then run Validate again."
        ) from exc
    existing = _recipe_steps(getattr(request, "shape_recipe", None))
    approved = str(getattr(request, "approved_shape_recipe_hash", "") or "").strip()
    if existing:
        if approved and approved != bound.recipe_hash:
            raise ValueError(
                "Transform recipe "
                f"{recipe_id} changed between stage and confirm "
                f"(approved {approved}, library now {bound.recipe_hash}). "
                "The new recipe was not applied. Stage the run again so the "
                "plan and the execute recipe are the same."
            )
        if _program_hash(existing) != bound.recipe_hash:
            raise ValueError(
                f"This run has shape_recipe steps and transform_recipe_id {recipe_id}, "
                "and they are not the same compiled recipe. Put the steps in the "
                "library recipe, or drop one of them, then stage the run again."
            )
        # Preview compiled this version: keep its steps and stamp what they are.
        request.transform_recipe_version = bound.bound_version
        request.transform_recipe_version_mode = mode
        request.approved_shape_recipe_hash = bound.recipe_hash
        return False
    request.shape_recipe = bound.payload
    request.transform_recipe_version = bound.bound_version
    request.transform_recipe_version_mode = mode
    request.approved_shape_recipe_hash = bound.recipe_hash
    return True


def compile_preflight_recipe(body: Any, *, read_columns: Any = None) -> None:
    """Validate judges the library recipe Execute will run (D400, R8).

    ``body`` is a preflight request: its ``shape_recipe`` becomes the compiled
    recipe, so the gates see the shaped image. A recipe that cannot compile
    (a draft, a missing id, steps mixed with another recipe, a step on a
    column the source does not have) raises ValueError here, before Confirm.

    The recipe is checked against the source the run reads: ``read_columns``
    when given (a plan's source columns), else the body's ``columns`` (the
    source table Validate judges; a rename's old name is still there). Map's
    source names are the names the recipe emits, so they are never the
    contract (D400).

    The recipe is looked up in the caller's workspace, as Execute does: a
    preflight body carries none, and an unscoped lookup compiled another
    workspace's recipe (R11) that Execute then refused (R8). The body is never
    asked for one, because the caller writes the body.
    """
    from types import SimpleNamespace

    from services.workspace_filter import current_workspace_stamp

    probe = SimpleNamespace(
        transform_recipe_id=str(getattr(body, "transform_recipe_id", "") or ""),
        transform_recipe_version=int(getattr(body, "transform_recipe_version", 0) or 0),
        transform_recipe_version_mode=str(getattr(body, "transform_recipe_version_mode", "") or "pin"),
        transform_recipe_params=getattr(body, "transform_recipe_params", None),
        workspace_id=current_workspace_stamp(for_write=False) or "",
        shape_recipe=getattr(body, "shape_recipe", None),
        approved_shape_recipe_hash="",
    )
    if read_columns is None:
        read_columns = getattr(body, "columns", None)
    if compile_transfer_recipe(probe, read_columns=read_columns):
        body.shape_recipe = probe.shape_recipe


def compile_plan_recipe(plan_id: str, body: Any) -> None:
    """:func:`compile_preflight_recipe` for the plan-scoped Validate.

    Studio validates through ``POST /transfer/plans/{id}/preflight``, so the
    pinned recipe is compiled there too, against the plan's source columns
    (what the read returns), before a plan can turn green.
    """
    if not str(getattr(body, "transform_recipe_id", "") or "").strip():
        return
    from services.transfer_plan_store import get_plan

    plan = get_plan(plan_id)
    if plan is None:
        return  # The plan preflight answers "not found" the usual way.
    compile_preflight_recipe(body, read_columns=list(plan.source_columns or []))


def recipe_ignored_failure(request: Any) -> str:
    """Why a run that named a library recipe must not be called verified.

    The proof checks recipe output. An id with no compiled steps means the
    raw rows would be certified (D400). Empty when the recipe is absent or
    compiled.
    """
    recipe_id = str(getattr(request, "transform_recipe_id", "") or "").strip()
    if not recipe_id or _recipe_steps(getattr(request, "shape_recipe", None)):
        return ""
    return (
        f"Transform recipe {recipe_id} was not compiled into this run "
        "(shape_recipe has no steps). The destination would hold the raw "
        "rows, so the run is refused instead of verified."
    )


def apply_schedule_binding(
    payload: dict[str, Any],
    *,
    source_columns: list[str] | None = None,
    workspace_id: str | None = None,
) -> dict[str, Any]:
    """Resolve a schedule create/update payload's transform binding.

    Mutates and returns ``payload``: on success ``shape_recipe`` carries the
    compiled steps and ``transform_recipe_version`` the version actually
    bound. An empty ``transform_recipe_id`` clears the binding (and the
    shape recipe it produced) only when the caller explicitly sent it.
    """
    recipe_id = str(payload.get("transform_recipe_id") or "").strip()
    if not recipe_id:
        return payload
    mode = str(payload.get("transform_recipe_version_mode") or "pin").strip().lower()
    if mode not in BINDING_MODES:
        raise ValueError(
            f"transform_recipe_version_mode must be one of {sorted(BINDING_MODES)}"
        )
    version = int(payload.get("transform_recipe_version") or 0) or None
    bound = resolve_recipe_binding(
        recipe_id,
        version=version if mode == "pin" else None,
        params=payload.get("transform_recipe_params"),
        source_columns=source_columns,
        workspace_id=workspace_id,
    )
    payload["shape_recipe"] = bound.payload
    payload["transform_recipe_version"] = bound.bound_version
    payload["transform_recipe_version_mode"] = mode
    return payload


def compile_and_record_recipe(request: Any, job_id: str, store: Any) -> str:
    """Compile a saved recipe into ``request`` and stamp it on the job (D400).

    Returns the refusal text when the recipe cannot run as asked (a draft, a pin
    drift, a second recipe, or a recipe the run would ignore), else ``""``. A
    compiled recipe is written on the job record so Resume, replay and the
    proof read the same shape the run used; a failure to store it is logged and
    never turns a runnable transfer into a refusal.
    """
    import logging

    try:
        compiled = compile_transfer_recipe(request)
    except ValueError as exc:
        return str(exc)
    refusal = recipe_ignored_failure(request)
    if compiled and not refusal:
        try:
            store.update_job_fields(
                job_id,
                {
                    "transfer_request.shape_recipe": request.shape_recipe,
                    "transfer_request.transform_recipe_version": request.transform_recipe_version,
                    "transfer_request.transform_recipe_version_mode": request.transform_recipe_version_mode,
                    "transfer_request.approved_shape_recipe_hash": request.approved_shape_recipe_hash,
                },
                touch_updated_at=False,
            )
        except Exception:
            logging.getLogger(__name__).exception(
                "Could not store the compiled recipe on %s", job_id
            )
    return refusal
