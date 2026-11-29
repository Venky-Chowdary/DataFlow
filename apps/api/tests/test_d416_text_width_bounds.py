"""D416 review — a text step's NVARCHAR width bound is in UTF-16 units, and real.

SQL Server ``NVARCHAR(n)`` counts UTF-16 units; the step functions count code
points. The review of f55b46db6 found ``pad`` bounded as ``max(width, target)``:
an ``NVARCHAR(10)`` holding five emoji, padded to 8 with spaces, was declared
``NVARCHAR(10)`` and the value is 13 units (truncation, or a failed write on
create). It also found ``lower`` ×2 / ``upper`` ×3, while ``sql_lower`` /
``sql_upper`` map one code point to one code point, so (trim, lower) on
``NVARCHAR(100)`` planned ``NVARCHAR(200)`` and an existing ``NVARCHAR(100)``
table was reviewed — the D416 symptom itself.

Every bound here is checked against the step's one implementation: the case
mappings over every code point, ``pad`` over every short text of one- and
two-unit characters, and random step chains run through the shape runner.
"""

from __future__ import annotations

import itertools
import random

import pytest

_ASTRAL = "😀"  # one code point, two UTF-16 units


def _units(text: str) -> int:
    return len(text.encode("utf-16-le")) // 2


def _declared(steps: list[dict], declared: str, sample: str = "x") -> str:
    from services.shape_preflight import shaped_preflight_image

    image = shaped_preflight_image(
        {"steps": [{"column": "c", **st} for st in steps]},
        columns=["c"], column_types={"c": declared},
        sample_rows=[{"c": sample}], typed_values=True,
    )
    return str(image.column_types["c"])


def _width(carrier: str) -> int | None:
    inner = carrier.upper().removeprefix("NVARCHAR(").rstrip(")")
    return None if inner == "MAX" else int(inner)


def _run(steps: list[dict], declared: str, values: list[str]) -> list[object]:
    from services.shape_apply import build_shape_runner

    runner = build_shape_runner(
        {"steps": [{"column": "c", **st} for st in steps]},
        source_columns=["c"], source_types={"c": declared}, typed_values=True,
    )
    assert runner is not None
    rows = runner.records([{"c": v} for v in values])
    rows.extend(runner.drain())
    return [r["c"] for r in rows]


# ------------------------------------------------------------------ the reviewer's repros


@pytest.mark.parametrize(
    ("declared", "value", "pad", "least"),
    [
        ("NVARCHAR(10)", _ASTRAL * 5, {"width": 8, "fill": " "}, 13),
        ("NVARCHAR(5)", "abcde", {"width": 10, "fill": _ASTRAL}, 15),
        ("NVARCHAR(5)", "a", {"width": 10, "fill": _ASTRAL}, 19),
    ],
)
def test_pad_is_declared_at_least_the_units_it_writes(declared, value, pad, least) -> None:
    steps = [{"op": "pad", "options": pad}]
    width = _width(_declared(steps, declared))
    [out] = _run(steps, declared, [value])
    assert _units(str(out)) == least, out
    assert width is None or width >= least, (width, out)


def test_pad_with_an_astral_fill_reaches_two_units_per_code_point() -> None:
    from services.shape_text_width import pad_units

    assert pad_units(5, {"width": 10, "fill": _ASTRAL}) == 20
    assert pad_units(10, {"width": 8, "fill": " "}) == 13
    assert pad_units(10, {"width": 8, "fill": "0" + _ASTRAL}) == 16


@pytest.mark.parametrize("fill", [" ", "0", "ab", _ASTRAL, "a" + _ASTRAL, _ASTRAL + "a"])
@pytest.mark.parametrize("side", ["left", "right"])
def test_pad_bound_holds_over_every_short_text(fill, side) -> None:
    """Every text of 'a' / emoji within ``width`` units, every target: the bound is
    never exceeded, and with a uniform fill it is reached (the worst case, not a guess)."""
    from services.shape_expr import FUNCTIONS
    from services.shape_text_width import pad_units

    fn = FUNCTIONS["lpad" if side == "left" else "rpad"].impl
    for width in range(1, 7):
        texts = [
            "".join(p) for n in range(1, width + 1)
            for p in itertools.product("a" + _ASTRAL, repeat=n) if _units("".join(p)) <= width
        ]
        for target in range(1, 9):
            bound = pad_units(width, {"width": target, "fill": fill})
            worst = max(_units(fn(t, target, fill)) for t in texts)
            assert worst <= bound, (width, target, fill, worst, bound)
            if width >= 2 and len({_units(ch) for ch in fill}) == 1:
                assert worst == bound, (width, target, fill, worst, bound)


# ------------------------------------------------------------------ case: measured, not assumed


def test_case_growth_matches_the_case_functions_over_every_code_point() -> None:
    """lower / upper are one unit per unit; title_case peaks at three (U+0390)."""
    from services.shape_expr import FUNCTIONS
    from services.shape_text_width import CASE_GROWTH, TITLE_CASE_GROWTH

    lower, upper, title = (FUNCTIONS[n].impl for n in ("lower", "upper", "title_case"))
    worst = {"lower": 0.0, "upper": 0.0, "title": 0.0}
    for cp in itertools.chain(range(0xD800), range(0xE000, 0x110000)):
        ch = chr(cp)
        units = 2 if cp > 0xFFFF else 1
        # A blank character reads as NULL (None): it writes no units.
        worst["lower"] = max(worst["lower"], _units(lower(ch) or "") / units)
        worst["upper"] = max(worst["upper"], _units(upper(ch) or "") / units)
        # title_case lowers every character, then upper-cases a word's first:
        # each lowered code point is written as itself or its upper case.
        grown = sum(max(_units(d), _units(d.upper())) for d in ch.lower())
        assert _units(title(ch) or "") <= grown, hex(cp)
        worst["title"] = max(worst["title"], grown / units)
    assert worst == {"lower": CASE_GROWTH["lower"], "upper": CASE_GROWTH["upper"],
                     "title": TITLE_CASE_GROWTH}, worst
    assert _units(title("ΐ")) == 3


def test_case_keeps_the_width_and_title_widens_to_three_units() -> None:
    assert _declared([{"op": "case", "options": {"mode": "lower"}}], "NVARCHAR(100)") == "NVARCHAR(100)"
    assert _declared([{"op": "case", "options": {"mode": "upper"}}], "NVARCHAR(100)") == "NVARCHAR(100)"
    assert _declared([{"op": "case", "options": {"mode": "title"}}], "NVARCHAR(100)") == "NVARCHAR(300)"
    # 600 exceeds both the source width (200) and the widest key (450).
    assert _declared([{"op": "case", "options": {"mode": "title"}}], "NVARCHAR(200)") == "NVARCHAR(MAX)"
    title = [{"op": "case", "options": {"mode": "title"}}]
    assert _declared(title, "NVARCHAR(1)") == "NVARCHAR(3)"
    [out] = _run(title, "NVARCHAR(1)", ["ΐ"])
    assert _units(str(out)) == 3


# ------------------------------------------------------------------ literals


def test_a_non_string_default_is_measured_as_the_text_it_becomes() -> None:
    from services.shape_text_width import literal_units

    assert literal_units(False) == 5 and literal_units(12345678) == 8
    assert literal_units({"a": 1}) is None
    assert _declared([{"op": "default_if_null", "options": {"value": False}}],
                     "NVARCHAR(2)") == "NVARCHAR(5)"


def test_a_literal_replace_is_measured_in_units() -> None:
    lengthens = [{"op": "replace", "options": {"search": "a", "replacement": _ASTRAL}}]
    assert _declared(lengthens, "NVARCHAR(10)") == "NVARCHAR(MAX)"
    keeps = [{"op": "replace", "options": {"search": _ASTRAL, "replacement": "ab"}}]
    assert _declared(keeps, "NVARCHAR(10)") == "NVARCHAR(10)"


# ------------------------------------------------------------------ random chains, real values

_POOL = "aZ ß\tİΐﬁ東" + _ASTRAL + "\U00010400"  # Deseret capital: astral with a case pair


def _random_step(rng: random.Random) -> dict:
    op = rng.choice(["trim", "collapse_whitespace", "strip_characters", "case", "pad",
                     "default_if_null", "replace"])
    if op == "strip_characters":
        return {"op": op, "options": {"characters": rng.choice(["digits", "whitespace", "punctuation"])}}
    if op == "case":
        return {"op": op, "options": {"mode": rng.choice(["lower", "upper", "title"])}}
    if op == "pad":
        return {"op": op, "options": {"width": rng.randint(1, 12),
                                      "fill": rng.choice([" ", "0", _ASTRAL, "x" + _ASTRAL]),
                                      "side": rng.choice(["left", "right"])}}
    if op == "default_if_null":
        return {"op": op, "options": {"value": rng.choice(["NA", _ASTRAL * 3, False, 1234])}}
    if op == "replace":
        a, b = rng.sample(["a", "ß", _ASTRAL, "ab", "Z"], 2)
        return {"op": op, "options": {"search": a, "replacement": b}}
    return {"op": op}


def _random_value(rng: random.Random, width: int) -> str | None:
    if rng.random() < 0.1:
        return None
    out = ""
    while True:
        ch = rng.choice(_POOL)
        if _units(out + ch) > width:
            return out or "a"
        out += ch


def test_random_chains_never_write_past_the_declared_width() -> None:
    rng = random.Random(416)
    for _ in range(150):
        width = rng.randint(1, 12)
        steps = [_random_step(rng) for _ in range(rng.randint(1, 4))]
        declared = f"NVARCHAR({width})"
        values = [_random_value(rng, width) for _ in range(30)]
        planned = _width(_declared(steps, declared))
        for out in _run(steps, declared, values):
            if planned is not None and out is not None:
                assert _units(str(out)) <= planned, (steps, out, planned)
