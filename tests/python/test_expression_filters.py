"""Live filters built from expression strings: table.filter("amount >= 10")."""

import datetime
import gc
import random

import pytest
import livetable

T = livetable.ColumnType

EXPRESSION = "(amount >= 50 AND region != 'N') OR note IS NULL"


def matches(row):
    return (
        row["amount"] is not None and row["amount"] >= 50 and row["region"] != "N"
    ) or row["note"] is None


def random_row(rng, key):
    return {
        "id": key,
        "amount": rng.choice([None, float(rng.randint(0, 100))]),
        "region": rng.choice("NSEW"),
        "note": rng.choice([None, "x", "y", "z"]),
    }


def make_table(rng, rows, **options):
    table = livetable.Table("t", livetable.Schema([
        ("id", T.INT32, False),
        ("amount", T.FLOAT64, True),
        ("region", T.STRING, False),
        ("note", T.STRING, True),
    ]), **options)
    table.append_rows([random_row(rng, i) for i in range(rows)])
    return table


def mutate(table, rng, count):
    for _ in range(count):
        kind = rng.random()
        if kind < 0.6 and len(table):
            column = rng.choice(["amount", "region", "note"])
            value = random_row(rng, 0)[column]
            table.set_value(rng.randrange(len(table)), column, value)
        elif kind < 0.8 or not len(table):
            table.insert_row(rng.randint(0, len(table)), random_row(rng, 1000))
        else:
            table.delete_row(rng.randrange(len(table)))


@pytest.fixture
def people():
    table = livetable.Table("people", livetable.Schema([
        ("id", T.INT32, False),
        ("score", T.FLOAT64, True),
        ("name", T.STRING, False),
        ("active", T.BOOL, False),
        ("day", T.DATE, False),
        ("at", T.DATETIME, False),
    ]))
    for i, score in enumerate([95.0, None, 50.0]):
        table.append_row({
            "id": i, "score": score, "name": "abc"[i], "active": i != 1,
            "day": datetime.date(2024, 1, 1 + i),
            "at": datetime.datetime(2024, 1, 1 + i),
        })
    return table


@pytest.mark.parametrize("storage", ["fast_reads", "fast_updates"])
@pytest.mark.parametrize("interning", [False, True])
def test_matches_callable_filter_and_chains(storage, interning):
    rng = random.Random(7)
    table = make_table(rng, 300, storage=storage, use_string_interning=interning)
    agg = [("total", "amount", "sum"), ("n", "id", "count")]

    def build(predicate):
        view = table.filter(predicate)
        ranked = view.sort(["amount", "id"], descending=[True, False])
        return [view, ranked, view.group_by("region", agg), ranked.group_by("region", agg)]

    def rows(views):
        plain = [list(view) for view in views[:2]]
        grouped = [sorted(view, key=lambda r: r["region"]) for view in views[2:]]
        return plain + grouped

    live, oracle = build(EXPRESSION), build(matches)
    assert rows(live) == rows(oracle)
    assert 0 < len(live[0]) < len(table)

    # 256 changes replay; more than that rebuild.
    for count in [1, 3, 40, 255, 256, 257, 400] * 3:
        mutate(table, rng, count)
        table.tick()
        assert table.pending_changes_count() == 0
        assert list(live[0]) == [row for row in table if matches(row)]
        assert rows(live) == rows(oracle)


def test_excluded_edit_keeps_history_for_children(people):
    view = people.filter("score > 90")
    child = view.sort("id")
    people.set_value(2, "score", 60.0)
    assert view.sync() is False
    # A lost history would also give the right rows, by rebuilding.
    assert child.sync() is False
    people.set_value(2, "score", 99.0)
    assert view.sync() is True
    assert child.sync() is True
    assert [row["id"] for row in child] == [0, 2]


def test_filter_over_a_join_updates_from_either_table():
    left = livetable.Table("l", livetable.Schema([("id", T.INT32, False), ("a", T.INT32, False)]))
    right = livetable.Table("r", livetable.Schema([("id", T.INT32, False), ("b", T.INT32, False)]))
    left.append_rows([{"id": i, "a": i * 10} for i in range(4)])
    right.append_rows([{"id": 0, "b": 5}, {"id": 1, "b": 50}])
    joined = left.join(right, on="id")
    high = joined.filter("right_b >= 10 AND a < 100")
    unmatched = joined.filter("right_b IS NULL")
    assert [row["id"] for row in high] == [1]
    assert [row["id"] for row in unmatched] == [2, 3]

    right.append_row({"id": 2, "b": 70})
    right.tick()
    assert [row["id"] for row in high] == [1, 2]
    assert [row["id"] for row in unmatched] == [3]
    left.set_value(1, "a", 500)
    left.tick()
    assert [row["id"] for row in high] == [2]

    before = left.registered_view_count(), right.registered_view_count()
    with pytest.raises(ValueError, match="right_c"):
        joined.filter("right_c > 1")
    assert before == (left.registered_view_count(), right.registered_view_count())


def test_explicit_constructor_is_not_registered(people):
    view = livetable.FilterView(people, "active = true")
    assert people.registered_view_count() == 0
    assert len(view) == 2
    people.set_value(1, "active", True)
    assert view.sync() is True
    assert len(view) == 3


def test_child_outlives_the_python_filter(people):
    ranked = people.filter("score >= 0").sort("score", descending=True)
    gc.collect()
    people.set_value(1, "score", 99.0)
    people.tick()
    assert [row["id"] for row in ranked] == [1, 0, 2]


@pytest.mark.parametrize("expression, message", [
    ("score >", "Expected"),
    ("", "Expected column name"),
    ("scroe > 90", "'scroe' not found; available columns: id, score"),
    ("scroe IS NULL", "'scroe' not found"),
    ("NOT scroe > 90", "'scroe' not found"),
    ("id = 'x'", "Int32 and cannot be compared with a string"),
    ("name > 5", "String and cannot be compared with a number"),
    ("name = true", "String and cannot be compared with a boolean"),
    ("active = 1", "Bool and cannot be compared with a number"),
    ("active > false", "only = and !="),
    ("day > '2024-01-01'", "callable"),
    ("at = 5", "callable"),
    ("score = NULL", "IS NULL"),
    ("(" * 129 + "id = 1" + ")" * 129, "nested"),
])
def test_rejects_bad_expressions(people, expression, message):
    with pytest.raises(ValueError, match=message):
        people.filter(expression)
    with pytest.raises(ValueError, match=message):
        livetable.FilterView(people, expression)
    assert people.registered_view_count() == 0


def test_rejects_non_callables_even_on_an_empty_table():
    table = livetable.Table("e", livetable.Schema([("id", T.INT32, False)]))
    for predicate in [5, None, ["id > 1"]]:
        with pytest.raises(TypeError, match="expression string or a callable"):
            table.filter(predicate)
    assert table.registered_view_count() == 0


def test_null_semantics(people):
    assert [r["id"] for r in people.filter("score <= 90")] == [2]
    # NOT is two-valued: a NULL score fails `score > 90`, so NOT keeps it.
    assert [r["id"] for r in people.filter("NOT score > 90")] == [1, 2]
    assert [r["id"] for r in people.filter("score IS NOT NULL AND NOT score > 90")] == [2]
    assert [r["id"] for r in people.filter("day IS NOT NULL")] == [0, 1, 2]


@pytest.mark.parametrize("nested", [
    "(" * 100_000 + "id = 1" + ")" * 100_000,
    "NOT " * 200_000 + "id = 1",
])
def test_deep_nesting_raises_instead_of_crashing(people, nested):
    with pytest.raises(ValueError, match="nested"):
        people.filter_expr(nested)


def test_long_generated_chain(people):
    chain = " OR ".join(f"id = {i}" for i in range(2, 200_000))
    assert people.filter_expr(chain) == [2]
    assert len(people.filter(chain)) == 1


def test_filter_expr_still_ignores_unknown_columns(people):
    assert people.filter_expr("scroe > 90") == []
