# Live Expression Filters in Python: Design

**Date:** 2026-12-27
**Status:** Implemented 2026-12-27, with one change: no comparison limit (see
[Size limits](#size-limits))
**Goal:** `table.filter("amount >= 1000")` returns a live `FilterView` whose
predicate runs in Rust, with the same `tick()` and chaining behaviour as a
filter built from a lambda.

## Problem

Python has two ways to filter, and neither is both live and fast:

- `table.filter(callable)` returns a live view, but calls Python for every
  row it evaluates.
- `table.filter_expr(expression)` runs in Rust, but returns a plain list of
  row indices. It never updates and nothing can be chained on it.

The server already builds live filters from the same expressions
(`pipeline_spec::build_filter`), so only Python lacks them.

Measured on 200,000 rows (one FLOAT64 predicate, 80% of rows match, medians of
7, release wheel, Python 3.13, shared Linux cloud container):

| Operation | Time |
|---|---|
| Build a lambda filter | 162 ms |
| `filter_expr`, same predicate | 9.8 ms |
| `tick()` after 1 edit, lambda filter | 0.003 ms |
| `tick()` after 256 edits, lambda filter | 1.8 ms |
| `tick()` after 257 edits, lambda filter | 141 ms |

The gain is in builds and in refreshes past the 256-change replay bound.
Small ticks are already cheap.

### Expression behaviour that matters for a live view

Checked against the current build:

1. **A misspelled column is silent.** `scroe > 90` matches nothing, and both
   `scroe IS NULL` and `NOT scroe > 90` match every row.
2. **A type mismatch is silent.** `id = 'x'` on an INT32 column and
   `day > '2024-01-01'` on a DATE column match nothing. The language has no
   date literals.
3. **`NOT` is two-valued.** `NOT score > 90` keeps rows where `score` is
   NULL; `score <= 90` does not. SQL would drop them in both.
4. **Large expressions crash the interpreter.** The parser, evaluator and
   destructor recurse without a limit. `filter_expr` with 20,000 nested
   parentheses, 100,000 `NOT`s or 1,000,000 `OR` terms ends in a segmentation
   fault. The server's 4,096-byte predicate limit protects it: 4,090 nested
   parentheses or `!`s left a release server running.

A list that comes back empty is easy to notice. A live view that stays empty
in a dashboard is not, so 1 and 2 need an error at creation.

## Decisions

1. **`filter()` accepts a string or a callable.** This covers `Table.filter`,
   `JoinView.filter` and the explicit `FilterView(table, predicate)`
   constructor. A string fails today with `'str' object is not callable` as
   soon as there is a row, so no working code changes meaning.
2. **One Python filter type with two predicate kinds** (approach A).
3. **Expression filters are checked when created.** Unknown columns and
   comparisons that can never match raise `ValueError`.
4. **`parse_expr` gets size limits**, which also fixes the crash in
   `filter_expr`.
5. **`filter_expr` is otherwise unchanged.** It still returns indices and still
   accepts unknown columns, which
   `test_invalid_column_returns_no_matches` pins.

## Approaches considered

Implementation:

- **A. A predicate enum inside `PyFilterViewInner` (chosen).** Sync, replay,
  output history, registration, compaction, iteration and chaining stay as
  they are. Only evaluation and refresh differ by kind.
- **B. Wrap the Rust `FilterView` in the Python class.** The Rust type fits an
  infallible predicate, but `PyFilterView`, its iterator, `RegisteredView` and
  `tick()` would each need two cases for one behaviour.
- **C. Translate the expression into a Python lambda.** Rejected: it keeps the
  per-row Python cost that this work removes.

API:

- **A. Overload `filter()` (chosen).** One name for "a live filtered view",
  and existing chains gain expressions without new methods.
- **B. A new method, such as `filter_where()`.** Rejected: a second name for
  the same result, on every class that has `filter()`.
- **C. Make `filter_expr` return a view.** Rejected: it breaks callers that
  use the index list.

## Design

### Predicate

```rust
enum FilterPredicate {
    Python(PyObject),
    Expr(crate::expr::Expr),
}
```

`PyFilterViewInner.predicate` holds this in place of a `PyObject`. A single
helper builds it from the Python argument, for all three entry points:

- a `str` is parsed, then checked against the parent's columns;
- any other callable becomes `Python`;
- anything else raises `TypeError`: `filter() takes an expression string or a
  callable`.

The last case is a small change. `filter(5)` on an empty table succeeds today
and only fails once a row arrives.

A failed parse or check creates no view and registers nothing. `Table.filter`
and `JoinView.filter` already register only after construction succeeds.

### Checks at creation

A new `expr::check_expr` walks the expression and looks up each column in the
parent (`column_index`, `column_type`):

| Case | Result |
|---|---|
| Column not in the parent | `ValueError` naming the column and listing the available ones |
| Numeric column against a number | Allowed |
| STRING column against a string | Allowed |
| BOOL column against `true`/`false` with `=` or `!=` | Allowed |
| BOOL column with `<`, `<=`, `>`, `>=` | `ValueError` |
| Any other type pairing, including every DATE or DATETIME comparison | `ValueError` naming both types |
| Any comparison with the literal `NULL` | `ValueError` suggesting `IS NULL` |
| `IS NULL` / `IS NOT NULL` on any known column | Allowed |
| Column type unknown (`column_type` is `None`) | Column name and `NULL` checks only |

For dates the message suggests a Python callable, which can compare them.

`JoinView` reports no column types, so over a join a misspelled column is
caught but a type mismatch is not. See Non-goals.

### Evaluation

- **Replay (up to 256 parent changes).** `prepare_filter_changes` is called as
  today; its predicate closure calls `eval_expr` on the reconstructed row. No
  `PyDict` is built and Python is not called.
- **Refresh (creation, larger batches, missing history).** The Python path
  copies every parent row before the first callback, because a callback may
  re-enter the table. An expression cannot, so its path keeps the parent
  borrowed and reads only the referenced columns, through `eval_expr_fast` and
  `ReadableTable::get_value`. New indices are collected first and committed
  only after the whole scan succeeds.
- **Version guard.** `check_parent_version` stays for callables only. Nothing
  can mutate the parent during a Rust evaluation.
- **Cursors, versions and history.** Both refresh paths share one commit step
  that sets the cursor, generation and parent version, invalidates output
  history and bumps `sync_count`. This must not be duplicated: a difference
  there would break children silently.

An expression filter cannot fail during `tick()` because of its predicate.

### Size limits

> **Changed during implementation.** A 4,096-term chain overflowed a 512 KB
> stack in a debug build. Instead of a lower limit, `parse_expr` now joins
> `AND`/`OR` chains into balanced trees, so depth grows with the logarithm of
> the length and long chains need no limit. Only the 128-level nesting limit
> shipped. The rest of this section, decision 4's plural "limits", and the
> last risk describe the original plan.

`parse_expr` returns an error, raised as `ValueError`, beyond either limit:

- **128 levels of nesting**, counting parentheses and `NOT`/`!`;
- **4,096 comparisons** (including `IS NULL` tests) in one expression.

Both are needed. Nesting drives parser recursion. A flat `a OR b OR c` chain
parses in a loop but builds a left-deep tree, so evaluating and dropping it
recurse once per term. The numbers come from the probes above and leave room
for threads with small stacks (512 KB on macOS secondary threads). A test on
such a thread confirms them; if it fails, lower the limits.

`filter_expr` and the server's filter nodes use the same parser. On the wire
this rejects 129 or more nested levels, which were accepted before, with a
`ViewError`. No message shape changes, so the protocol version stays 4.

### Unchanged on purpose

- **`NOT` with NULL.** Changing it would alter existing `filter_expr` results
  and server pipelines. The Python reference will state the rule and show
  `score IS NOT NULL AND NOT score > 90`.
- **Syntax.** No date literals, `IN`, `LIKE`, arithmetic, column-to-column
  comparison or quoted column names. A column whose name is not a plain
  identifier, or is a keyword, needs a callable.

## Performance target

On the table above: building an expression filter within 2x of `filter_expr`
on the same machine, and the 257-edit tick likewise. The 1-edit and 256-edit
ticks must be no slower than the lambda filter's. If reading by name misses
the target, resolve column indices once per refresh.

Record before and after numbers in `docs/PERFORMANCE_COMPARISON.md` with the
environment, per the project's benchmark rule. Lambda filters must not slow
down.

## Testing

**Rust (`expr.rs`)**

- Each row of the check table, including type unknown.
- 128 levels parse and 129 fail, for parentheses, `NOT`, `!` and a mix. 4,096
  comparisons parse and 4,097 fail.
- At both limits, parse, evaluate and drop on a thread with a 512 KB stack.

**Python (`tests/python/test_expression_filters.py`)**

- An expression filter equals the matching lambda filter at creation and
  after each `tick()`, over random batches of inserts, edits and deletes,
  including NULLs and batches on both sides of the 256-change bound. Both
  storage hints, with and without string interning.
- `table.filter(expr).sort()`, `.group_by()` and `.sort().group_by()` match
  chains built from the lambda filter.
- A replayed batch keeps history: an edit outside the filter leaves
  `sorted_child.sync()` returning `False`. Correct results alone would not
  show a lost history, because the child would rebuild.
- `join.filter(expr)` updates after a tick on either table, sees `right_`
  columns, and treats an unmatched side as NULL.
- The explicit `FilterView(table, expr)` works and stays unregistered.
- Errors: syntax, unknown column, each rejected pairing, a non-callable (also
  on an empty table), and an expression over each limit. After each,
  `registered_view_count()` is unchanged.
- `filter_expr` raises instead of crashing beyond the limits, and still
  returns `[]` for an unknown column.
- After `tick()`, `pending_changes_count()` is 0.

**Existing suites** pass unchanged, in particular the callable filter tests
for retry and for predicates that mutate the parent.

## Documentation

- `README.md`: the Filtering section and the views table ("Filter rows with
  Python lambdas").
- `docs/PYTHON_BINDINGS_README.md`: `filter()` signatures, the checks, the
  limits, the `NOT` rule, and when to use a callable.
- `docs/GETTING_STARTED.md`: the `filter_expr` passage, which contrasts the
  two methods.
- `docs/WEBSOCKET_PROTOCOL.md`: the nesting and comparison limits.
- `docs/API_GUIDE.md`: the limits on `parse_expr` and `filter_expr`.
- `docs/ORIGINAL_VISION.md`: Implementation Status.
- `.claude/rules/python-bindings.md`: the two predicate kinds.
- `.claude/rules/tables-and-columns.md`: the limits, and a correction to
  "`filter_expr` uses SQL NULL semantics", which is not true of `NOT`.

## Non-goals

- `filter()` on filter, sorted, aggregate, projection or computed views. That
  is the separate "chain every Python view" item; its filters will accept
  strings through the same helper.
- Column types on `JoinView`. Adding them could also move joins' children onto
  different typed paths, so it needs its own change and tests.
- Applying the creation checks to server pipelines or `filter_expr`.
- New expression syntax, and three-valued `NOT`.
- Skipping evaluation when an edit touches no referenced column.

## Risks

- **The two evaluators drift.** Replay uses `eval_expr` and refresh uses
  `eval_expr_fast`. They agree today; the random comparison test crosses the
  256-change bound so that both run against the same oracle.
- **A valid expression is rejected.** The checks reject only comparisons that
  `compare_values` always answers `false`. A unit test compares the two over
  every pairing of column type, operator and literal.
- **The limits are too low for generated expressions.** A generated list of
  more than 4,096 ids fails with a clear error, where it worked up to roughly
  the crash point before. A callable with a Python `set` is the alternative,
  and an `IN` operator would be the proper fix.
