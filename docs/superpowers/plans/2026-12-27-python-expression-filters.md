# Live expression filters in Python: plan

**Spec:** `docs/superpowers/specs/2026-12-27-python-expression-filters-design.md`

## Global Constraints

- Callable filters behave and perform as before: same errors, retry contract,
  mutation guard, names and registration.
- `filter_expr` and server filter nodes change only by the new size limits.
- One commit step for both refresh paths.
- Clippy `-D warnings` for default, `--features server` and
  `--features python`.

### Task 1: Expression limits and checks (`impl/src/expr.rs`)

- [ ] `MAX_EXPR_NESTING` (128) and `MAX_EXPR_COMPARISONS` (4,096), enforced
  in the parser.
- [ ] `check_expr(expr, columns)` per the spec's table.
- [ ] Tests: both limits, a 512 KB thread at both limits, the check table, and
  every type/operator/literal pairing against `compare_values`.

### Task 2: Python filter (`impl/src/python_bindings.rs`)

- [ ] `FilterPredicate`; one helper builds it for the three entry points.
- [ ] Expression refresh reads referenced columns only, under one borrow.
- [ ] `tests/python/test_expression_filters.py` per the spec.

### Task 3: Measure, docs and full suite

- [ ] Before/after numbers from one script on one machine.
- [ ] Docs listed in the spec.
- [ ] Rust, Python and integration suites; all three clippy runs.
