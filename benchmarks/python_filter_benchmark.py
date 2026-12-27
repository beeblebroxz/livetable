#!/usr/bin/env python3
"""Live Python filters: a callable predicate against an expression string.

Reports medians in milliseconds for building the view and for tick() after a
number of value edits. 257 edits exceed the replay bound, so that tick rebuilds.

Usage: python3 python_filter_benchmark.py [rows] [repeats]
"""

import statistics
import sys
import time

import livetable

T = livetable.ColumnType
ROWS = int(sys.argv[1]) if len(sys.argv) > 1 else 200_000
REPEATS = int(sys.argv[2]) if len(sys.argv) > 2 else 15
PREDICATES = {
    "callable": lambda row: row["amount"] >= 1000,
    "expression": "amount >= 1000",
}


def make_table():
    table = livetable.Table("t", livetable.Schema([
        ("id", T.INT32, False),
        ("amount", T.FLOAT64, False),
        ("region", T.STRING, False),
    ]))
    table.append_rows([
        {"id": i, "amount": float(i % 5000), "region": "NSEW"[i % 4]} for i in range(ROWS)
    ])
    return table


def median_ms(action, setup=lambda repeat: None):
    times = []
    for repeat in range(REPEATS):
        setup(repeat)
        start = time.perf_counter()
        result = action()
        times.append(time.perf_counter() - start)
        del result
    return 1000 * statistics.median(times)


def main():
    table = make_table()
    print(f"{ROWS:,} rows, median of {REPEATS}, ms")
    print(f"filter_expr (index list)  {median_ms(lambda: table.filter_expr('amount >= 1000')):9.3f}")
    for name, predicate in PREDICATES.items():
        try:
            table.filter(predicate)
        except TypeError:
            print(f"{name}: not supported by this build")
            continue
        print(f"{name + ' build':25} {median_ms(lambda: table.filter(predicate)):9.3f}")
        view = table.filter(predicate)
        table.tick()
        for edits in (1, 256, 257):
            def edit(repeat):
                for i in range(edits):
                    row = (i * 701 + repeat) % ROWS
                    table.set_value(row, "amount", float((i * 37 + repeat) % 5000) + 0.5)
            print(f"{f'{name} tick, {edits} edits':25} {median_ms(table.tick, edit):9.3f}")
        del view


if __name__ == "__main__":
    main()
