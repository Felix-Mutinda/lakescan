# 0001: Type pyarrow with community stubs, and limit where it's imported

Date: 2026-11-29. Status: accepted.

## Context

lakescan is checked with Pyright in strict mode. The pyarrow 26.0.1 wheel we inspected
(Windows, Python 3.14) has no `py.typed` marker and no stub files.

Apache Arrow is adding official annotations, partly based on the community `pyarrow-stubs`
project. On 2026-11-29, core data structures were merged, while the pull requests for Parquet,
filesystems and I/O were still open. Arrow also holds the annotations back from its wheels until
they're complete ([apache/arrow#50168](https://github.com/apache/arrow/pull/50168)). We found no
release date.

`pyarrow-stubs` 20.0.0.20260819 targets an older pyarrow API and is released less often than
before (2 releases so far in 2026, against 19 in 2025). Its repository isn't archived.

## What we measured

We type-checked a script of the pyarrow calls lakescan expects to use. All of them ran correctly
on pyarrow 26.0.1.

| | Without stubs | With stubs |
|---|---|---|
| Strict-mode errors on the working calls | 101 | 21 |
| Errors other than unknown types | 0 | 1, a false alarm |
| Ten sampled types inferred as `Unknown` | 10 | 0 |
| Deliberate mistakes caught, of 3 | 3 | 3 |

The false alarm: the stubs lack `Statistics.has_null_count`, which exists at runtime and which
pruning will need.

The three mistakes (wrong argument type, missing method, misspelled keyword) don't separate the
two setups. The difference is in return values: without stubs, an `Unknown` result isn't checked
where we go on to use it.

## Decision

1. Use `pyarrow-stubs` as a **development dependency**. lakescan users don't install it.
2. In modules that import pyarrow, and only there, we may turn off `reportUnknownMemberType`,
   `reportUnknownArgumentType` and `reportUnknownVariableType` with a comment at the top of the
   file. In the measurement, these rules covered every error except the false alarm.
3. When the stubs are wrong, ignore that one rule on that one line, and give the reason.
4. Ruff bans pyarrow imports except in listed files. `expr`, `request` and `pruning` are never
   listed, so they stay fully strict.
5. lakescan's own signatures stay explicit. Values read from pyarrow into plain types get an
   annotation where they enter our code.

## Consequences

- We get specific types for most pyarrow results, at the cost of trusting stubs that can be wrong
  or out of date. Tests remain the proof of runtime behaviour.
- Someone using lakescan sees pyarrow types in our signatures as unknown unless their own setup
  provides pyarrow types.
- Changing course is cheap: remove the development dependency and the related ignore comments.

## Found since

- 2026-11-29, the first scan: a second false alarm. The stubs reject `Schema.metadata`
  (`dict[bytes, bytes]`) as the `metadata` argument of `pa.schema`. It's handled by rule 3.

## Review

Revisit when a pyarrow release ships `py.typed`: remove `pyarrow-stubs` and the relaxed rules.
Also revisit if the stubs cause repeated false alarms.
