<!-- SPDX-License-Identifier: Apache-2.0 -->
# MBT Fixture Exceptions Inventory

English | [日本語](mbt-fixture-exceptions.ja.md)

- Tracking issue: #2158 (related: #1982)
- Enforced by: `cargo run --locked --manifest-path tools/xtask/Cargo.toml -p xtask -- mbt-replay-policy` (wired into `scripts/check_fast_gates.sh` and checked by `xtask check-workflows`)
- Related policy: [MBT Definition and Gate](../design/mbt-definition-and-gate.md), [Testing and Verification](../guides/testing-and-verification.md#3-quint-and-mbt)

## Policy Summary

New MBT registrations in `mbt-replays/*.json` must use `"mode": "quint-connect"` so ITF traces are generated from the Quint spec and replayed at test time instead of pre-committing static JSON fixtures.

Legacy `"mode": "fixture"` registrations on `main` (1,315 entries at initial freeze: 430 positive, 885 negative) are frozen in [`mbt-replays/frozen-fixtures.lock`](../../mbt-replays/frozen-fixtures.lock):

- `mbt-replays/frozen-fixtures.lock` is **strictly non-increasing** and **never silent**: backward-compatibility shims and silent grandfathering are forbidden. No new entry may be added, and entries must be deleted as soon as a registration is migrated to `"mode": "quint-connect"`, removed, or converted to an approved exception. On every passing run while entries remain, `xtask mbt-replay-policy` emits one `warning[legacy-fixture-compat]` line per frozen entry (matching `tools/syn-check`) plus a GitHub Actions `::warning::` annotation; at 0 entries it emits `warning[empty-legacy-compat-lock]` until `mbt-replays/frozen-fixtures.lock` is deleted.
- **Migrate-on-touch**: modifying any `fixture` / `fixtures` JSON referenced by a frozen registration, or modifying its semantic registration fields (`spec`, `test`, `mode`, `fixture`/`fixtures`, `generator`), requires migrating that registration to `"mode": "quint-connect"` (and removing it from `frozen-fixtures.lock`) or recording an approved exception below.

## Allowed Exception Categories

A `"mode": "fixture"` registration outside `mbt-replays/frozen-fixtures.lock` is permitted only when it falls into one of the three categories below and declares `"fixture_exception_kind"`, a non-empty single-line `"fixture_exception_reason"`, an existing `"generator"` script/tool path in the repository, and a matching 1:1 row in this inventory:

| `fixture_exception_kind` | Scope |
|---|---|
| `simulation` | `quint run` simulations that cannot be expressed in `quint-connect` |
| `cli-replay` | End-to-end CLI or external-process replays |
| `negative-control` | Counterexamples or negative controls that cannot be represented in `quint-connect` |

Convenience or avoiding `quint-connect` wiring is never a valid exception.

## Approved Fixture Exceptions

Currently 0 approved exceptions are registered outside `mbt-replays/frozen-fixtures.lock` (all 1,315 legacy fixture registrations remain frozen in `mbt-replays/frozen-fixtures.lock` under migrate-on-touch).

<!-- mbt-fixture-exceptions:start -->
| Registration | Kind | Generator | Reason |
|---|---|---|---|
<!-- mbt-fixture-exceptions:end -->
