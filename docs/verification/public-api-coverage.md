# Public API Verification Coverage

English | [日本語](public-api-coverage.ja.md)

The AST of all 13 crates under `crates/` is enumerated and checked against the [Public API Ledger](public-api-coverage.tsv). The initial baseline was `90e024079`. On follow-up `main` (`964d3e25d`), all 5,285 entries have ledger rows with 0 validation violations.

| Ledger Status | API Count | Share of Total |
| --- | ---: | ---: |
| Covered by 1+ verification axes | 215 | 4.07% |
| Namespace / re-export declarations | 135 | 2.55% |
| Value types, constants, accessors, etc. | 183 | 3.46% |
| Testkit helper APIs | 11 | 0.21% |
| Tracked via follow-up issue | 87 | 1.65% |
| Unverified mapping at initial registration | 4,654 | 88.06% |

Among the 215 covered APIs, 121 map to Quint, 35 to MBT with negative controls, 20 to PBT, and 90 to Lean (APIs covered by multiple axes are counted in each axis; percentage denominator is 5,285). Covered behaviors are described in `scope` inside [public-api-evidence.json](public-api-evidence.json). Items beneath a namespace are checked per public API.

The 87 tracked items consist of 80 Stream I/O, compression, and TCP/TLS boundary APIs ([#1900](https://github.com/fraktor-io/fraktor-rs/issues/1900)) and 7 resizer and Typed Props APIs ([#2306](https://github.com/fraktor-io/fraktor-rs/issues/2306)). Rust replays for framing and file I/O read fixtures; because their MBT registry execution mode is `quint-connect`, this tally counts their corresponding Quint and Lean evidence.

## Prioritizing Existing Gaps

Out of the initial 4,660 baseline gaps, 4,654 signatures remain current. They include both APIs needing additional verification and APIs whose existing evidence still needs mapping. Individual IDs live in the ledger; behaviors to confirm live in each profile's `reason`.

| Priority | Count | Review Order |
| --- | ---: | --- |
| 1 | 2,427 | Actor executor/shutdown/supervision 824, Stream runtime 778, Typed runtime 382, host/sync 220, deadline/FSM 103, mailbox/dispatcher 77, Stream DSL 43 |
| 2 | 2,215 | Testkit state 694, collections/value conversions 344, events/logging 253, Stream domain decisions 385, Actor config 142, Actor domain decisions 163, routing 125, port contracts 109 |
| 3 | 12 | Value types, constants, event representations |

Start Priority 1 with public paths involving dropped deliveries, double termination, post-stop reentrancy, and timeout ordering. For Priority 2, match public operations against existing theorems and independent reference models. For Priority 3, establish boundary-condition evidence or exclusion rationale per type. For trace-driven MBT/PBT/negative-control hardening findings, see [PBT / MBT Verification Findings](pbt-mbt-findings-2306.md).

## Updating the Ledger

Whenever you add a public module or public API or change observable behavior, record the guaranteed behavior and verification evidence in the ledger. When strengthening Quint, MBT, or PBT, add a negative control detecting a broken variant in the same PR. MBTs replay Quint traces, and PBTs record seeds or finite input sequences so failures reproduce deterministically. See [Testing and Verification Guide](../guides/testing-and-verification.md#3-quint-and-mbt).

`bash scripts/check_fast_gates.sh` validates the ledger whenever public APIs or evidence inputs change, and CI invokes the same script. To run locally:

```sh
cargo run --locked --manifest-path tools/xtask/Cargo.toml -p xtask -- public-api-coverage
cargo test --locked --manifest-path tools/xtask/Cargo.toml --test public_api_coverage
```

1. When adding APIs or changing signatures, inspect the declaration location and signature printed by the error. Pass `--inventory` to dump current signatures and locations as JSON.
2. Add one line per signature and profile ID in `public-api-coverage.tsv`, sorted ascending by signature. Remove rows for deleted APIs.
3. When adding a profile in `public-api-evidence.json`, include a `scope` describing the verified behavior plus at least one axis from the table below. Share a profile only when its evidence genuinely applies to every referenced API.
4. For exclusions, record `exclude` with a concrete `reason`. For tracked items, use `pending-issue:#<number>`. When resolving an initial `baseline-gap`, replace its profile in the ledger row. `public-api-baseline.sha256` pins the initial signature set and rejects `baseline-gap` on any new signature.

| Axis | Profile Reference Target |
| --- | --- |
| `quint` | `.qnt#<declaration>` registered under `quint-verify/` (target action, invariant, or definition). |
| `mbt` | Positive replay ID under `mbt-replays/`. Verified via existing MBT checks for a same-spec negative control, test function, and step-by-step matching. Fixture replays must load the fixture in the test or a same-file helper; Quint Connect replays pass the spec path to the replay function. |
| `pbt` | `*.rs#<test-fn>`. Iterates over reproducible seeded or finite inputs to check properties. |
| `lean` | `.lean#<theorem>` listed in `lean_paths` of `tools/lean/targets/<Name>.json`. Verified to exist with no `sorry` or `admit`. |

The AST walker traverses public paths from each crate root, including items re-exported from private leaf modules: modules, public types/functions, inherent methods, public trait items, public fields, enum variants, constants, and public macro declarations. It unions ASTs across feature combinations and deduplicates identical signatures. Macro expansion, dependency internals, and per-impl trait behavior are checked by `rustc` and dedicated verification jobs. Exit 0 confirms referential and registry integrity; reviewers verify that evidence actually covers the changed behavior.

Record any upstream ambiguities, `no_std` constraints, or reentrancy pitfalls found during verification with implementation `file:line`, Pekko v2.0.0 citations, and concrete reproduction conditions in [Spec Ambiguities and Pitfalls](spec-ambiguities-and-pitfalls.md).
