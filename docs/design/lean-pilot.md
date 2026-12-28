# Formal verification pilot with Lean

English | [日本語](./lean-pilot.ja.md)

> **Current mechanisms (`main`, 2026-12-19).** The merge queue for `main` is disabled (#1244). A pull request lands by auto-merge (`gh pr merge --auto --squash`) once its required checks are green and every conversation is resolved, so the `merge_group` runs this document describes no longer happen. Which runner each job uses for each event is rendered from the routing table by `xtask workflow-route render` (#1319). The heavy checks run on `main` once an hour (the `ci.yml` and `lean-verify.yml` schedules), and the platform jobs (Windows, `id-allocator`, and the macOS row of the link check) run only in the 03:17 UTC run; while GitHub delivers those schedules sparsely, an hourly `workflow_dispatch` run on `main` stands in (#1349). Lean Verify reads one file per target, `tools/lean/targets/<Name>.json`.
>
> **Issue numbers.** References written `legacy-N` are issue or pull request numbers from the tracker used before this repository was re-created on 2026-12-14. They do not resolve here and are kept only as labels.

This pilot tested generating Lean 4 definitions from pure Rust computations and proving their properties. It measured effort and guarantees to guide target selection for Lean verification. Concurrency and actor lifetimes remain verified with Quint and MBT.

## Summary of results

- Passing `Bits::ceiling_power_of_two` and `Bits::power_of_two_exponent` (`crates/actor/kernel/src/kernel/collections/frequency_sketch/bits.rs`) through Charon and Aeneas produced 49 lines of Lean with no hand-written external models.
- Proved 2 properties (`Proofs.lean`, 104 lines) using only Lean's 3 standard axioms (`propext`, `Classical.choice`, `Quot.sound`).
- Pilot CI took about 6 minutes per run. Extraction and translation of `Bits` with Charon and Aeneas finished in under 10 seconds; downloading and building Lean libraries accounted for most of the remaining time.
- Rewriting a Rust expression into an equivalent form triggered the regeneration diff check. Updating the proof took around 10 lines on both edits.
- Replaced the 7 `axiom` entries remaining after `round_up` extraction (including `Duration`) with hand-written models and proved its properties.

## Pilot candidates

Searched the kernel for computations free of allocation, concurrency, and external state, identifying 5 candidates:

| # | Function | Candidate invariants | Past bugs and issues | Existing tests (no `proptest`; randomized property tests use a custom `SplitMix64`) | Tooling outlook |
|---|---|---|---|---|---|
| 1 | `Bits::ceiling_power_of_two`, `power_of_two_exponent` | For `1 ≤ v ≤ 2^30`, result is a power of two with `v ≤ r < 2v`. `power_of_two_exponent` never panics from overflow for any input | Ported in legacy-177. Behavior for capacity `<= 0` decided after legacy-205 | 4 tests in `bits_test.rs`, including `bits_follow_their_definitions` checking 11 boundary values and 20,000 fixed-seed `SplitMix64` inputs against the specification, plus full-sketch MBT (`frequency_sketch_mbt_test.rs`) | **Succeeded in practice.** All used operations (`wrapping_sub`, `leading_zeros`, `wrapping_shl`, `as`) exist in Aeneas's standard model |
| 2 | `round_up`, `wheel_deadline_for_ticks`, `fixed_rate_next_deadline` | Split per function. `round_up`: returns `delay` if `delay` or `tick` is 0; otherwise a multiple of `tick` with `delay ≤ r < delay + tick`, or `Duration::MAX` on overflow. `wheel_deadline_for_ticks`: returns `at` if `ticks` or `tick` is 0; otherwise a tick boundary from origin, or `None` on overflow. `fixed_rate_next_deadline`: if `delay < tick`, adds positive delay to `now` (not necessarily a tick multiple); if `delay ≥ tick`, aligns to a tick boundary when remaining delay (`delay - drift` clamped to at least 1ns) is at least 1 tick, otherwise `now`; returns `None` on arithmetic or deadline overflow | legacy-777 (align receive timeouts and FSM timer deadlines to ticks; legacy-526, legacy-587, legacy-588) | 4 tests in `round_up_test.rs` (fixed input table, no randomized tests). Tick-related MBT exists in `fsm_timing.qnt` and `executor_timer_deadline.qnt`, though direct coverage of the `round_up` formula was not verified (judged by grepping `tick`) | Extraction succeeded. 7 items remain as `axiom`: `Duration` type, `MAX`, `new`, `is_zero`, `as_nanos`, `u128::saturating_mul`, and `u64::try_from(u128)` |
| 3 | `TokenBucket::offer` | For all inputs, `0 ≤ available_tokens ≤ capacity` (protected where `saturating_add` diverges from upstream) | Ported in legacy-188 | `token_bucket.qnt`, `token_bucket_mbt_test.rs`, and `token_bucket_value_test.rs` (whose `the_state_stays_within_the_invariants_for_random_offers` checks invariants across 64 seeds of random `offer` calls) | Extracted `&mut self` and the `Clock` trait. `Duration` and `Duration::as_nanos` remained as `axiom` |
| 4 | `CounterMatrix::locate`, mask calculation in `new` | `column < row_width`, `slot + bits ≤ 64` | legacy-177 (fix avoiding row creation at depth 0, `76d8d22`) | `fast_frequency_sketch_test.rs` and the sketch MBT above | Not tried. The struct owns a `Vec`, so extraction must start at `locate` alone |
| 5 | `WheelState` index formula (`(future_tick as usize) & wheel_mask`) | If `wheel_size` is a power of two, index is below `wheel_size`; wrapping tick arithmetic | legacy-610, legacy-777, legacy-938 | `wheel_state_test.rs` | Not tried. Struct holds `Arc<TaskHolder>` and `VecDeque`, making extraction heavy unless the formula is factored into a pure function |

Excluded: `IdAllocator` uses a critical section and holds external state. `pattern::retry` is asynchronous and has no arithmetic.

## Rust features tested in the pilot

- `no_std` crates worked as-is. `charon cargo --preset=aeneas --start-from=<path>` translates only the entry item and items reachable from it. The crate as a whole (including `linkme`, `spin`, `portable-atomic`) only needs to compile on Charon's nightly. `--rustc-arg=--cap-lints=warn` prevents lints from failing extraction.
- Entry points must name individual functions. Passing only a struct path (`...::bits::Bits`) did not translate its methods (observed).
- Passing a minimal `lib` that loads just the target file via `#[path]` to `charon rustc` produced the same definitions (observed). That works as a fallback when a target has no dependencies on the rest of the crate.
- Integer overflow matches Rust semantics. Operators such as `+` and `-` become fallible functions (`Result`), requiring proofs to discharge no-overflow obligations. `wrapping_*` translates to infallible functions.
- Traits and generics: the Aeneas README states that instantiating generic types with mutable references (including `Self`) is unsupported. Other trait and generic features were not tested here. Standard-library types without models (such as `core::time::Duration`) became `axiom` (observed). Aeneas supports replacing them with hand-written models in `FunsExternal.lean` and `TypesExternal.lean`.
- `unsafe` and concurrency are unsupported (per README).
- Loops: per the tagged Aeneas README, `return` inside nested loops and `break`/`continue` to outer loops are unsupported. `-loops-to-rec` and `-loops-no-rec` control whether loops translate to recursive functions. Default translation and termination handling were not tested because the pilot targets contain no loops.

## Pilot results

The initial pilot generated Lean for the 3 `Bits` methods, tested regeneration diff checks and proofs, and ran extraction for `round_up`.

### Runs

| Run | Branch state | Result |
|---|---|---|
| [47472973721](https://github.com/fraktor-io/fraktor-rs/actions/runs/47472973721) | Same `bits.rs` as `main`, extraction through proof | Passed |
| [47473514909](https://github.com/fraktor-io/fraktor-rs/actions/runs/47473514909) | Right after rewriting an expression in `bits.rs` to an equivalent form | Failed diff check (as intended) |
| [47473711238](https://github.com/fraktor-io/fraktor-rs/actions/runs/47473711238) | Updated generated files and proof to match rewrite | Passed |
| [47474320762](https://github.com/fraktor-io/fraktor-rs/actions/runs/47474320762) | Restored `bits.rs` to `main` expression (branch tip `6137e56`) | Passed |

### Size

| Artifact | Size |
|---|---|
| Target Rust | 3 functions, 4 body lines total |
| Generated Lean (`Bits`) | 49 lines (3 definitions) |
| Generated Lean (`round_up`, reference) | 112 lines, 7 `axiom` items |
| Proof (`Proofs.lean`) | 104 lines (5 lemmas, 2 theorems) |
| Hand-written external models | None |

### Timing (run 47474320762)

| Step | Seconds |
|---|---|
| Fetch Aeneas and Charon | 6 |
| Install Charon toolchain | 20 |
| Charon (`Bits`) | 7 |
| Charon (`round_up`) | 4 |
| Aeneas (both combined) | 2 |
| Fetch Mathlib cache | 75 |
| `lake build` | 231 |
| Total job | 351 (5m 51s) |

Most of `lake build` went to compiling 229 modules of Aeneas's Lean library. Pilot CI did not pick up the prebuilt release archive; locally on macOS the archive was used and `lake build` finished in 5 seconds. The cause was not investigated.

### Guarantees obtained

`Proofs.lean` proves two theorems:

- `ceiling_spec`: for every `i32` `v` with `1 ≤ v ≤ 2^30`, `ceiling_power_of_two v` succeeds and returns `r`, where `r` is a power of two and `v ≤ r < 2v`. Existing `bits_test.rs` checks 11 boundary values and 20,000 generated inputs; this proof covers all `2^30` inputs in the range.
- `exponent_spec`: for every `i32` `v`, `power_of_two_exponent v` never fails from overflow and returns `32 - leading_zeros(v.wrapping_sub(1))` (even at `i32::MIN`, subtraction wraps and computes on the bit pattern). Because `32 - x as i32` panics on overflow in debug builds, this theorem proves absence of panics.

Remaining assumptions:

- Charon and Aeneas preserve Rust semantics during translation.
- Aeneas's standard models (such as defining `leading_zeros` via `Nat.log`) match Rust's implementation. The models include concrete `#guard` checks.
- MIR from Charon's nightly `rustc` has the same semantics as the repository's stable `rustc`. Extraction ran on the host (`x86_64` Linux) target.
- `is_power_of_two` and out-of-range inputs (`v ≤ 0`, `v > 2^30`) are not proved. Out-of-range behavior is documented in doc comments but unproved.

### Effort

- Tooling setup and workflow: took 2 CI runs before passing. Run 1 passed a struct path as entry point, translated no methods, and hit an Aeneas exception with `-print-unknown-externals` (likely an Aeneas bug). Run 2 failed the diff check because committed artifacts came from a temporary local extraction. Wall-clock time was not measured.
- Initial proof: took about 11 iterations with local `lake env lean` (wall-clock time not measured). Checked axioms (`#print axioms`) on the final proof at branch tip.

### Maintenance when Rust code changes

Measured on the branch by rewriting the shift-amount expression in `ceiling_power_of_two` into an equivalent form. Times are agent (Claude) working times from replacing generated artifacts to passing proof build, not human time.

| Round | Rust change | Generated diff | Proof update | Build attempts and time |
|---|---|---|---|---|
| 1 | `0_u32.wrapping_sub(leading_zeros)` to `32 - leading_zeros` | 1 line; `lift (wrapping_sub ...)` became fallible `32#u32 - leading_zeros` | +10 lines, -14 lines; added no-overflow obligation | 3 attempts, ~1 min |
| 2 | Revert to `main` expression | 1 line | +9 lines, -1 line | 4 attempts, ~1 min |

In round 1, shifting the property into a helper lemma (`shift_nat`) decoupled from the Rust expression syntax made round 2 require only a few glue lines. Keeping proofs decoupled from Rust expression shape lowers maintenance cost.

The regeneration diff check caught both Rust changes, so CI alerts maintainers without manual tracking.

Generated files embed Rust line numbers (`Source: ... lines 50:2-53:3`), so adding comments that shift line numbers also produces a diff.

## Alternative: hand-written Lean model with correspondence tests

Write a model of the function by hand in Lean without Charon or Aeneas, prove properties on the model, and check Rust correspondence by comparing outputs on identical inputs (for example, Rust unit tests reading an input/output table generated by Lean).

- Pros: no nightly `rustc` or Charon required. Types without Aeneas models (such as `Duration`) can be modeled freely in Lean. CI only builds Lean.
- Cons: correspondence between Rust and the model is verified only on tested inputs. Changing Rust without updating the model leaves stale proofs passing. Both the model and Rust code must be maintained.

## Metrics for deciding whether to expand

Record the following for every newly added target:

| Metric | How to record |
|---|---|
| External model size | Count of generated `axiom` items and Lean lines written to replace them |
| Proof size | Lines of proof alongside lines of target Rust |
| CI time | Runtime of each workflow step |
| Guarantees obtained | Input domain covered by theorems vs. number of inputs checked by existing tests |
| Maintenance effort | Number of PRs with generated-definition diffs and lines of proof updated |
| Findings | Bugs or doc-comment/implementation mismatches found while proving |

## `round_up` pilot

Tested `round_up` (14 body lines) on the same branch using both approaches:

- **Aeneas approach:** replace the 7 `axiom` items in Charon/Aeneas output with hand-written models and prove the properties.
- **Hand-written model approach:** model `round_up` over natural numbers in Lean, prove the properties, and run a binary under `tools/lean/correspondence/` that calls Rust `round_up` on Lean-generated inputs and compares outputs against Lean expectations.

Final run: [47484639670](https://github.com/fraktor-io/fraktor-rs/actions/runs/47484639670) (branch tip [0489fa5](https://github.com/fraktor-io/fraktor-rs/tree/0489fa506563b4637f432cff8e439a47dae0df28), 6m 28s). `crates/` on the branch was restored to match `main`.

### Replaced models

Running Aeneas with `-split-files` emits unmodeled items as `axiom` entries in `TypesExternal_Template.lean` and `FunsExternal_Template.lean`. Replaced them with hand-written `TypesExternal.lean` (10 lines) and `FunsExternal.lean` (42 lines), based on Rust's documented behavior:

| Axiom | Model |
|---|---|
| `core::time::Duration` | Struct with seconds (`u64`) and sub-second nanoseconds (`u32`, `< 10^9`) |
| `Duration::is_zero`, `Duration::as_nanos` | Computed from seconds and nanoseconds; `as_nanos` proves the result fits in `u128` |
| `Duration::new` | Carries nanoseconds `>= 10^9` into seconds; panics (`fail`) if seconds overflow |
| `Duration::MAX` | `u64::MAX` seconds and `999,999,999` nanoseconds |
| `u128::saturating_mul` | `min(u128::MAX, x * y)` |
| `u64::try_from(u128)` | Reuses Aeneas's existing `core.num.tryFromUScalar` |

`div_ceil` and `u128` division, remainder, and casts were already in Aeneas's standard model.

### Proved properties

`round_up_spec` in `RoundUp/Proofs.lean` (73 lines, 2 lemmas and 1 theorem) proves the following for every `Duration` pair `(delay, tick)`:

- `round_up` never panics.
- If `delay` or `tick` is 0, it returns `delay` unchanged.
- If both are non-zero and `q = ⌈delay / tick⌉ * tick` fits in `Duration`, it returns `q`, which is a multiple of `tick` satisfying `delay ≤ r < delay + tick`.
- If `q` does not fit in `Duration`, it returns `Duration::MAX`.

Uses only the 3 standard axioms. In addition to the `Bits` assumptions, this assumes the `Duration` and `saturating_mul` models above match Rust's standard library.

### Comparison of the two approaches

Compared using the expansion metrics above:

| Metric | Aeneas approach | Hand-written model approach |
|---|---|---|
| External model size | 7 `axiom` items; 52 lines to replace (`TypesExternal` 10, `FunsExternal` 42) | None; model represents `Duration` as natural-number nanoseconds |
| Proof size | 73 lines (14 lines of Rust, 84 lines of generated Lean: `Funs` 60, `Types` 24) | 47 lines for model, 2 properties, and input table generation; 32 lines for Rust comparison binary |
| CI time | Charon 3-4 s, Aeneas <1 s; proof build included in combined `lake build` with `Bits` (166-254 s, mostly rebuilding Aeneas library) | 11 s total for Lean build (no Mathlib or Aeneas, 5 jobs), table generation, Rust build, and comparison |
| Guarantees obtained | Proved for all `Duration` pairs against definitions generated from Rust | Proved for all inputs on the model; Rust parity checked on 2,099 inputs (boundaries + fixed-seed PRNG) |
| Maintenance effort (equivalent rewrite) | Rewrote `saturating_mul` to `checked_mul(...).unwrap_or(u128::MAX)`. Generated diff: +3/-1 lines; dropped `saturating_mul` model (6 lines); proof +12/-3 lines; ~1 min (agent time). Restored from history in ~40 s | No changes needed; correspondence test passed as-is (run [47481445960](https://github.com/fraktor-io/fraktor-rs/actions/runs/47481445960)) |
| Findings (injected defect) | Replacing `div_ceil` with truncating `/` failed the proof on regenerated Lean in 3 places (run [47483960176](https://github.com/fraktor-io/fraktor-rs/actions/runs/47483960176)) | Same defect caused 1,979 mismatches out of 2,099 inputs (same run) |
| Initial effort | ~12 local iterations on models and proofs (wall-clock time not measured) | Model and proof passed on the first try (~1 min); table hit 1 failure from inputs exceeding `Duration` range, then narrowed |

No production bugs were found during the pilot. The single failure in the hand-written model approach came from table inputs exceeding `Duration`'s range (about `1.8 × 10^28` nanoseconds) and overflowing conversion on the Rust side, a defect in the comparison harness.

### Workflow adjustment

During the `round_up` pilot, the workflow was updated to check proofs directly against freshly regenerated Lean and downgrade diffs against committed generated files from errors to warnings. Comment edits that only shift line numbers no longer break CI; CI fails only when definition changes break proofs. The injected-defect run confirmed this behavior.

## Choosing between Aeneas and hand-written models

Pure integer calculations without standard-library types (like `Bits`) get full-domain guarantees with Aeneas and zero model overhead. Calculations centered on standard-library types require modeling effort in Aeneas (52 lines for `round_up`), while proving properties directly on definitions generated from Rust across all inputs.

Correspondence tests confirm that `RoundUpModel.lean` and Rust `round_up` return the same outputs on tested inputs. Applying the Aeneas proof to Rust separately requires checking that the `Duration` model in `CoreTime.lean` matches Rust's standard library.

## Production CI

On PRs, Lean Verify selects targets from `tools/lean/targets/<Name>.json` (one file per target) based on changed files. Manual runs and the hourly schedule on `main` verify all targets. On PRs, the required `main` check `Lean Verify Gate` evaluates the result. [.github/workflows/lean-verify.yml](../../.github/workflows/lean-verify.yml)

CI checks proofs against Lean regenerated by Charon and Aeneas and reports diffs against committed generated files as warnings. When `RoundUp` or `RoundUpModel` is selected, CI also checks correspondence between the hand-written model and Rust.

### Updating Aeneas

PRs from forks run on `x86_64` (`amd64`) GitHub-hosted runners and fetch archives from the public GHCR package [`ghcr.io/fraktor-io/aeneas-mirror`](https://github.com/orgs/fraktor-io/packages/container/package/aeneas-mirror). ARM64 (`aarch64`, `arm64`) Spark runners fetch from upstream `AeneasVerif/aeneas` releases when archives are needed.

| Linux architecture | Release filename | SHA-256 variable |
|---|---|---|
| `x86_64` | `aeneas-linux-x86_64.tar.gz` | `AENEAS_SHA256` |
| `x86_64` | `lean-build-aeneas-x86_64-unknown-linux-gnu.tar.gz` | `AENEAS_LEAN_BUILD_SHA256` |
| ARM64 | `aeneas-linux-aarch64.tar.gz` | `AENEAS_SHA256_ARM64` |
| ARM64 | `lean-build-aeneas-aarch64-unknown-linux-gnu.tar.gz` | `AENEAS_LEAN_BUILD_SHA256_ARM64` |

1. Pick the upstream tag and download the 4 files in the table. Compute each file's SHA-256 with `sha256sum` (`shasum -a 256` on macOS) and verify against the upstream release digests. [Aeneas releases](https://github.com/AeneasVerif/aeneas/releases)
2. Push the two `x86_64` files, unmodified, as the layers of one OCI image manifest to `ghcr.io/fraktor-io/aeneas-mirror:<upstream-tag>`. Set each layer's `org.opencontainers.image.title` annotation to the upstream filename. Confirm that each layer digest equals the upstream SHA-256, that the package is public, and note the manifest digest.
3. Update `AENEAS_RELEASE_TAG`, the 4 SHA-256 variables, and `AENEAS_GHCR_MANIFEST_DIGEST` in `.github/workflows/lean-verify.yml`. `lean-clean-check.yml` reads the same values. CI fetches the manifest by this digest, never by tag.
4. Use the Charon binary bundled inside `aeneas-linux-*.tar.gz`. Install `rustc-dev`, `rust-src`, and `llvm-tools` for the Rust nightly pinned by the archive's `rust-toolchain`. If Aeneas changes its required Lean or Mathlib version, update `tools/lean/lean-toolchain` and `tools/lean/lake-manifest.json` to match.
5. Run Lean Verify with the updated settings and confirm proofs pass against regenerated Lean.

[`scripts/fetch_aeneas_release.py`](../../scripts/fetch_aeneas_release.py) validates the SHA-256 of both archives for the target architecture before extracting. On `x86_64` it first validates the manifest digest and the two layer digests in the manifest. Cache keys include the architecture and `AENEAS_RELEASE_TAG`. Archive cache keys include the two matching SHA-256 hashes; Lean dependency and build cache keys include hashes of `lean-toolchain` and `lake-manifest.json`.

When the Spark image already contains matching binaries and dependencies and its Aeneas tag and Lean toolchain match configuration, CI reuses that image. When the tag or toolchain changes, CI falls back to archives until an updated image is ready.

For local verification, place the host-appropriate Aeneas installation under `tools/lean/.aeneas`. Run Charon, Aeneas, and Lake through `tools/lean/scripts/build.sh`. Running `bash tools/lean/scripts/build.sh lake build` from the repository root builds the proofs. [Local Compute-Resource Protection for Lean](../guides/lean-aeneas.md#6-local-compute-resource-protection)

## `TokenBucket::offer` pilot

Added `TokenBucket::offer` (45 body lines) to Lean Verify, proved theorems matching the invariants of `token_bucket.qnt`, and compared the guarantees with MBT.

### What Aeneas handled

- **`&mut self`.** Aeneas translated `offer` into a pure function taking `self` and returning a pair of the return value and updated `self` (`offer : Clock C → TokenBucket C → I64 → Result (I64 × TokenBucket C)`), with no manual additions. Since #50, the negative-cost `assert!` is extracted as `massert (cost >= 0#i64)`.
- **`Clock` trait (supertraits `Send + Sync`).** Translated to a struct `Clock C` carrying `monotonic`, passed explicitly to `offer`. `Send` and `Sync` disappeared and `C` became a type parameter, so proofs hold for any `Clock C` implementation.
- **External models.** Only 2 `axiom` items remained (`Duration` and `Duration::as_nanos`). Factored the `round_up` model into `CoreTime.lean` and shared it between both targets, writing zero new models.

### Proved properties

`TokenBucket/Proofs.lean` (359 lines) proves 4 theorems using only the 3 standard axioms:

| Theorem | Statement | Mapping to `token_bucket.qnt` |
|---|---|---|
| `offer_negative` | If `cost < 0`, `offer` fails with `assertionFailure` (the Rust panic, #50) before reading the clock | Outside spec (covered by Rust unit tests) |
| `offer_keeps_state` | When `0 < period`, `0 ≤ available ≤ capacity`, and `0 ≤ cost`, for any clock value (even if time deltas wrap `i64`), `offer` never panics and preserves `0 ≤ available ≤ capacity` as well as `capacity` and `period` | `availableWithinCapacity` |
| `offer_step` | Without wraparound (caller does not offer before `last_update`, and elapsed time, `2 * period`, `cost * period`, and `now + cost * period` fit in `i64`), `offer` matches `offerWith("none", cost)` exactly. With elapsed time `e` and post-arrival tokens `A = min(available + e / period, capacity)`: if `cost ≤ A`, delay is 0, `available = A - cost`, `last_update = last_update + (e / period) * period`; otherwise delay is `(cost - A) * period - e % period`, `available = 0`, `last_update = last_update + (e / period + cost - A) * period` | `offerWith("none", cost)` |
| `offer_qnt_invariants` | Derives all 4 invariants from `offer_step` with `lastRemaining = cost - A` | `availableWithinCapacity`, `lastUpdateOnGrid`, `delayNonNegative`, `delayIsEarliest` |

`offer_keeps_state` proves invariant preservation across one `offer`. Because the post-`init` state (`available = capacity`) satisfies the preconditions, the invariant holds across any number of `offer` calls.

The first version stated `lastUpdateOnGrid` with wraparound as moving by an integer multiple of `period` modulo `2^64`. Review pointed out that when `period` is odd, every pair of values satisfies that congruence, making it vacuous. `delayIsEarliest` was also weak because it existentially quantified the remaining count `r`. The revised proof proves the exact `offer` transition equation in the non-wrapping range and ties `lastRemaining` to the actual remainder. Only `availableWithinCapacity` and panic freedom are stated across wraparound.

### Comparison with MBT

| Metric | Lean (Aeneas approach) | MBT (`token_bucket.qnt` and `token_bucket_mbt_test.rs`) |
|---|---|---|
| Input domain | All `i64` values for `capacity`, `period`, `cost`, state, and clock; delay properties restricted to non-wrapping range | `Capacity = 5`, `Period = 3`, 3 start times, `cost` in 0..12, time advances in 0..20 |
| Time wraparound | `availableWithinCapacity` and panic freedom proved with wraparound; transition equation and other 3 invariants limited to non-wrapping range | Spec models time as unbounded integers and omits wraparound (covered by Rust unit tests) |
| Call sequences | Proved for one `offer`; extends to sequences by induction | Generates sequences of `init`, time advances, and `offer`, replaying on Rust |
| Negative controls | Shown by proof failure (as verified on `round_up`) | Rust replay rejects broken spec variants (`naive`, `extra`, `nocap`) |
| Findings | None | None |

Lean covers single-`offer` arithmetic across the full input domain. MBT covers call sequences and integration through a real clock. Four properties overlap (`availableWithinCapacity`, `lastUpdateOnGrid`, `delayNonNegative`, `delayIsEarliest`), and Lean proves them over a much wider domain than MBT. Keep both rather than replacing MBT with Lean.

### Size and effort

| Artifact | Size |
|---|---|
| Generated Lean | `Funs` 100 lines, `Types` 57 lines |
| New models written | None (shared 37-line `CoreTime.lean` with `round_up`) |
| Proof | 359 lines: 5 lemmas (`saturating_add` value, bounded `bmod`, quotient bounds, two second-half `offer` lemmas) and 4 theorems |
| Effort | Initial version took ~15 local `lake env lean` iterations (~6 min); review rewrite took ~2 min (agent time) |
| CI time | 2m 23s combined for `Bits`, `round_up`, and `TokenBucket` (run [47494996540](https://github.com/fraktor-io/fraktor-rs/actions/runs/47494996540), warm cache); initial cold-cache run took 5m 40s (legacy-1199, run [47490560066](https://github.com/fraktor-io/fraktor-rs/actions/runs/47490560066)) |

Because Aeneas lacked a value lemma for `saturating_add`, wrote `sat_add_val`.

Refs legacy-1148
