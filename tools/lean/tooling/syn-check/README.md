# Prototype Lean 4 proof for syn-check decisions (#1591)

English | [日本語](README.ja.md)

For `lock-callback` case (a) (an assignment while a guard is live is a violation if its target field holds `dyn` or a closure), we separated the rule data from a small decision engine and proved in Lean 4 that the engine misses no dangerous form and rejects no fixed form. This check is not a required CI gate.

## Layout

| Path | Contents |
|---|---|
| `tools/syn-check/judge/src/replaced_drop.rs` | Rule data `LOCK_CALLBACK` (a `Rule` value) and the decision engine `judge` that reads it. Also defines the small syntax (`Assign`, `Place`, `Step`, `TyNode`, `Binding`, `Context`). Zero dependencies. Written using only `while`, indexing, and `match` |
| `tools/syn-check/src/rules/lock_callback/lowering.rs` | Lowering from `syn` AST to the small syntax. Outside the engine and not formally proved (verified with existing tests and fixtures) |
| `SynCheck/Judge.lean` | Unedited Aeneas output. Regenerate with `extract.sh` |
| `SynCheck/Model.lean` | List-function specification of what each engine function computes |
| `SynCheck/Refine.lean` | Proof that the extracted engine computes `Model` for any rule data (`judge_spec`). Loops are translated into recursive functions with `-loops-to-rec` and proved by recursion on the remaining length. Follows Aeneas tips-and-tricks by avoiding `omega`, `simp_all`, and unfolding `Aeneas.Std` definitions (only `Vec.deref` is unfolded inside `deref_val` because no lemma exists) |
| `SynCheck/Spec.lean` | Rule semantics: dangerous forms `Dangerous` and fixed forms `Fixed`. Written without referencing rule data or engine loops |
| `SynCheck/Properties.lean` | Proofs that with `LOCK_CALLBACK`, every reported form is dangerous, every dangerous form is reported, and no fixed form is reported |
| `Axioms.lean` | Prints the axioms used by theorems |
| `mutants.py` | Breaks one place at a time in the engine or rule data to confirm that the proofs fail |

## Theorems

Stated in terms of `Spec.lean`, `Dangerous cx a f` holds when assignment `a` occurs while a guard is live (`live`), some declaration of field `f` contains `dyn`, a type parameter bounded by a closure trait (a function or `impl` type parameter, or a type parameter of the struct declaring the field, #1606), or a closure bound, and `f` is either a field name on the assignment target path or a field traversed by the guard binding written through the target (the innermost `let` of the same name that holds a guard, a value borrowed from a guard, or a `with` closure parameter). Any step from the binding other than `-` and `!` is allowed (including method calls and `?`, #1607).

- `engine_reports_only_dangerous`: if the engine returns field `f`, then `Dangerous cx a f` holds (no false positives).
- `engine_misses_nothing`: if `Dangerous cx a f` holds, the engine returns some field (no false negatives).
- `engine_passes_fixed`: for any fixed form, the engine returns nothing. The four fixed forms are: an assignment moved outside the guard (`live = false`), rebinding the guard binding itself (`slot = other.lock()`), a target whose fields hold no external code, and a target rooted at a binding that holds no guard. The `replace`, `take`, and `get_or_insert` patterns recommended in notes are method calls rather than assignments, so they do not reach the engine. That belongs to lowering and is covered by fixture `dropped_under_guard.rs` (lines 51, 105, and 111).
- All three theorems use `⦃ ⦄`, which also proves termination and total execution (no out-of-bounds indexing, overflow, or non-terminating loops).

The proofs use only `propext`, `Classical.choice`, and `Quot.sound`. There is no `sorry` and no `native_decide`.

## Mutated engine

`python3 mutants.py` re-extracts each of the 14 mutations below and runs `lake build`. All 14 mutations fail the proofs. The unmodified control passes.

| Name | Mutation | Failure location |
|---|---|---|
| `live-inverted` | Invert the guard-liveness condition | `Refine` |
| `data-not-only-live` | Data: also report assignments outside guards | `Properties` |
| `data-no-trait-objects` | Data: do not treat `dyn` as external code | `Properties` |
| `data-no-fnonce` | Data: remove `FnOnce` from closure traits | `Properties` |
| `data-no-guard-fields` | Data: ignore fields traversed by bound guards | `Properties` |
| `data-value-as-guard` | Data: treat a plain value as a guard instead of a `with` parameter | `Properties` |
| `rebind-reported` | Treat assignment to the binding itself as a write | `Refine` |
| `no-method-call` | Do not treat a place reached through a method call as a write to the binding (pre-#1607) | `Refine` |
| `negation-as-place` | Treat expressions through `-` or `!` as writes to the binding | `Refine` |
| `first-field-only` | Inspect only the first field of the target | `Refine` |
| `data-no-owner` | Data: do not look up `self` fields by owner struct | `Properties` |
| `owner-ignored` | Drop owner comparison | `Refine` |
| `generic-name-ignored` | Do not compare type parameter names | `Refine` |
| `own-generics-ignored` | Ignore type parameters of the struct declaring the field (pre-#1606) | `Refine` |

Breaking the engine code fails in `Refine` (the engine computes `Model`). Breaking the rule data fails in `Properties` (the data matches the semantics).

## Running

This target is the `SynCheck` library in the `tools/lean` Lake project (`"src_dir": "tooling/syn-check"` in `tools/lean/targets/SynCheck.json`) and shares the Aeneas release and Mathlib with the other proofs. CI runs `.github/workflows/lean-verify.yml`, which re-extracts `judge`, compares it against `SynCheck/Judge.lean`, and verifies the proofs against the re-extracted output. Locally, symlink the Aeneas release and prebuilt Mathlib from `tools/lean` to avoid rebuilding Mathlib (use the same Aeneas release as CI, `nightly-2026.12.04-bdd300b`).

```sh
cd tools/lean
ln -sfn <path to unpacked Aeneas release> .aeneas
mkdir -p .lake && ln -sfn <path to packages containing prebuilt Mathlib> .lake/packages
```

Recreating the link without `-n` while `.aeneas` is already a symlink creates a symlink inside the target directory and can overwrite the extracted Aeneas executables; the same applies to `.lake/packages`. In a shared location, keep the target read-only, and also use a location that is not writable.

Run Lean through `tools/lean/scripts/build.sh` (#1697, #632). This script acquires one machine-wide lock on macOS (`$HOME/.cache/lean/lean.lock`) and waits if another Lean run holds it. At most one Lean process runs at a time per Mac, with `LEAN_NUM_THREADS` defaulting to 4. Locally, run only Charon and Aeneas extraction regeneration. Draft PR CI runs proof verification (`lake build` and axiom checks). Run `mutants.py` only when you want to verify the negative controls.

Starting `lake serve` through `build.sh` holds the lock until the language server exits, making other Lean runs wait. If that interferes with editor use, evaluate any needed exception at that time. See the [#1724 ruling](https://github.com/fraktor-io/fraktor-rs/issues/1724#issuecomment-7608115795).

When building only dependency packages, also use the standard entry point from the repository root, such as `tools/lean/scripts/build.sh lake build +Aeneas`, so dependency builds run inside the lock.

Locally, run only the following regeneration commands.

```sh
scripts/build.sh run bash tooling/syn-check/extract.sh                        # Extract judge to Lean (tooling/syn-check/.extract/Judge.lean)
cp tooling/syn-check/.extract/Judge.lean tooling/syn-check/SynCheck/Judge.lean        # Only when re-extracted
```

PR CI (`lean-verify.yml`) runs proof and axiom checks once the PR is Ready. The next block is for reference only; do not run it locally.

```sh
scripts/build.sh lake build SynCheck                                  # Verify proofs
scripts/build.sh lake lean tooling/syn-check/Axioms.lean                      # Check used axioms
```

Run `mutants.py` only when you want to confirm that mutated engines fail (`scripts/build.sh run python3 tooling/syn-check/mutants.py`). Even when invoked directly, `extract.sh` and `mutants.py` acquire the lock through `build.sh`.

## Result equivalence

We ran `--rules lock-callback` across all crates in `crates/` and `tests/ui/synthetic/lock-callback` with both the engine-backed `syn-check` and `syn-check` on `main` (`b5cb43c87`), and compared the output. Both produced 46 `lock-callback` violations (44 in fixtures and 2 in crates), with zero diff once timing lines are excluded. Nine of those are case (a) violations (7 in fixtures, plus `coordinated_shutdown_value.rs:291` and `termination_watcher.rs:80`). All `cargo test` cases in `tools/syn-check` pass.

The fixes in #1606 and #1607 change the results. Running the updated `syn-check` on `crates/` reported 2 `lock-callback` violations where `main` (`dddd5a6b3`) had reported 0 (`outcome` in `coordinated_shutdown_future.rs` and `on_settle` in `ask_protocol.rs`, both having `dyn` behind type aliases `RunOutcome` and `AskSettle`). In the same PR, we updated `outcome` with `get_or_insert` and `on_settle` with `replace` so both drop outside the guard, returning the count to 0. Fixture violations increased from 46 to 65 (10 in `type_holes.rs`, 4 in `written_through_method.rs`, and 5 in `clone_holes.rs`; #1848 `Clone` handling and #1849 borrowed bindings live in lowering and scanning and did not change the engine or proofs).

## Rule gaps found during proof

"No false negatives" is stated relative to `Dangerous` in `Spec.lean`. `Dangerous` mirrors the scope inspected by the original code in four places: checking bounds on function and `impl` type parameters, inspecting only named fields, using the five `PlaceStep` variants for writes to guards, and looking up fields by name alone. The gaps below were found while writing `Spec.lean` for those four places rather than from a failing proof. On the sample `holes/lib.rs.txt`, both `main` (`b5cb43c87`) `syn-check` and the engine-backed `syn-check` reported only lines 12 and 82.

| Gap | Sample line | Current status |
|---|---|---|
| Ignores struct type parameter bounds and searches only function and `impl` type parameter names. Writing `struct Renamed<F: Fn()>` with `impl<G: Fn()>` fails to recognize field type `F` as a closure | 24 | Fixed in #1606. Added struct type parameters to `FieldDecl` and extended `ForeignNode` in `Spec.lean` (in proof scope) |
| Unnamed fields (`self.0`) have no name, so their field type cannot be looked up | 33 | Fixed in #1606. Lowering maps `self.0` to owned field `0` (in lowering, outside proof scope) |
| Does not look through type aliases (`type SharedSink = Arc<dyn EventSink>`) | 46 | Fixed in #1606. Lowering collects aliased types in the same file (in lowering, outside proof scope) |
| Does not treat type parameters bounded by a trait with a closure supertrait (`trait Callback: Fn()`) as closures | 59 | Fixed in #1606. Lowering follows supertraits in the same file (in lowering, outside proof scope) |
| Writing to a bound guard through a method call (`*slot.as_mut().unwrap() = s`) misses the fields traversed by the guard | 71 | Fixed in #1607. Extended `PlaceStep` to all steps except `-` and `!`, and updated the engine and proofs (in proof scope) |
| Looking up fields by name alone also reports a field of the same name on another struct (`sink: Mutex<u32>`) | 82 | False positive. Fixed in #1608 (look up `self` fields on the `impl` target struct) |

Rows 1 to 4 and row 6 stem from missing information in the small syntax (struct type parameters, unnamed fields, alias targets, supertraits, and field owners). Because struct type parameters are a property of the declaration, they were added to the small syntax. Unnamed fields, type aliases, and supertraits are resolved in lowering from same-file declarations (resolving aliases and supertraits inside the engine would require proving termination of traversal recursion). After the fixes, `syn-check` reports lines 12, 24, 33, 46, 59, and 71 on the sample and does not report line 82. Row 5 concerns the engine's `written_binding` and the definition of `PlaceStep` in `Spec.lean`, so the rule semantics (`PlaceStep`), model (`placeStep`), and engine were extended in the same PR.

Whether a guard is live (`live`) is computed by `scan.rs` outside the engine and passed in. That part is not proved.
