# Formal Verification Guide with Lean 4 and Aeneas

English | [日本語](lean-aeneas.ja.md)

This guide defines the scope, theorem conventions, proof style, time budgets, and execution procedures for writing Lean 4 proofs with Charon and Aeneas in `fraktor-rs`.
For toolchain versions, pilot results, and CI setup, see [docs/design/lean-pilot.md](../design/lean-pilot.md).

## 1. Role and Scope

- Place Lean 4 proofs under `tools/lean/product/` (Rust in `crates/`), `tools/lean/examples/` (Rust in `examples/`), or `tools/lean/tooling/` (every other tool). PRs modifying target Rust files or proofs are verified by `Lean Verify Gate`. Register each new target by adding a single file `tools/lean/targets/<Name>.json`; the filename becomes both the target name and the `lean_lib` name. See the [Lean Verify Workflow](../../.github/workflows/lean-verify.yml).
  - Required fields: `rust_paths` (Rust paths whose changes trigger re-extraction and proof checking), `lean_paths` (proof paths), `axioms_file` (path relative to `tools/lean`, or `null` if none), `extract` (Charon/Aeneas arguments and generated outputs, or `null` for hand-written targets), and `depends_on` (other imported targets). Specify `src_dir` (`lean_lib` `srcDir`, the directory of the proof below `tools/lean`), `group` (`product`, `tooling`, or `examples`; required when `rust_paths` is empty, rejected otherwise), and `"default_target": false` (exclude from bare `lake build`) only when needed. `xtask lean-layout` checks `src_dir` and `group` (#2224).
  - Because Lake reuses its cached configuration until `lakefile.lean` changes, `tools/lean/scripts/build.sh` invokes `lake -R` to rebuild configuration only when target files change. `scripts/check_lean_targets.py` rejects inline `lean_lib` declarations in `lakefile.lean` and the deprecated `tools/lean/targets.json`.
  - Source: Owner decision (2026-12-07), #2426, `scripts/lean_verify_ci.py`, `tools/lean/lakefile.lean`.
- For bug fixes, new features, and improvements, include Lean 4 proofs for pure decision logic, value objects, and state-transition rules in the same PR alongside Quint and the corresponding MBT and negative controls. Deferring an in-scope proof to a follow-up issue does not count as complete. Never leave `sorry` or `admit`.
- Extract decision logic embedded in locks or procedural code into domain crates (`crates/*-domain`, such as `fraktor-actor-domain`, `fraktor-actor-typed-domain`, `fraktor-stream-domain`, and `fraktor-remote-domain`). When adding or moving a domain object in any `crates/*-domain` crate, list its exact implementation path in `rust_paths` and include the corresponding theorems in the same PR. See [Domain Implementation and Proof Coverage Check](../../scripts/check_domain_lean_coverage.py).
- Register no new target whose Rust source (`rust_paths`, `extract.crate_dir`, or the package in `extract.cargo_args`) is in `crates/*/kernel`. Move the pure type or decision to `crates/<group>/domain` and prove it there. `scripts/check_lean_kernel_targets.py` compares the targets with `scripts/lean-kernel-targets-baseline.json`, which lists the exceptions with their reasons and the targets that #3844 still has to move.
- Aeneas translates `&mut` into backward functions. Safe Rust with mutable state (`&mut self`) and non-nested loops is also in scope for proofs.

### Changes Exempt from Lean Verification

Only the following four categories are exempt. State `Lean exempt: <reason>` (or the legacy marker) in the PR body together with the `file:line` location and the Quint, MBT, or tests verifying it instead:

1. Interior mutability, locks, threads, concurrency, and scheduler driving. Selection rules and state-transition decisions computable outside locks must still be extracted and proved.
2. I/O, FFI, and external-environment adaptors (sockets, stdio, and `no_std` runtime environment differences).
3. Changes limited to CI workflows, Python or shell scripts, documentation, or test harnesses. Pure decision logic in checkers (such as `tools/syn-check/judge` and `tools/ledger-domain`) must still be extracted and proved.
4. Pure delegation and type wiring that introduce no new decision logic.

Branching conditions, precedence, matching rules, numeric boundaries, and value-object invariants are in scope. If borrows that Aeneas cannot handle are mixed with decision logic, separate the borrowing code from the pure decision logic.

## 2. Source of Theorem Statements (Quint Is the Master)

- **Quint is the behavioral master**. Author new Lean theorem statements (`Spec.lean`) by translating invariants and actions (preconditions and postconditions) from a `.qnt` specification that has passed Quint Verify. Do not write theorem statements directly from upstream Pekko sources. (Pre-existing `Bits` and `RoundUp` theorems created before this rule were written from Rust function properties rather than Quint; see [docs/design/verification-chain.md](../design/verification-chain.md).)
- If no corresponding `.qnt` exists yet, add it first and pass Quint Verify. Record upstream `file:line` citations on the `.qnt` side.
- At the top of `Proofs.lean`, cite the source `.qnt` file path and the invariant and action names it translates.
  - Source: Owner (2026-12-07).
- While `&mut self` is the target style for value-object state transitions, an immutable `&self` style returning a new value (resulting from porting Scala directly) is acceptable. Never alter behavior just to change receiver shape for extraction or proof; optimize toward idiomatic Rust in a follow-up task after landing.
  - Source: Owner (2026-12-07).
- When adding invariants or actions to a spec registered in Quint Verify, or adding Lean theorems or lemmas, record the item names and their Lean correspondence in the commit message (`Lean #<issue>: <item>` when tracked by an issue, or `Lean exempt: <item> (<reason>)` when exempt), using the exact `.qnt` and `.lean` identifiers. See [Quint-to-Lean Coverage Table](../design/quint-lean-coverage.md).

## 3. Extraction

- Extract loops with `-loops-to-rec` (proof automation for the default fixpoint encoding is immature). Base proofs on `unfold` and `step`.
  - Source: Owner (2026-12-07), upstream [Aeneas tips-and-tricks.md](https://github.com/AeneasVerif/aeneas/blob/main/documentation/tips-and-tricks.md).

## 4. Proof Authoring Guidelines

Reference: [AeneasVerif/aeneas `documentation/tips-and-tricks.md`](https://github.com/AeneasVerif/aeneas/blob/main/documentation/tips-and-tricks.md) (read in full before starting). Key points:

1. Write an informal proof outline in comments before coding the proof.
2. Factor `if` and `match` blocks into small helper functions with fold theorems.
3. Avoid large `exact <..., fun x => by ...>` terms. Split goals with `refine <..., ?_, ?_>` or `apply`, and prove each branch with `·`.
4. When a function starts with `match` or `if`, call `split` before `step` (otherwise `step` applies the theorem being proved to itself and triggers a termination error).
5. Because `Nat` subtraction truncates at 0, either lift subtraction to `Int`, add a precondition `(h : a ≥ b)`, or rewrite it as `z + y = x`.
6. Avoid `simp_all`, which can discard needed hypotheses; use `simp [h1, h2]` or `simp [*]`.
7. Prefer `agrind` over `grind`. If `agrind` fails, try `simp [*]; agrind`.
8. **Do not use `omega`** (it does not handle machine integers, `U32.max`, or list lengths). Use `scalar_tac` and `agrind`.
9. Avoid large `simp only [...]` lists referencing generated model names (they break on re-extraction). Use `simp [*]`, `agrind`, and focused rewrites, and remove unused `simp` arguments.
10. Never `unfold` `Aeneas.Std` definitions (`Slice`, `Array`, `UScalar`, `core.*`, etc.). Wanting to `unfold` signals a missing lemma; grep for an existing lemma and add one if missing.
11. Write dependent postconditions as `∃ (_ : a), b` rather than `a ∧ b` when `b` depends on `a`.
12. Use `step*?` to inspect the expanded proof, add local `agrind` lemmas, and re-run `step*` to keep proofs concise.

- Source: Owner (2026-12-07), Aeneas `tips-and-tricks.md`.

### Controlled Unfolding ("Opaque by Default")

As the repository scales across 100+ Lean targets, letting `simp` or `agrind` implicitly unfold complex `Spec.lean` abstractions or generated Aeneas terms causes brittle proofs that break on re-extraction and inflates heartbeat usage. Treat helper definitions and specification abstractions as **opaque by default**:

- **Mark non-trivial helpers `@[irreducible]` or keep them off `@[simp]`**: When defining multi-step specification predicates, key projections, or intermediate abstraction helpers in `Spec.lean` or `Proofs.lean`, mark them `@[irreducible]` (or omit `@[simp]`) so tactics do not silently expand their bodies.
- **Reason through explicit fold/unfold lemmas**: Pair opaque definitions with small, focused rewrite lemmas (for example, `theorem foo_eq ...` or `*_fold` / `*_unfold`) that state the exact algebraic or case-split property callers need. Reveal the definition body only inside those boundary lemmas (`unfold foo` or `simp only [foo]`).
- **Keep `Aeneas.Std` and generated internals opaque**: Never `unfold` `Aeneas.Std` definitions (`Slice`, `Array`, `UScalar`, `core.*`), and avoid long `simp only [...]` lists naming generated Aeneas helper identifiers that can shift on re-extraction. Rewrite through named specification lemmas, `simp [*]`, `scalar_tac`, and `agrind`.

### Anti-Spec-Weakening Policy

When a proof fails, **never modify the specification or axiom audit to make the proof pass**:

- Do **not** weaken postconditions in `Spec.lean`.
- Do **not** strengthen preconditions in `Spec.lean` (or add artificial assumptions that are not justified by the source `.qnt` specification or Rust type invariants).
- Do **not** add custom `axiom` declarations, `sorry`, or `admit`.
- Do **not** omit, comment out, or remove public theorems from `Axioms.lean` (`#print axioms ...`) to bypass the axiom audit.

If a proof cannot be closed under the current specification, keep `Spec.lean` and `Axioms.lean` intact and report the remaining open goal (theorem name, file and line, local hypotheses, target goal, and the blocking lemma or extraction discrepancy). Resolve the failure by proving the missing lemma, fixing the Rust implementation, or updating and re-verifying the upstream `.qnt` specification first if the specification itself is incorrect.

## 5. Time Budgets and Limits

| Function Size | Target Check Time | If Exceeded |
|---|---|---|
| 3–5 `bind`s | 0.5–2 s | — |
| 10–15 `bind`s | 2–10 s | — |
| 20+ `bind`s | 10–60 s | Consider splitting |
| Over 60 s | — | Split (fold theorems / helper lemmas) |

- Treat `set_option maxHeartbeats ... in` and `maxRecDepth` as a last resort, never the default. If a proof needs 1,000,000 or more heartbeats, restructure the proof instead of raising the limit.
- Warning signs of slow proofs: ~25+ consecutive `step` calls, deeply nested quantifiers in specs, using `grind`, large `simp` calls with many hypotheses, or `simp_all` inside large functions.
  - Source: Owner (2026-12-07), Aeneas `tips-and-tricks.md`.

## 6. Local Compute-Resource Protection

- Locally, never run a full workspace `lake build` (building Mathlib + Aeneas per worktree is heavy and OOM-prone; full proof verification runs in `lean-verify.yml`, #632). Instead, run extraction regeneration (Charon and Aeneas producing `Funs.lean`/`Types.lean` when Rust under a Lean target changes) and the fast single-target local lint/check commands below before opening a PR.
- Invoke Charon, Aeneas, and local single-target checks through `tools/lean/scripts/build.sh` (`charon`, `aeneas`, `lint`, `check`, `seed-layer1`, or `run` for a target's `extract.sh`). The script also has a `lake` subcommand, which changes directory to `tools/lean/` before invoking Lake.
- **Fast local single-target lint and check (#2129)**:
  - `tools/lean/scripts/build.sh lint <Target...>` (~0.1 s without Layer 1): runs static Lean 4.36 lint (`doc-before-import` for `/-- ... -/` or `/-! ... -/` before `import`, unqualified `spec_ok` without `WP.`, deprecated `if_pos`/`if_neg`/`dif_pos`/`dif_neg`, and `sorry`/`admit`/`sorryAx`/custom `axiom`) plus `check_lean_targets.py`, `check_lean_axioms_isolation.py`, and `check_lean_omega.py`. If the shared Layer 1 store is seeded, it also runs the single-target `lean` check; if Layer 1 is not seeded yet, it prints an actionable seeding hint and succeeds whenever static checks pass.
  - `tools/lean/scripts/build.sh check <Target...>` (~5–10 s with Layer 1): probes the read-only shared Layer 1 store (`$HOME/.cache/lean/layer1`, overridable via `FRAKTOR_LEAN_LAYER1_STORE`) using the same `lean-layer1` key and content-digest contract as CI, compiles only the requested target's local module DAG (`Types -> Funs -> Proofs/<Target> -> Axioms`) into a temporary scratch directory with `LEAN_PATH` pointing at the read-only store, reports Lean 4.36 errors and warnings (`-DwarningAsError=true` on non-generated files; pass `--allow-warnings` to inspect warnings without failing), and validates `#print axioms`. Never changes the contents of the shared store or the worktree `.lake/`, and exits non-zero with the seeding command if Layer 1 is absent or tampered. The probe removes write permission from a verified store that is still writable (#2295).
  - `tools/lean/scripts/build.sh seed-layer1`: one-time local seeder that builds and seals `$HOME/.cache/lean/layer1/<key>` under `$HOME/.cache/lean/lean.lock` so every git worktree shares one verified read-only Layer 1 store without per-worktree duplication (supports `--dry-run` to inspect the key and plan). Sealing brings the git index of every package up to date and removes write permission from the tree, so a Lake run in a linked checkout cannot change the store (#2295). If the Aeneas directory is a link, the seeder copies the directory behind it, and sealing fails when `aeneas`, `packages`, or `toolchain` in the staging tree is a link (#2402). Run `chmod -R u+w` before you remove a store or build in a copy of it.
- `extract.sh` under `tools/lean/tooling/syn-check/` and `tools/lean/tooling/ledger-domain/` already invokes `build.sh` internally; run it directly to regenerate. `tools/lean/tooling/ledger-domain/check.sh` runs `lake build` and the axiom audit, which `lean-verify.yml` runs for the `LedgerDomain` target in CI, so do not run it locally. The `mutants.py` scripts and `ledger-domain/negative_control.sh` are on-demand negative controls; they also go through `build.sh`.
- `build.sh` takes one machine-wide lock (`$HOME/.cache/lean/lean.lock`) via `xtask lean-lock` before it runs anything, so one Lean run happens at a time on the machine and a second run waits for the first. A script started under the lock does not wait for itself when it calls `build.sh` again. GitHub Actions takes no lock. [build.sh tests](../../tools/xtask/tests/lean_lock.rs) and [lean-lint tests](../../tools/xtask/tests/lean_lint.rs) check this. Always go through `build.sh` when running Charon, Aeneas, or local Lean checks. See [Runtime Enforcement](../../AGENTS.md#rule-to-enforcement-mapping).

## 7. Trait Laws Checklist and Template for Domain Crates

When adding or modifying a hand-written `PartialEq`, `Eq`, `PartialOrd`, or `Ord` implementation in any `crates/*-domain` crate, prove its algebraic Trait Laws in Lean 4 in the same PR (compiler-generated `#[derive(...)]` macro outputs are out of scope). For non-domain key types outside `crates/*-domain`, add deterministic Trait Law tests and a negative control in `*_test.rs` or `tests/` without adding test-only production APIs or external dependencies.

### Checklist

- **Refinement to a pure key or spec comparator**: connect the extracted `Ord::cmp` / `PartialOrd::partial_cmp` / `PartialEq::eq` functions to a pure Lean specification comparator (such as `Spec.compareAddressKey`) and prove key injectivity if `cmp == .eq` implies equality.
- **`PartialEq` / `Eq` laws** (when hand-written or paired with hand-written `Ord`):
  - Reflexivity: `eq a a = ok true`
  - Symmetry: `eq a b = eq b a`
  - Transitivity: `eq a b = ok true → eq b c = ok true → eq a c = ok true`
- **`PartialOrd` / `Ord` laws**:
  - Reflexivity: `cmp a a ⦃ o => o = .eq ⦄` and `partial_cmp a a ⦃ opt => opt = some .eq ⦄`
  - Antisymmetry (duality and `≤`-antisymmetry): `cmp a b = ok o → cmp b a ⦃ o' => o' = o.swap ⦄`, and `cmp a b = ok o₁ → cmp b a = ok o₂ → o₁ ≠ .gt → o₂ ≠ .gt → a = b`
  - Transitivity: strict (`cmp a b = ok .lt → cmp b c = ok .lt → cmp a c ⦃ o => o = .lt ⦄`) and non-strict (`o₁ ≠ .gt → o₂ ≠ .gt → o₃ ≠ .gt`)
  - Totality: `cmp a b ⦃ o => o ≠ .gt ⦄ ∨ cmp b a ⦃ o => o ≠ .gt ⦄`
  - Coherence: `cmp a b = ok o → partial_cmp a b = ok (some o)`, `cmp a b = ok o → (o = .eq ↔ eq a b = ok true)`, and `partial_cmp a b = ok opt → (opt = some .eq ↔ eq a b = ok true)`
- **Hygiene and axiom registration**:
  - Register every public theorem with `#print axioms <Namespace>.<theorem>` in `tools/lean/<src_dir>/<Target>/Axioms.lean`.
  - Leave zero `sorry`/`admit`, use no `omega` tactics (`scripts/check_lean_omega.py`), and never import `Proofs.lean` or `TraitLaws.lean` from `Spec.lean`.

### Reusable Lean 4 Template

Reference example: [tools/lean/product/Address/TraitLaws.lean](../../tools/lean/product/Address/TraitLaws.lean) and [tools/lean/product/Address/Axioms.lean](../../tools/lean/product/Address/Axioms.lean).

```lean
import <ExtractedTarget>.Funs
import <Target>.Spec
import <Target>.Proofs

namespace <Target>.TraitLaws

open Aeneas Aeneas.Std Result

abbrev RustType := <extracted.Type>

/-- Precondition capturing representability (e.g., string lengths ≤ `Usize.max`), or `True`. -/
def Valid (a : RustType) : Prop := True

theorem cmp_refines (a b : RustType) (ha : Valid a) (hb : Valid b) :
    <extracted.Ord.cmp> a b ⦃ o => o = Spec.compareKey (key a) (key b) ⦄ := by
  ...

theorem cmp_refl (a : RustType) (ha : Valid a) :
    <extracted.Ord.cmp> a a ⦃ o => o = .eq ⦄ := by ...

theorem cmp_swap (a b : RustType) (ha : Valid a) (hb : Valid b) (o : Ordering)
    (hab : <extracted.Ord.cmp> a b = ok o) :
    <extracted.Ord.cmp> b a ⦃ o' => o' = o.swap ⦄ := by ...

theorem cmp_antisymm (a b : RustType) (ha : Valid a) (hb : Valid b) (o₁ o₂ : Ordering)
    (h₁ : <extracted.Ord.cmp> a b = ok o₁) (h₂ : <extracted.Ord.cmp> b a = ok o₂)
    (hle₁ : o₁ ≠ .gt) (hle₂ : o₂ ≠ .gt) : a = b := by ...

theorem cmp_lt_trans (a b c : RustType) (ha : Valid a) (hb : Valid b) (hc : Valid c)
    (hab : <extracted.Ord.cmp> a b = ok .lt) (hbc : <extracted.Ord.cmp> b c = ok .lt) :
    <extracted.Ord.cmp> a c ⦃ o => o = .lt ⦄ := by ...

theorem cmp_le_trans (a b c : RustType) (ha : Valid a) (hb : Valid b) (hc : Valid c)
    (o₁ o₂ : Ordering)
    (hab : <extracted.Ord.cmp> a b = ok o₁) (hbc : <extracted.Ord.cmp> b c = ok o₂)
    (hle₁ : o₁ ≠ .gt) (hle₂ : o₂ ≠ .gt) :
    <extracted.Ord.cmp> a c ⦃ o₃ => o₃ ≠ .gt ⦄ := by ...

theorem cmp_total (a b : RustType) (ha : Valid a) (hb : Valid b) :
    <extracted.Ord.cmp> a b ⦃ o => o ≠ .gt ⦄ ∨ <extracted.Ord.cmp> b a ⦃ o => o ≠ .gt ⦄ := by ...

theorem partial_cmp_coherent_with_cmp (a b : RustType) (o : Ordering)
    (h : <extracted.Ord.cmp> a b = ok o) :
    <extracted.PartialOrd.partial_cmp> a b = ok (some o) := by ...

theorem cmp_eq_iff_eq (a b : RustType) (ha : Valid a) (hb : Valid b) (o : Ordering)
    (h : <extracted.Ord.cmp> a b = ok o) :
    o = .eq ↔ <extracted.PartialEq.eq> a b = ok true := by ...

theorem partial_cmp_eq_iff_eq (a b : RustType) (ha : Valid a) (hb : Valid b)
    (opt : Option Ordering)
    (h : <extracted.PartialOrd.partial_cmp> a b = ok opt) :
    opt = some .eq ↔ <extracted.PartialEq.eq> a b = ok true := by ...

end <Target>.TraitLaws
```

## 8. Rust-to-Aeneas-Lean Representation Quick Reference

The table below summarizes how the repository's pinned Charon/Aeneas toolchain translates common Rust constructs into Lean 4 (`tools/lean/*/*/Types.lean` and `Funs.lean`).

| Rust Construct | Aeneas Lean 4 Representation | Notes / Proof Tips |
|---|---|---|
| `u8`, `u16`, `u32`, `u64`, `u128` | `Std.U8`, `Std.U16`, `Std.U32`, `Std.U64`, `Std.U128` | Literals use `#` suffixes (`0#u8`, `1#u64`). Underlying value is `.val : Nat`. Use `scalar_tac` / `agrind` (never `omega`). |
| `i8`, `i16`, `i32`, `i64`, `i128` | `Std.I8`, `Std.I16`, `Std.I32`, `Std.I64`, `Std.I128` | Literals use `#` suffixes (`0#i32`). Underlying value is `.val : Int`. |
| `usize`, `isize` | `Std.Usize`, `Std.Isize` | Literals use `#usize` / `#isize` (`0#usize`, `3#usize`). Bounds use `Usize.max` / `Isize.min`..`Isize.max`; `.val` is `Nat` / `Int`. |
| `&mut T` (returning `()`) | `T → Result T` | Returns the updated value directly (for example, `DispatcherLifecycle.on_register`). |
| `&mut T` (returning `R`) | `T → Result (R × T)` | Returns a pair of the return value and the updated borrow (for example, `DispatcherLifecycle.on_idle`). |
| `&mut T` returning `&mut U` | `T → Result (U × (U → T))` | Returns the borrowed `U` paired with a backward function `U → T` that writes back the updated value when the borrow ends. |
| `Option<T>` | `Option T` | Uses Lean's built-in `Option` (`some x` / `none`). |
| `core::result::Result<T, E>` | `core.result.Result T E` | Constructors are `core.result.Result.Ok` / `core.result.Result.Err`, distinct from Aeneas's effect monad `Aeneas.Std.Result` (`ok` / `fail` / `div`). Extracted fallible functions have type `Result (core.result.Result T E)`. |
| `&[T]` / `Vec<T>` | `Slice T` / `alloc.vec.Vec T` | Access elements as a Lean `List` via `.val` and length via `.val.length` / `.length`. Never `unfold` `Slice` or `Vec`. |
| `[T; N]` | `Array T N#usize` | Fixed-length array (for example, `Array Std.U8 4#usize`, `Array Bool 7#usize`). Underlying list via `.val`. |
| `struct` (named fields) | `structure S where ...` | Functional record updates appear as `{ self with field := v }`. |
| `struct` (tuple / newtype) | `@[reducible] def N := T` (1 field) or `def P := A × B` (multi-field) | Single-field newtypes unfold transparently as type aliases (for example, `CheckRunner/Types.lean`). |
| `enum` | `inductive E where \| Variant : ... → E` | Unit and discriminant-bearing enums carry `@[discriminant isize]` (for example, `CheckRunner/Types.lean`). |
