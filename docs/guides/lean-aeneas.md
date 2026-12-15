# Formal Verification Guide with Lean 4 and Aeneas

English | [日本語](lean-aeneas.ja.md)

This guide defines the scope, theorem conventions, proof style, time budgets, and execution procedures for writing Lean 4 proofs with Charon and Aeneas in `fraktor-rs`.
For toolchain versions, pilot results, and CI setup, see [docs/design/lean-pilot.md](../design/lean-pilot.md).

## 1. Role and Scope

- Place Lean 4 proofs under `tools/lean/`. PRs modifying target Rust files or proofs are verified by `Lean Verify Gate`. Register each new target by adding a single file `tools/lean/targets/<Name>.json`; the filename becomes both the target name and the `lean_lib` name. See the [Lean Verify Workflow](../../.github/workflows/lean-verify.yml).
  - Required fields: `rust_paths` (Rust paths whose changes trigger re-extraction and proof checking), `lean_paths` (proof paths), `axioms_file` (path relative to `tools/lean`, or `null` if none), `extract` (Charon/Aeneas arguments and generated outputs, or `null` for hand-written targets), and `depends_on` (other imported targets). Specify `src_dir` (`lean_lib` `srcDir`) and `"default_target": false` (exclude from bare `lake build`) only when needed.
  - Because Lake reuses its cached configuration until `lakefile.lean` changes, `tools/lean/scripts/build.sh` invokes `lake -R` to rebuild configuration only when target files change. `scripts/check_lean_targets.py` rejects inline `lean_lib` declarations in `lakefile.lean` and the deprecated `tools/lean/targets.json`.
  - Source: Owner decision (2026-12-07), #2426, `scripts/lean_verify_ci.py`, `tools/lean/lakefile.lean`.
- For bug fixes, new features, and improvements, include Lean 4 proofs for pure decision logic, value objects, and state-transition rules in the same PR alongside Quint and the corresponding MBT and negative controls. Deferring an in-scope proof to a follow-up issue does not count as complete. Never leave `sorry` or `admit`.
- Extract decision logic embedded in locks or procedural code into domain crates (`crates/*-domain`, such as `fraktor-actor-kernel-domain`, `fraktor-actor-typed-domain`, `fraktor-stream-kernel-domain`, and `fraktor-remote-kernel-domain`). When adding or moving a domain object in any `crates/*-domain` crate, list its exact implementation path in `rust_paths` and include the corresponding theorems in the same PR. See [Domain Implementation and Proof Coverage Check](../../scripts/check_domain_lean_coverage.py).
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

- Locally, run only extraction regeneration: Charon and Aeneas producing `Funs.lean`/`Types.lean` when Rust under a Lean target changes. Regenerate before opening the PR. The full proof check (`lake build` of the targets and the axiom audit) runs in Draft PR CI (`lean-verify.yml`), not locally (#632).
- Invoke Charon and Aeneas through `tools/lean/scripts/build.sh` (its `charon` and `aeneas` subcommands, or `run` for a target's `extract.sh`). The script also has a `lake` subcommand, which changes directory to `tools/lean/` before invoking Lake.
- `extract.sh` under `tools/lean/syn-check/` and `tools/lean/ledger-domain/` already invokes `build.sh` internally; run it directly to regenerate. `tools/lean/ledger-domain/check.sh` runs `lake build` and the axiom audit, which `lean-verify.yml` runs for the `LedgerDomain` target in Draft PR CI, so do not run it locally. The `mutants.py` scripts and `ledger-domain/negative_control.sh` are on-demand negative controls; they also go through `build.sh`.
- `build.sh` takes one machine-wide lock (`$HOME/.cache/lean/lean.lock`) before it runs anything, so one Lean run happens at a time on the machine and a second run waits for the first. A script started under the lock does not wait for itself when it calls `build.sh` again. GitHub Actions takes no lock. [build.sh tests](../../tools/lean/scripts/build_test.py) check this. Always go through `build.sh` when running Charon or Aeneas. `HeavyQueueGuard.lean` is an empty module kept only until #633 deletes it with its imports. New Lean files must not import it. See [Runtime Enforcement](../../AGENTS.md#rule-to-enforcement-mapping).
