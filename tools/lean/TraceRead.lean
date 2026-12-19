-- SPDX-License-Identifier: Apache-2.0
import TraceRead.Funs

open Aeneas Aeneas.Std Result
open trace_read_domain trace_read_domain.context trace_read_domain.observation
open trace_read_domain.condition trace_read_domain.closure_site trace_read_domain.callee
open trace_read_domain.macro_binding

namespace TraceRead

theorem binding_wins (outer inner : Bool) :
    resolve outer (some inner) = ok inner ∧ resolve outer none = ok outer := by
  exact ⟨rfl, rfl⟩

theorem exact_read (c : Context) (o : Observation) (same : Bool) :
    reads c o same = ok true ↔ same = true ∧
      ((c = .Fixture ∧ o = .Include) ∨ (c = .Quint ∧ (o = .Runner ∨ o = .RunTest))) := by
  cases c <;> cases o <;> cases same <;> simp [reads]

theorem named_requires_run (matching : Bool) :
    reads .Quint .NamedConfig matching = ok false ∧ reads .Quint .RunTest matching = ok matching := by
  exact ⟨rfl, rfl⟩

theorem configured_read_iff (c : Context) (r g : config_kind.ConfigKind)
    (s : spec_source.SpecSource) (same : Bool) :
    configured_read c r g s same = ok true ↔
      ((r = .Test ∧ g = .Test) ∨ (r = .Run ∧ g = .Run)) ∧
      c ≠ .Fixture ∧ s ≠ .Other ∧ same = true := by
  cases r <;> cases g <;> cases c <;> cases s <;> simp [configured_read]

theorem imported_read_iff (c : Context) (i : Bool) (g : config_kind.ConfigKind)
    (s : spec_source.SpecSource) (same : Bool) :
    imported_read c i g s same = ok true ↔
      c ≠ .Fixture ∧ g ≠ .Other ∧ s ≠ .Other ∧ i = true ∧ same = true := by
  cases c <;> cases g <;> cases s <;> cases i <;> cases same <;> simp [imported_read]

theorem imported_run_iff (ic ir checked : Bool) :
    imported_run ic ir checked = ok true ↔ ic = true ∧ ir = true ∧ checked = true := by
  cases ic <;> cases ir <;> cases checked <;> simp [imported_run]

-- A helper parameter carries the registered spec only from an aligned, immutable, matching argument.
theorem parameter_spec_iff (aligned : Condition) (immutable argument : Bool) :
    parameter_spec aligned immutable argument = ok true ↔
      aligned = .Always ∧ immutable = true ∧ argument = true := by
  cases aligned <;> cases immutable <;> cases argument <;> simp [parameter_spec]

theorem driver_read_iff (c : Context) (d p : Bool) :
    driver_read c d p = ok true ↔ c = .Quint ∧ d = true ∧ p = true := by
  cases c <;> cases d <;> cases p <;> simp [driver_read]

theorem mutant_read_iff (c : Context) (n d : Bool) :
    mutant_read c n d = ok true ↔ c ≠ .Fixture ∧ n = true ∧ d = true := by
  cases c <;> cases n <;> cases d <;> simp [mutant_read]

-- `all()` starts from `Always` and `any()` from `Never`: each is the identity of its fold.
theorem cfg_fold_identity (c : Condition) :
    cfg_all .Always c = ok c ∧ cfg_any .Never c = ok c := by
  cases c <;> exact ⟨rfl, rfl⟩

theorem cfg_all_never_iff (a b : Condition) :
    cfg_all a b = ok .Never ↔ a = .Never ∨ b = .Never := by
  cases a <;> cases b <;> simp [cfg_all]

theorem cfg_any_never_iff (a b : Condition) :
    cfg_any a b = ok .Never ↔ a = .Never ∧ b = .Never := by
  cases a <;> cases b <;> simp [cfg_any]

theorem cfg_not_never_iff (c : Condition) :
    cfg_not c = ok .Never ↔ c = .Always := by
  cases c <;> simp [cfg_not]

-- A statement is skipped exactly when its cfg is known false or an earlier statement diverged.
theorem statement_runs_iff (c : Condition) (diverged : Bool) :
    statement_runs c diverged = ok true ↔ c ≠ .Never ∧ diverged = false := by
  cases c <;> cases diverged <;> simp [statement_runs]

theorem block_halts_iff (c : Condition) (diverging : Bool) :
    block_halts c diverging = ok true ↔ c = .Always ∧ diverging = true := by
  cases c <;> cases diverging <;> simp [block_halts]

theorem branch_runs_iff (c : Condition) (then_branch : Bool) :
    branch_runs c then_branch = ok true ↔
      c = .Unknown ∨ (c = .Always ∧ then_branch = true) ∨ (c = .Never ∧ then_branch = false) := by
  cases c <;> cases then_branch <;> simp [branch_runs]

theorem closure_runs_iff (s : ClosureSite) (mentioned : Bool) :
    closure_runs s mentioned = ok true ↔ s = .Operand ∨ (s = .Bound ∧ mentioned = true) := by
  cases s <;> cases mentioned <;> simp [closure_runs]

theorem runner_call_iff (c : Callee) :
    runner_call c = ok true ↔ c ≠ .FileLocal := by
  cases c <;> simp [runner_call]

-- A built-in macro keeps its meaning exactly when the invocation resolves to the built-in macro.
theorem builtin_macro_iff (b : MacroBinding) :
    builtin_macro b = ok true ↔ b = .Builtin := by
  cases b <;> simp [builtin_macro]

end TraceRead
