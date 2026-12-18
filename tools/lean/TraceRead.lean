-- SPDX-License-Identifier: Apache-2.0
import TraceRead.Funs

open Aeneas Aeneas.Std Result
open trace_read_domain trace_read_domain.context trace_read_domain.observation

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

theorem driver_read_iff (c : Context) (d p : Bool) :
    driver_read c d p = ok true ↔ c = .Quint ∧ d = true ∧ p = true := by
  cases c <;> cases d <;> cases p <;> simp [driver_read]

theorem mutant_read_iff (c : Context) (n d : Bool) :
    mutant_read c n d = ok true ↔ c ≠ .Fixture ∧ n = true ∧ d = true := by
  cases c <;> cases n <;> cases d <;> simp [mutant_read]

end TraceRead
