-- SPDX-License-Identifier: Apache-2.0
import TraceRead.Funs

open Aeneas Aeneas.Std Result
open trace_read_domain trace_read_domain.context trace_read_domain.observation

namespace TraceRead

theorem ambiguous_stops (c : Context) (o : Observation) :
    follow c o false = ok none := by rfl

theorem fixture_reachability :
    follow .Fixture .Helper true = ok (some .Fixture) ∧
    follow .Fixture .Binding true = ok (some .Fixture) ∧
    reads .Fixture .Include true = ok true := by
  exact ⟨rfl, rfl, rfl⟩

theorem argument_scope :
    follow .Argument .Binding true = ok (some .Argument) ∧
    follow .Argument .Helper true = ok (some .Quint) ∧
    follow .Quint .Binding true = ok none := by
  exact ⟨rfl, rfl, rfl⟩

theorem exact_read (c : Context) (o : Observation) (same : Bool) :
    reads c o same = ok true ↔ same = true ∧
      ((c = .Fixture ∧ o = .Include) ∨ (c = .Argument ∧ o = .Literal)) := by
  cases c <;> cases o <;> cases same <;> simp [reads]

theorem named_config_first_only :
    argument .Quint .NamedConfig true = ok .Argument ∧
    argument .Quint .NamedConfig false = ok .Quint ∧
    argument .Argument .NamedConfig false = ok .Quint := by
  exact ⟨rfl, rfl, rfl⟩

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
