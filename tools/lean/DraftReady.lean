-- SPDX-License-Identifier: Apache-2.0
namespace DraftReady

inductive Merge where
  | mergeable | conflicting | unknown | missing
  deriving DecidableEq

inductive Scan where
  | absent | skipped | success | neutral | failed | pending

def optionalPass : Scan → Bool
  | .absent | .skipped | .success | .neutral => true
  | .failed | .pending => false

def externalPass : Scan → Bool
  | .absent | .success => true
  | _ => false

def latestPass (prior latest tied : Bool) : Bool :=
  latest && (!tied || prior)

theorem rerun (prior latest : Bool) : latestPass prior latest false = latest := by
  cases latest <;> rfl

theorem tie (prior latest : Bool) : latestPass prior latest true = (latest && prior) := rfl

theorem optional_cases : optionalPass .absent = true ∧ optionalPass .skipped = true ∧
    optionalPass .failed = false ∧ optionalPass .pending = false := by decide

theorem external_cases : externalPass .success = true ∧ externalPass .failed = false ∧
    externalPass .pending = false := by decide

structure View where
  isOpen : Bool
  draft : Bool
  main : Bool
  sameRepo : Bool
  held : Bool
  returned : Bool
  fraktorSuccess : Bool
  quintSuccess : Bool
  leanSuccess : Bool
  docsSuccess : Bool
  bugSuccess : Bool
  lightPassed : Bool
  merge : Merge
  optional : Scan
  external : Scan
  prior : Bool
  latest : Bool
  tied : Bool
  complete : Bool
  current : Bool

def eligible (v : View) : Bool :=
  v.isOpen && v.draft && v.main && v.sameRepo && !v.held && !v.returned &&
  v.fraktorSuccess && v.quintSuccess && v.leanSuccess && v.lightPassed &&
  v.docsSuccess && v.bugSuccess && decide (v.merge = .mergeable) &&
  optionalPass v.optional && externalPass v.external && latestPass v.prior v.latest v.tied &&
  v.complete && v.current

inductive Read where
  | snapshot (v : View) (unchanged : Bool)
  | missing
  | fatal

inductive Decision where
  | skip
  | write
  | stop

def decide (act stopped : Bool) (r : Read) : Decision :=
  if stopped then .stop else
  match r with
  | .fatal => .stop
  | .missing => .skip
  | .snapshot v same =>
    if act && same && eligible v then .write else .skip

theorem writes_iff (act stopped same : Bool) (v : View) :
    decide act stopped (.snapshot v same) = .write ↔
      stopped = false ∧ act = true ∧ same = true ∧ v.isOpen = true ∧
      v.draft = true ∧ v.main = true ∧ v.sameRepo = true ∧ v.held = false ∧
      v.returned = false ∧ v.fraktorSuccess = true ∧ v.quintSuccess = true ∧
      v.leanSuccess = true ∧ v.lightPassed = true ∧
      v.docsSuccess = true ∧ v.bugSuccess = true ∧ v.merge = .mergeable ∧
      optionalPass v.optional = true ∧ externalPass v.external = true ∧
      latestPass v.prior v.latest v.tied = true ∧ v.complete = true ∧ v.current = true := by
  cases stopped <;> simp [decide, eligible, and_assoc]

theorem isolated (act : Bool) : decide act false .missing = .skip := rfl

theorem fatal_stops (act : Bool) : decide act false .fatal = .stop := rfl

def halt (d : Decision) (confirmed : Bool) : Bool :=
  match d with
  | .stop => true
  | .write => !confirmed
  | .skip => false

theorem ambiguous_stops (act : Bool) (next : Read) :
    decide act (halt .write false) next = .stop := rfl

theorem skip_continues (act : Bool) (next : Read) :
    decide act (halt .skip false) next = decide act false next := rfl

theorem merge_required (v : View) (h : v.merge ≠ .mergeable) : eligible v = false := by
  simp [eligible, h]

end DraftReady
