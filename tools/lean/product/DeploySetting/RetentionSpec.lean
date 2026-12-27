/-! Which value of a field enters a merge that waits for a substitution. `Deploy.withFallback` layers two
configurations with `Config.withFallback` (`Deployer.scala:112`, Pekko v2.0.0), and such a merge keeps each
value as it was written. A `Config` cannot change after it was read, so the two demands on the entering value
are these: what was written is not lost while it still says what the field says, or while nobody can tell
yet, and a field that says something else counts. -/

namespace DeploySetting.RetentionSpec

/-- A setting as it was written. The last two wait for a substitution. -/
inductive Written (α : Type) where
  | scalar (content : α)
  | object (content : α)
  | substitution (content : α)
  | delayedMerge (content : α)

/-- What a setting reads as, `none` while it waits for a substitution. `holds` tells whether a content
gives the value of the field. No law is asked of it: a number that is not a number equals nothing. -/
def readsAs {α : Type} (holds : α → Bool) : Written α → Option Bool
  | .scalar content => some (holds content)
  | .object content => some (holds content)
  | .substitution _ => none
  | .delayedMerge _ => none

/-- The setting at the path of the field contradicts the field: it can be read, and gives another value. -/
def Contradicts {α : Type} (holds : α → Bool) (written : Written α) : Prop :=
  readsAs holds written = some false

/-- `entered` is the right value for the merge. `form` is the value of the field in the form of a setting. -/
structure Enters {α : Type} (written : Option (Written α)) (holds : α → Bool) (form entered : Written α) :
    Prop where
  nothing_written : written = none → entered = form
  written_stays : ∀ setting, written = some setting → ¬Contradicts holds setting → entered = setting
  field_counts : ∀ setting, written = some setting → Contradicts holds setting → entered = form

end DeploySetting.RetentionSpec
