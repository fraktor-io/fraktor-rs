module
public import JournalFailureRestart.Types
@[expose] public section
open Aeneas Aeneas.Std Result

/-- `Duration::from_nanos_u128` splits a nanosecond count and panics above `Duration::MAX`. -/
def core.time.Duration.from_nanos_u128 (nanos : Std.U128) : Result core.time.Duration :=
  if secs_lt : nanos.val / 1000000000 < 2 ^ 64 then
    have remainder_lt := Nat.mod_lt nanos.val (by decide : 0 < 1000000000)
    ok ⟨UScalar.ofNatCore (nanos.val / 1000000000) secs_lt,
        UScalar.ofNatCore (nanos.val % 1000000000) (lt_trans remainder_lt (by decide)),
        by simpa using remainder_lt⟩
  else fail .panic
