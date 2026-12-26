import AskStart.Spec

/- crates/actor/kernel/specs/interface/ask_start_contract.qnt, askZero, askPositive and invariant.
   A terminated recipient fixes the result independently of the timeout.
   For a live recipient, split the two representable timeouts and compare
   the extracted Rust result with the corresponding row of the Quint table. -/
namespace AskStartSpec

open Aeneas Aeneas.Std Result fraktor_actor_kernel.kernel.pattern.ask_start

theorem terminated_before_timeout (zero : Bool) :
    AskStart.decide true zero = ok AskStart.RecipientTerminated := by
  rfl

theorem live_zero :
    AskStart.decide false true = ok AskStart.NonPositiveTimeout := by
  rfl

theorem live_positive :
    AskStart.decide false false = ok AskStart.Send := by
  rfl

theorem decide_refines_ask :
    AskStart.decide = fun terminated zero => ok (ask terminated zero) := by
  funext terminated zero
  cases terminated with
  | true => exact terminated_before_timeout zero
  | false =>
    cases zero with
    | true => exact live_zero
    | false => exact live_positive

end AskStartSpec
