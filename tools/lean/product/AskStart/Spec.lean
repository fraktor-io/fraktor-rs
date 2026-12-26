import AskStart.Generated

namespace AskStartSpec

open fraktor_actor_kernel.kernel.pattern.ask_start

/- crates/actor/kernel/specs/interface/ask_start_contract.qnt, ask and invariant.
   For a supported reference, true in the first column represents
   terminatedRecipient (Stopped, Empty or DeadLetters), false represents Live.
   Rust Duration admits Zero and Positive only. The table projects the Quint
   outcomes RecipientTerminated, NotSent and Pending onto the start decision.
   Delivery after the decision belongs to the caller. -/
def ask : Bool → Bool → AskStart
  | true, _ => .RecipientTerminated
  | false, true => .NonPositiveTimeout
  | false, false => .Send

end AskStartSpec
