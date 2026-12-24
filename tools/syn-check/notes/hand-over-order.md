# hand-over-order (#105, no legacy lint)

A run of an actor waits in the actor's mailbox and no lock guards it. Two sides meet there.

- A sender leaves its run in the mailbox, then reads whether the mailbox has closed and whether the end of the system has been asked for.
- A close and the end first record that, then take the run that waits.

Each side writes one word and then reads the word the other side writes. At least one of them must see the other, or a run stays in the mailbox and its actor never runs again or never stops. Only `SeqCst` gives that promise. With `Release` and `Acquire` both sides may read the old value.

The end of the system and the count of its live work meet in the same way (#2532).

- Whoever has done its work gives back its place in the count, then reads whether the end has been asked for.
- Whoever asks for the end first records that, then reads the count.

If neither saw the other, nobody would move the end on.

The rule therefore rejects every weaker ordering on the sides of both hand-overs.

| File | Covered |
|---|---|
| `crates/actor/kernel/src/kernel/dispatch/mailbox/waiting_run.rs` | the whole file |
| `crates/actor/kernel/src/kernel/dispatch/mailbox/status.rs` | `is_closed_seq_cst`, `become_closed` |
| `crates/actor/kernel/src/kernel/executor/settle_attention.rs` | `raise_end`, `is_end_raised` |
| `crates/actor/kernel/src/kernel/dispatch/mailbox/reservation_tracker.rs` | `release`, `live` |

A covered function must also name `SeqCst`, so that it cannot delegate to a weaker access. A covered function or file that is gone is a violation too. The check of the crate root (`crates/actor/kernel/src/lib.rs`) reports a missing file. A change that moves one of them moves its entry in `GUARDED` as well.

## Why a rule

`specs/dispatcher_direct_run.qnt` interleaves the steps of all threads, so it already assumes one order of all accesses. A weaker ordering in the code leaves the model green. Tests on x86-64 stay green as well, because a locked read-modify-write is a full fence there. Miri can show the effect of a weaker ordering in the race tests of the kernel, but no CI job runs them there.

## What it does not see

- An ordering inside a macro call, because syn does not parse macro bodies.
- A caller that takes a weaker function of these files. `MailboxStatus::is_closed` reads the same word with `Acquire`, which is right for its other callers. A sender that looked at the close with `is_closed` after it left its run would pass this rule and could miss the close.
- `SettleAttention::needs_settle`, which asks for the end after a piece of work has left the count. It also reads the flag of the callbacks, with `Acquire`, so the rule cannot cover it. It has to ask through `is_end_raised`, which the rule covers. The loom test `whoever_gives_its_place_back_finds_the_end_that_a_drive_leaves_to_it` fails when it reads the request for the end with `Acquire`.
