# direct-context-id (#4064, no legacy lint)

The kernel names the context that calls it by the execution host, or else by the boundary of the actor system (`ShardBoundary::reentry_context_id`). A host without threads names nobody, so there only the boundary tells two contexts apart. Code that asks the host alone misses that name.

One function of the actor kernel puts the two sources together: `effective_context_id` in `crates/actor/kernel/src/kernel/execution_host.rs`. It takes the name of the host from `OwnerRecord::caller` in `kernel/sync/owner_record.rs`, the lock record below it. The caller hands in how its `ShardBoundary` names the context, because `execution_host.rs` lies below the executor. `kernel/sync` lies below `execution_host.rs` in turn and must not depend on it. So the locks there ask the host themselves. This rule rejects every other question to the host.

## Why a rule

The same defect came in three times, each time as a direct call.

| Defect | Commit of the fix | The call |
|---|---|---|
| #3938 | `a15bcbaa17` | the lease provider of `crates/coordination` compared the name of the host |
| #3952 | `548958a685` | `CellActivity::enter_frame` recorded `execution_host::context_id()`, and `runs_on` compared it with the effective name |
| #3966 | `a9f83856e0` | `ActorGraphInterpreter` asked `execution_context_id()` for its own turn |

The fixtures `cell_activity_before.rs` and `interpreter_turn_before.rs` are reduced from the files before the fixes of #3952 and #3966. The rule also reports the calls in the full files. `cell_activity_after.rs` has the fix of #3952. The fix of #3966 asked the host first and the system second, so `interpreter_turn_after.rs` has the form that #4064 gave it.

## What it reports

In every file that the checker reads, except tests, benches and examples:

- A method call `.context_id()`, whatever its receiver is.
- A call of a bare `context_id()`. A name `context_id` that nobody calls is a local variable.
- A path that ends in `execution_context_id`, or a path of two or more segments that ends in `context_id`, called or not.
- A `use` of either name, also under another name.

It reads the arguments of a macro call when they parse as expressions. It expands no macro.

## What it does not report

- `impl ExecutionHost for ..`. A host defines the name, and may ask the host it wraps.
- The files that define the name: `execution_host.rs` and `lib.rs` of `crates/actor/port/src`, and `owner_record.rs` and `reentrant_cell.rs` of `crates/actor/kernel/src/kernel/sync`. `OwnerRecord::caller` asks the linked host, and `ReentrantCell` asks the host that it was given. `execution_host.rs` of the kernel is not exempt.
- `LogEvent::context_id(event)`. A log event has a method of the same name that reads what the event recorded. syn knows no types, so `event.context_id()` looks like a question to a host. Name the trait instead.
- `self.origin.context_id()` inside a function that is itself named `context_id`. It hands on the answer of a value it has. The receiver must be a name or a field. `execution_host().context_id()` is reported there as well.

## How to fix a finding

- In the actor kernel, call `effective_context_id(Some(&|| boundary.reentry_context_id()))`. Pass `None` only where no boundary is at hand, and then on both sides of the comparison.
- In another crate, call `WeakActorSystem::caller_context_id`.

## What it does not see

- `effective_context_id(None)` or `OwnerRecord::caller()` where a boundary is at hand.
- A function named `context_id` that hands on the answer of a host in a field.
- `ExecutionHost::unique_context_id`. That is a proof of who calls, not a name, and no boundary gives one.

The rule looks at names only and keeps no state, so it has no Quint model and no Lean target, as with `tell-self-sender` and `hand-over-order`.
