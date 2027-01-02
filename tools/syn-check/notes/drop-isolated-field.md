# drop-isolated-field (#4009, no legacy lint)

The `Drop` of a user value may panic. A collection drops its values in one go, so the second panic meets the unwind of the first one and the process ends with `SIGABRT`. No catcher around the collection helps. Apache Pekko leaves such values to the garbage collector, which fails nobody.

`DropOneByOne` (`crates/actor/kernel/src/kernel/drop_one_by_one.rs`) drops what it holds one value at a time and keeps each panic inside. `UserValue` (`crates/actor/kernel/src/kernel/user_value.rs`) does the same for one value that is always there. The rule keeps collections of user values in the first one.

## What is a finding

The rule reads `crates/<group>/<role>/src/**` without test files. `domain` and `port` are out of scope, because these crates cannot depend on the kernel that has the guards.

It looks at each field of a `struct` or of an `enum` variant and at the target of each `type` alias. A field is one finding, however many collections it names, when its written type contains a collection of payload that is not the direct argument of `DropOneByOne`.

| Part | Names |
|---|---|
| Collection | `Vec`, `VecDeque`, `BTreeMap`, `HashMap`, `BTreeSet`, `HashSet`, `BinaryHeap`, `LinkedList` |
| Payload | A type parameter of the item (`T`, and `T::Item`), `dyn Any`, `dyn Fn*`, `dyn Future`, and the names in `PAYLOADS` |
| Not searched | The arguments of `ActorRef`, `Weak`, `PhantomData`, `fn(..)` and `dyn Fn(..)`, and what is behind a reference or a pointer. None of them holds a value of that type. |

| Written type | Verdict |
|---|---|
| `Arc<Mutex<VecDeque<M>>>` | Finding |
| `Arc<Mutex<DropOneByOne<VecDeque<M>>>>` | Clean |
| `DropOneByOne<BTreeMap<String, Vec<M>>>` | Finding: the inner `Vec` still drops in one go |
| `UserValue<Vec<M>>` | Finding: the items still drop in one go |
| `Vec<UserValue<M>>` | Clean: each item keeps its own panic inside |
| `Vec<ActorRef<M>>`, `Vec<u64>` | Clean |

A name belongs in `PAYLOADS` when the type or trait is, or directly holds, a message, an element, a failure, a behavior, or code of the user. The lock takes no new row, so the change that adds a name also converts every field the name finds.

## Guarded types

Two single values side by side are as dangerous as a collection (#3934, #4028), and the payload table misses a name it does not know. A rule for both in every crate would reject too many harmless types. So `GUARDED` in `src/rules/drop_isolated_field.rs` names the types that are already converted. Each field of such a type must be one of these:

- a `DropOneByOne` or a `UserValue`
- a scalar, a `String` or a `&str`
- a field named in `inert`, whose drop runs no code of the user or which isolates its own values

A new field therefore fails until somebody decides. A guarded file or type that is gone is a finding too. CI also runs the base commit's binary against candidate files (`scripts/syn_check_at_base.sh`), so a new name in `inert` must land before the change in `crates/` that needs it. Moving a guarded type likewise takes two PRs: first remove the old `GUARDED` entry in a `tools/syn-check`-only PR (the old file still exists, so the base check passes), then move the file in `crates/` and re-add the `GUARDED` entry at the new path in the second PR (the base binary no longer expects the old path, and the candidate enforces the new path).

| Type | File |
|---|---|
| `BootstrapSetup` | `crates/actor/kernel/src/kernel/actor/setup/bootstrap_setup.rs` |
| `AskRequest` | `crates/actor-typed/kernel/src/context/ask_request.rs` |
| `PipeToSelfRequest` | `crates/actor-typed/kernel/src/context/pipe_to_self_request.rs` |
| `ActorAdapterColdState` | `crates/actor-typed/kernel/src/internal/adapter/actor/adapter_cold_state.rs` |
| `InterceptorBehavior` | `crates/actor-typed/kernel/src/internal/behavior/interceptor_behavior.rs` |
| `ReceiveBehavior` | `crates/actor-typed/kernel/src/internal/behavior/receive_behavior.rs` |
| `StatefulBehavior` | `crates/actor-typed/kernel/src/internal/behavior/stateful_behavior.rs` |

## The ratchet: `drop-isolation.lock`

`tools/syn-check/drop-isolation.lock` lists what `main` already had. It also has the rows of [`testkit-assertion-drop`](testkit-assertion-drop.md), [`drop-isolated-local`](drop-isolated-local.md), [`drop-isolated-functions`](drop-isolated-functions.md) and [`drop-isolated-unwind`](drop-isolated-unwind.md), which follow the same rules. A row is `<rule> <path> <count> #<issue>`, and the count is exact. `cohesion_domain::judge` gives the verdict with a limit of 0. Its theorems in `tools/lean/tooling/Cohesion.lean` hold for every limit.

| Situation | Verdict | Result |
|---|---|---|
| Findings without a row | `Overflow` | Error at each finding |
| As many findings as the row says | `Clean` | `warning[drop-isolated-field]` at each finding |
| More findings than the row says | `Growth` | Error at each finding |
| Fewer findings, but some | `Tighten` | Error at the row: lower it |
| No finding left | `Stale` | Error at the row: delete it |
| A row that the base lock does not have | `NewRow` | Error at the row |
| A count above the base lock | `RaisedRow` | Error at the row |

- The binary embeds the lock. CI runs the binary of the base commit on the candidate (`scripts/syn_check_at_base.sh`), so no change can add or raise a row.
- A file that moves loses its row, because its new path would be a new row. Convert it in the same change.
- A missing lock has no rows. That lets the change that deletes the file pass the checker of its base.
- The checker of the base skips rows of a rule it does not know, so a later rule can land together with its rows. The binary's own lock and `syn-check lock-issues` reject such a row.
- In GitHub Actions the run also prints one `::warning::` annotation for each rule with the number of findings that are left.
- Without any row, each run prints `warning[empty-drop-isolation-lock]` until somebody deletes the file and `src/drop_isolation.rs`. The five rules then stay as plain errors.
- Each row names the open issue that removes it. For this rule and `testkit-assertion-drop` that is #4089 for the actor and coordination crates, #4090 for remote, cluster, discovery and edge, #4091 for stream, and #4092 for persistence. The rows of `drop-isolated-local`, `drop-isolated-functions` and `drop-isolated-unwind` name #4157. `syn-check lock-issues` rejects a row whose issue is closed.

## What it does not see

- A payload name that is missing from the table, or that an alias in another file hides.
- Two single values side by side, a tuple, an array or a slice of user values, and the captures of a closure, outside the guarded types. [`drop-isolated-functions`](drop-isolated-functions.md) reads the fields and the captured parameters where one of them is a function.
- A local variable or a parameter. [`drop-isolated-local`](drop-isolated-local.md) and [`drop-isolated-unwind`](drop-isolated-unwind.md) read the parameters.
- Code that a macro generates.

It compares the last segment of a path with fixed names, and resolves no names. So it also finds harmless fields, such as a generic key that never panics, or a queue that its owner drains value by value. Wrapping them is right and cheap. There is no suppression comment (#1044).
