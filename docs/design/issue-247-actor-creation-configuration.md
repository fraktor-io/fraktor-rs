# #247 Validating dispatcher and mailbox names on actor creation

English | [日本語](./issue-247-actor-creation-configuration.ja.md)

When creating a classic actor, validate that the specified dispatcher and mailbox are usable in that system. When both are invalid, return the dispatcher error first. Named creation validates configuration after the existing checks for name syntax, parent state, and duplicates, and before reserving the name or delivering `Create`. Immediately after a configuration rejection, the caller can pass valid `Props` with the same name.

## Public API and migration

By owner decision, named `ActorContext::actor_of(&mut self, props: Props, name: &str)` returns `Result<ActorRef, ActorCreationError>`. The previous error type was `InvalidActorNameException`. Inherited parent supervision strategy, rejection on a stopping parent, and name release after termination notification remain unchanged. A parent can distinguish `InvalidName` from `Configuration` at the child creation call site.

| Entry point | How rejection is reported |
|---|---|
| `ActorSystem::actor_of_named` / `try_actor_of` | Returns `ActorCreationError` in the existing `Result`. `None` is an invalid name in `actor_of_named`, and auto-generated in `try_actor_of`. |
| `ActorContext::actor_of` | Returns `ActorCreationError` in `Result`. Preserves the existing precedence of stopping parent, name syntax, and duplicate name. |
| `WeakActorSystem::try_spawn_child` / `try_spawn_test_actor` on weak and context in test-support | Returns `ActorCreationError` in the existing `Result`. An unstarted test-actor supervisor keeps the existing panic. |
| `ActorSystem::actor_of` / `WeakActorSystem::spawn_child` / `ActorContext::actor_of_with_strategy` | Returns `ActorRef`. Panics at the call site on rejection. Preserves the existing precedence of an explicit strategy. |

Each example below shows an independent call site. Apply the same change to record types that hold names.

```rust
// Old: let result: Result<ActorRef, InvalidActorNameException> = ctx.actor_of(props, name);
let result: Result<ActorRef, ActorCreationError> = ctx.actor_of(props, name);
```

Update the argument type of a typed `map_err` to the new enum so the application error preserves both causes.

```rust
enum StartError {
    Name(InvalidActorNameException),
    Config(ConfigurationException),
}

let result = ctx.actor_of(props, name).map_err(|error: ActorCreationError| match error {
    ActorCreationError::InvalidName(cause) => StartError::Name(cause),
    ActorCreationError::Configuration(cause) => StartError::Config(cause),
});
```

If a function previously propagated the old error type with `?`, widen its return type to the caller. At a boundary using an external error type, convert as shown above before applying `?`.

```rust
fn start(ctx: &mut ActorContext<'_>, props: Props, name: &str)
    -> Result<(), ActorCreationError>
{
    let _child = ctx.actor_of(props, name)?;
    Ok(())
}
```

`ActorCreationError::is<T>()` inspects the inner error type. Update declared error types for typed collections and method pointers as well. After type erasure, downcasting sees the outer enum.

## Accepted configuration names

Upstream `SupervisorMiscSpec` explicitly defines two dispatcher names. `pinned-dispatcher` is a `PinnedDispatcher`, and `test-dispatcher` is an empty definition that inherits the default `Dispatcher` settings. Three workers use the former and one uses the latter, and all omit the mailbox. The ported test defines both names with `FraktorSpec::with_dispatchers`. Any other system that uses them must also register them. [SupervisorMiscSpec.scala L29-67](https://github.com/apache/pekko/blob/9fbd2283/actor-tests/src/test/scala/org/apache/pekko/actor/SupervisorMiscSpec.scala#L29-L67)

- For dispatchers, accept omitted, empty string, the explicit default ID, names registered in `Dispatchers`, definitions in `DispatchSettings`, and aliases that resolve to such definitions. Cyclic aliases, excessive alias depth, and missing targets are configuration errors. A broken alias takes precedence even if the same name exists in `Dispatchers`.
- For mailboxes, accept omitted, empty string, names registered in `DispatchSettings`, and `pekko.actor.default-mailbox`, `unbounded`, and `pekko.actor.mailbox.unbounded-queue-based`, which provide equivalent unbounded FIFO behavior. A registration with empty capacity fields also counts as defined.
- Do not provide upstream's dedicated executors or parent inheritance for unregistered `pekko.actor.internal-dispatcher`, `pekko.actor.default-blocking-io-dispatcher`, or `..` (parent). Also reject configured `bounded`, `bounded-capacity:N`, `pekko.actor.mailbox.bounded-queue-based`, and deque, control-aware, and logger-queue variants in the same namespace as built-ins. Regular enqueue limits and waiting, front insertion, control-message priority, and shutdown log draining require separate implementations. Distinguish application-defined capacity settings from Pekko's specialized queues. [reference.conf L639-781](https://github.com/apache/pekko/blob/9fbd2283/actor/src/main/resources/reference.conf#L639-L781)
- Pekko keeps the underlying cause exception for an unknown mailbox inside the outer `ConfigurationException`. This design returns a `ConfigurationException` containing the name and path for both unknown and unsupported names without a structured cause chain. Diagnostics for anonymous children end the path with `$generated`. [ActorRefProvider.scala L711-725](https://github.com/apache/pekko/blob/9fbd2283/actor/src/main/scala/org/apache/pekko/actor/ActorRefProvider.scala#L711-L725)

## Current capacity precedence

Even after configuration validation, `spawn_at` passes the raw dispatcher and mailbox recorded on `Props` to `resolve_capacities`. Without `DispatchSettings`, both are `Unlimited`. Only the specified names are looked up in their respective tables, with dispatcher aliases resolved. Type registration in `Dispatchers` alone does not supply capacities. [Pinned main spawn logic](https://github.com/fraktor-io/fraktor-rs/blob/6e6d9a856bf073417fb5ea41146ec9f82a3e5412/crates/fraktor-actor/src/kernel/executor/executor_value.rs#L2158-L2164) and [capacity resolution](https://github.com/fraktor-io/fraktor-rs/blob/6e6d9a856bf073417fb5ea41146ec9f82a3e5412/crates/fraktor-actor/src/kernel/actor/dispatch_settings/dispatch_settings_value.rs#L152-L175).

| Value to resolve | Lookup order using the first present field |
|---|---|
| Mailbox capacity when mailbox is `None` | Dispatcher definition's `mailbox_capacity` -> `Unlimited` |
| Mailbox capacity when mailbox is `Some` | Specified mailbox definition's `mailbox_capacity` -> `Unlimited` |
| Stash capacity | Specified mailbox definition's `stash_capacity` -> specified dispatcher definition's `stash_capacity` -> `Unlimited` |

An explicit `Unlimited` finalizes the value at that step. An empty string is treated as unspecified during existence validation, while capacity lookup keeps the existing `Some("")`. For example, if a dispatcher has capacities `(3, 5)` and no empty-string mailbox is registered, omitting the mailbox yields `(3, 5)` whereas specifying an empty string yields `(Unlimited, 5)`.

## Additional default capacity application as a separate topic

Looking up the effective default ID's capacity for an omitted or empty dispatcher, appending the default mailbox's value to the end of stash resolution, and adding a dispatcher-first exception for stash on an explicit default mailbox are out of scope for #247. Because those changes alter overflow and dead-letter conditions in systems that override the default ID, a separate decision requires comparing cases where both default capacities have distinct values. [Mailboxes.scala L314-320](https://github.com/apache/pekko/blob/9fbd2283/actor/src/main/scala/org/apache/pekko/dispatch/Mailboxes.scala#L314-L320)

## Remaining items and closure proposal

The 22 pinned public tests cover rejection at creation entry points, both error variants, retrying with the same name, unsupported names, and strategy handling. The 65 existing control tests include `SupervisorMiscSpec` and existing bounded-stash behavior. Together they verify the undefined-name rejection required by #247 and continuity of existing usage. Propose closing #247 once integration checks pass and the lead confirms tracking issues for the remaining items above (dedicated executors, specialized mailboxes, and capacity resolution). Until then, keep #247 open in the differences list and do not increment the ledger's compatibility count.
