# #837 Use explicit router mailbox for both head and routees

English | [日本語](./issue-837-router-explicit-mailbox.ja.md)

Apply the mailbox selected with `Props::with_mailbox` to both the router head and Pool routees. Validate mailbox requirements against each actor's dispatcher before creation. Target issue: [#837](https://github.com/fraktor-io/fraktor-rs/issues/837).

## Pekko v2.0.0 creation flow

| Step | Pekko v2.0.0 behavior and references |
| --- | --- |
| Creation entry | Top-level `actorOf` calls the guardian's `attachChild`. Parent context `actorOf` goes through the same `makeChild` as `attachChild` and passes `Props` to the same provider. [ActorSystem.scala:944-959](https://github.com/apache/pekko/blob/v2.0.0/actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala#L944-L959), [Children.scala:59-66](https://github.com/apache/pekko/blob/v2.0.0/actor/src/main/scala/org/apache/pekko/actor/dungeon/Children.scala#L59-L66), [Children.scala:314-337](https://github.com/apache/pekko/blob/v2.0.0/actor/src/main/scala/org/apache/pekko/actor/dungeon/Children.scala#L314-L337) |
| Building `Props` | The head `Deploy` replaces only the dispatcher. The routee `Deploy` strips only the router configuration. The mailbox setting therefore stays on both. The head actor class is `RouterActor`. [ActorRefProvider.scala:739-743](https://github.com/apache/pekko/blob/v2.0.0/actor/src/main/scala/org/apache/pekko/actor/ActorRefProvider.scala#L739-L743), [Props.scala:187-198](https://github.com/apache/pekko/blob/v2.0.0/actor/src/main/scala/org/apache/pekko/actor/Props.scala#L187-L198), [RoutedActorCell.scala:37-41](https://github.com/apache/pekko/blob/v2.0.0/actor/src/main/scala/org/apache/pekko/routing/RoutedActorCell.scala#L37-L41), [RoutedActorCell.scala:157-162](https://github.com/apache/pekko/blob/v2.0.0/actor/src/main/scala/org/apache/pekko/routing/RoutedActorCell.scala#L157-L162) |
| Selection and validation | The provider calls `getMailboxType` for the head first and the routee second, using each dispatcher's configuration. An explicit mailbox takes precedence over the dispatcher's mailbox type. The provider verifies that the chosen queue meets both dispatcher and actor class requirements. [ActorRefProvider.scala:745-762](https://github.com/apache/pekko/blob/v2.0.0/actor/src/main/scala/org/apache/pekko/actor/ActorRefProvider.scala#L745-L762), [Mailboxes.scala:157-200](https://github.com/apache/pekko/blob/v2.0.0/actor/src/main/scala/org/apache/pekko/dispatch/Mailboxes.scala#L157-L200) |
| Pool and Group | A Pool spawns child actors from the routee `Props`. A Group builds an `ActorSelection` to existing actors by path. Pekko's provider still validates the assembled routee `Props` for a Group. [RoutedActorCell.scala:114-126](https://github.com/apache/pekko/blob/v2.0.0/actor/src/main/scala/org/apache/pekko/routing/RoutedActorCell.scala#L114-L126), [RouterConfig.scala:211-223](https://github.com/apache/pekko/blob/v2.0.0/actor/src/main/scala/org/apache/pekko/routing/RouterConfig.scala#L211-L223), [ActorRefProvider.scala:749-754](https://github.com/apache/pekko/blob/v2.0.0/actor/src/main/scala/org/apache/pekko/actor/ActorRefProvider.scala#L749-L754) |
| Capacity | A bounded mailbox reads capacity from the chosen mailbox configuration and falls back to `default-mailbox` for missing keys. Stash capacity resolves in order: explicit mailbox, each dispatcher, and `default-mailbox`. When the explicit name is `default-mailbox`, the dispatcher takes precedence. [Mailboxes.scala:276-283](https://github.com/apache/pekko/blob/v2.0.0/actor/src/main/scala/org/apache/pekko/dispatch/Mailboxes.scala#L276-L283), [Mailboxes.scala:314-321](https://github.com/apache/pekko/blob/v2.0.0/actor/src/main/scala/org/apache/pekko/dispatch/Mailboxes.scala#L314-L321), [Mailbox.scala:957-965](https://github.com/apache/pekko/blob/v2.0.0/actor/src/main/scala/org/apache/pekko/dispatch/Mailbox.scala#L957-L965), [Stash.scala:148-151](https://github.com/apache/pekko/blob/v2.0.0/actor/src/main/scala/org/apache/pekko/actor/Stash.scala#L148-L151) |

## Fraktor creation flow

`verify_configuration` and `try_spawn_router` previously dropped the explicit mailbox when resolving the head mailbox. Both now receive the mailbox name from the original `Props`. The head uses the `RouterHeadActor` factory and the head dispatcher while keeping the mailbox name in `Props`. Pool routees receive the `Props` returned by the existing `Props::without_router`. Routee actor requirements stay on those `Props`.

To share the head `Props`, add an internal method on `Props` that replaces the actor factory. Because a routed endpoint needs its mailbox upfront, pass the mailbox name from the original `Props` to queue creation. Queue type, capacity, and requirement checks use the mailbox selection from #696 and capacity resolution from #660.

For Group routers, this change covers only the head. An existing routee's configuration is decided when that actor is created. The provider validation difference for Group routee `Props` follows the #421 decision. No entry under [`docs/pekko-differences/`](../pekko-differences/) records it now.

## Capacity changes and regression tests

When the head dispatcher configures mailbox capacity 3 and stash capacity 5, and the explicit mailbox configures capacities 17 and 19, both the head and routees get `(17, 19)`. If the explicit mailbox does not set a stash capacity, the head and routees use their respective dispatchers' stash capacities. Changing the head's queue type and capacity may change management message ordering and the number of overflow messages sent to dead letters.

In the initial CI run for #834, both the top-level and parent-context tests observed `(17, 19)` instead of the previous expectation `(3, 5)`. Issue #837 updates both tests to the new contract and verifies that the same explicit mailbox reaches routees. [Initial CI for #834](https://github.com/fraktor-io/fraktor-rs/actions/runs/47195050823)

In Quint, router creation is modeled as a single step that applies the selection function from #696 to both the head and Pool routees. The model observes creation rejection, capacities, and delivery order of three messages. In Rust, each trace replays under both top-level and parent-context spawning. Because local Rust builds are paused, CI confirms both the initial RED state and the fixed results.

`quint run` with Quint 0.35.0 ran with seed `0x837`. The valid model completed 10 cases. All 4 negative controls returned `Invariant violated`.

| Negative control | First counterexample |
| --- | --- |
| `withoutHeadMailbox` | The head ignores the explicit control-aware mailbox and uses the dispatcher's FIFO queue with capacity `(3, 5)`. |
| `withoutHeadCheck` | The head dispatcher requires a bounded control-aware mailbox, yet a FIFO head is created. |
| `withoutRouteeDispatcherCheck` | A routee is created without meeting the control-aware mailbox required by the routee dispatcher. |
| `withoutRouteeActorCheck` | A routee is created without meeting the control-aware mailbox required by the routee actor. |

Run `python3 scripts/mailbox_selection_fixtures.py` to regenerate valid traces and counterexamples. Pass `--check` to compare regenerated output against committed fixtures. The Rust replay lives in [router_mailbox_selection_mbt_test.rs](../../crates/fraktor-actor-kernel/src/kernel/executor/router_mailbox_selection_mbt_test.rs).
