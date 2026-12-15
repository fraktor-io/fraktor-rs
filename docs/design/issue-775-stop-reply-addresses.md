# #775: Stopping reply addresses for `ask` and `ScatterGather`

English | [日本語](./issue-775-stop-reply-addresses.ja.md)

Passing the reply address of an incoming request to `ActorSystem::stop` or `ActorContext::stop` completes any unfinished request with `ActorKilledException("Stopped")`. Any actor watching that reply address receives `Terminated` once for the same address.

## Correspondence with Pekko v2.0.0

Upstream commit: `9fbd2283b1cf701c90a1223bf621942c191db61f`.

| Pekko | fraktor |
| --- | --- |
| `ActorSystemImpl.stop` stops direct guardian children with `StopChild` and calls `InternalActorRef.stop()` on all other refs. [ActorSystem.scala L970-979](https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala#L970-L979) | `ActorSystem::stop` goes through `SharedTables::stop_from_system`. Because a reply address has `/temp` as its parent, it proceeds to `SharedTables::stop`. |
| `ActorCell.stop` records its own child in `shallDie` and calls `InternalActorRef.stop()` on the target. [Children.scala L132-145](https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor/src/main/scala/org/apache/pekko/actor/dungeon/Children.scala#L132-L145) | `ActorContext::stop` goes through `SharedTables::stop_from_context`, updates the parent table, and proceeds to `SharedTables::stop`. |
| `PromiseActorRef.stop` attempts to complete the promise and drains watchers to send `DeathWatchNotification`. Completion uses `ActorKilledException("Stopped")`. [AskSupport.scala L654-678](https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor/src/main/scala/org/apache/pekko/pattern/AskSupport.scala#L654-L678) · [L711](https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor/src/main/scala/org/apache/pekko/pattern/AskSupport.scala#L711) | Standard `ask` stores the cause in `AskError::Failed` and sends `Status::failure` to `pipe_to`. `ScatterGather` sends `Status::failure` via `PendingReply::stop` (#772) and cancels the reply address deadline. Both notices set `existence_confirmed = true` and `address_terminated = false`. |

## Stop path

`ActorRef::for_temporary_reply` creates the reply address and registers its system-message target with `ActorRefKind::TemporaryReply`. `SharedTables::stop` sends `Terminate` directly to refs of this kind. The ref handles it whether called from the owning system or from a routee in another system. Public `stop` signatures are unchanged.

In standard `ask`, normal replies and `Terminate` share one completion path. Under the reply slot lock, check timeout and any existing result, record the first result, extract watchers and `pipe_to` targets, then release the lock before delivering messages. Results already completed by timeout or reply stay readable. In `ScatterGather`, `Terminate` reaches `ScatterGatherReply::close` (#772).

## Verification

`ask_reply.qnt` checks the ask result, `pipe_to` delivery count, and watch registration and notice counts after each operation's delivery completes. `scatter_gather_reply.qnt` adds stop actions for both public APIs and checks deadline cancellation alongside failure delivery and watch notices. Both specs verify that repeated stops or late replies do not change results or increase notice counts.

Rust integration tests exercise stopping through both public APIs for standard `ask` and `ScatterGather`. Rust MBT replays the Quint traces through the same public APIs, including replaying `ScatterGather`'s `ActorContext::stop` from a routee in another system.
