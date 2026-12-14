# Public `ActorSelection(anchorRef, path)` from an Arbitrary Anchor (#1306)

English | [日本語](./issue-1306-actor-selection-from-anchor.ja.md)

- Target issue: [#1306](https://github.com/fraktor-io/fraktor-rs/issues/1306) (split out from #1269)
- Upstream: Apache Pekko `v2.0.0`
- Cases to port: 6 unported cases in `ActorSelectionSpec.scala` (send messages directly, send messages with correct sender, drop messages which cannot be delivered, compare equally, print nicely, have a stringly serializable path). Forward to selection is already ported.

## 1. Upstream basis

| Item | Upstream | Behavior |
|---|---|---|
| `ActorSelection.apply(anchorRef, path: String)` | `actor/src/main/scala/org/apache/pekko/actor/ActorSelection.scala:180` | Passes `path.split("/+")` to the elements overload. |
| `ActorSelection.apply(anchorRef, elements: Iterable[String])` | Same `:188-201` | Drops empty elements, maps elements containing `?` or `*` to `SelectChildPattern`, `..` to `SelectParent`, and all others to `SelectChildName`. Takes neither `ActorSystem` nor `ActorContext`. |
| `deliverSelection` | Same `:208-262` | If elements are empty, calls `anchor.tell`. `..` uses `getParent`, and children are looked up from the anchor's cell. Unresolved paths after wildcard expansion are not sent to dead letters. |
| `InternalActorRef.getParent` | `actor/src/main/scala/org/apache/pekko/actor/ActorRef.scala` (`LocalActorRef.getParent = actorCell.parent`) | Even a stopped actor returns the parent that created it. It never returns a newer incarnation created later at the same path. |

## 2. Design

### 2.1 Public API

`ActorSelection::from_path(anchor: ActorRef, path: &str)` and `ActorSelection::from_elements(anchor, elements: impl IntoIterator<Item = impl AsRef<str>>)`. `from_path` splits on `/` and delegates to `from_elements`. Dropping empty elements produces the same element sequence as splitting on `/+`.

### 2.2 Looking up system tables from the anchor

In upstream, an anchor (`InternalActorRef`) holds its own provider. In fraktor, `ActorRef::system_tables()` (added in #1681) obtains a weak reference to the system's `SharedTables` from the anchor's target (mailbox executor, boundary gate, dead-letters owner, or router head), and `SharedTables::anchored_selection` constructs the selection. Because this uses the same construction path as string-path selection on the system, the boundary, gate, dead letters, and weak tree reference all belong to that system.

- No state is added to `ActorRef` or `SharedTables`. The selection holds only weak references, so it never extends system lifetime.
- When tables cannot be resolved (the system has terminated, or the ref has no tables), the selection is built with a no-op boundary and a closed gate. Equality, hashing, display, and `to_serialization_format` still behave as in upstream, and an empty-path send delivers directly to the anchor.

### 2.3 `..` on a stopped anchor

Because `ActorTree::parent_of` previously looked up the parent by path, recreating the parent of a stopped anchor caused `parent_of` to return the newer incarnation. Upstream `getParent` returns the parent that created the actor, and routes to dead letters if that parent has stopped. Each ref now stores the creating parent's key (ID and incarnation) at creation time (`ActorRef::with_parent`), and `parent_of` accepts the ref at the parent path only when it matches that key (#1952).

Initially this check compared ID ordering (since a parent is created before its child), but because IDs are allocated before path reservation, concurrent creation and termination across threads could slip past the check. Issue #1952 replaced it with an exact key match against the creating parent.

### 2.4 Empty anchor

The empty ref returned by `resolve_actor_ref` for a nonexistent path, along with dead letters, corresponds to upstream `EmptyLocalActorRef` (`DeadLetterActorRef` is its subclass). Because it has no cell, it does not walk the tree; `specialHandle` turns the selection into a `DeadLetter` (or replies `ActorIdentity(None)` for `Identify`). A selection with a non-empty path is sent to dead letters as unresolved with the anchor's path as recipient (`ActorRef::is_empty_local`).

### 2.5 Cell-less references

When a cell-less reference (such as an ask reply address or function reference) is used as the anchor, or encountered mid-path during a non-empty selection, the remaining elements are wrapped in an `ActorSelectionMessage` and delivered to that reference, matching the `case _` branch in upstream `deliverSelection` (#1919; distinguished by `ActorRef::has_cell`). The Quint spec is `crates/fraktor-actor/specs/selection_cellless_anchor.qnt` and the replay is `selection_cellless_anchor_mbt_test.rs`. Because routees chosen by a scatter-gather router are upstream routees (`ScatterGatherFirstCompletedRoutees`) rather than actor refs, they are passed as `Routee::Custom` and do not act as selection anchors (#2033).

## 3. Tests and specs

- Upstream cases: 6 cases in `crates/fraktor-actor/tests/actor_selection_spec.rs`.
- Unit tests: `crates/fraktor-actor-kernel/src/kernel/actor/actor_selection_test.rs` (`/` normalization, post-shutdown system, guardian and refs upgraded from weak refs, stopped anchor, recreated parent, router head).
- Spec: Added `makeSelectionFromRef`, `sendDirect`, `sendToParent`, and negative control `bugSendToParent` to `crates/fraktor-actor/specs/selection_incarnation.qnt`. Replay is in `selection_incarnation_mbt_test.rs`.
