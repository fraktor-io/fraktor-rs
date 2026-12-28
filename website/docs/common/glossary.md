# Glossary

English | [日本語](glossary.ja.md)

This glossary defines the core domain and runtime terms used across `fraktor-rs` documentation.

## Actor

An isolated unit of concurrent computation that encapsulates private state and communicates only by asynchronous message passing. An actor processes one message at a time from its mailbox, can spawn child actors, and can change its behavior for subsequent messages.

## ActorPath

A hierarchical address identifying an actor's location in an actor system tree (for example, `pekko://system/user/greeter`), optionally paired with a unique incarnation UID. An `ActorPath` names a location even before an actor is created or after it terminates.

## ActorRef

A lightweight, cloneable handle for sending messages to a specific actor incarnation without exposing direct references to its internal state. In `fraktor-actor-typed-kernel`, `ActorRef<T>` restricts sent messages to type `T` at compile time.

## ActorSystem

The root container and runtime coordinator that owns the actor hierarchy, dispatchers, scheduler, dead-letter channel, and execution host. Every actor belongs to an `ActorSystem` and is created under either the system guardian or the user guardian.

## Artery / Remote

Artery is Pekko’s remoting protocol. `fraktor-remote-kernel` handles framing and handshakes without opening sockets. The `fraktor-remote` bundle supplies TCP, clocks, and timers through the standard library or Tokio.

## Backpressure

A demand-driven flow-control mechanism in reactive streams where downstream stages signal how many elements they can accept before upstream stages emit them. Backpressure prevents fast producers from overwhelming slow consumers or exhausting memory.

## Behavior

The typed message-handling state machine of an actor in `fraktor-actor-typed-kernel` (`Behavior<T>`). Handling a message returns the next `Behavior<T>`—such as `Behaviors::same()`, a new behavior representing a state transition, or `Behaviors::stopped()`.

## Dispatcher

The scheduling component that assigns mailbox processing work to threads or execution contexts provided by the host runtime. Dispatchers control concurrency, throughput per turn, and isolation between groups of actors.

## Domain Primitive

A small, self-validating value type in a `*-domain` crate that encodes business or protocol invariants directly in Rust's type system (for example, validated paths, bounded counters, or `u16` network ports). Domain primitives have zero external dependencies and are verified in Lean 4 via Aeneas.

## Guardian

A top-level actor created automatically when an `ActorSystem` starts. The user guardian supervises application actors created at the root of the system; the system guardian supervises internal runtime actors.

## Mailbox

The per-actor message queue that buffers incoming user messages and high-priority system messages until the dispatcher schedules the actor to process them sequentially.

## Materializer

The runtime engine that turns a declarative stream `Graph` (`Source`, `Flow`, and `Sink` blueprints) into a live, running stream execution backed by actors and returns the graph's materialized values.

## Persistence plugin

An implementation of a storage contract in `fraktor-persistence-port`. For example, a journal stores events and a snapshot store saves a point-in-time view of state.

## Port / Adaptor

The architectural boundary separating `no_std` runtime kernels from host environments. `*-port` crates define narrow trait interfaces (execution host, clock, spawner, codec, transport), and `*-adaptor-*` crates supply concrete implementations for `std`, Tokio, or specific compression libraries.

## Stash

A bounded buffer inside an actor that temporarily holds incoming messages while the actor is in a state that cannot process them yet (such as waiting for initialization). Changing behavior does not replay the buffer. The actor must call `unstash_all`, or the typed `StashBuffer::unstash` for a bounded number of messages, to process buffered messages in arrival order. Until then the messages stay buffered, with one exception. When a classic actor restarts, the runtime returns its stash to the mailbox without an explicit `unstash_all` call, as Pekko does.

## Stream

A composable, backpressured data-processing pipeline built from `Source` (one output), `Flow` (one input and one output), and `Sink` (one input) stages in `fraktor-stream-kernel` and `fraktor-stream`.

## Supervision

The hierarchical fault-tolerance strategy in which a parent actor decides how to handle a child actor's failure—typically by resuming, restarting, stopping the child, or escalating the failure upward.

## Related pages

- [Overview](overview.md) — Core goals and workspace crate map.
- [Architecture](architecture.md) — Layer responsibilities and dependency direction.
- [Pekko Differences](pekko-differences.md) — Compatibility policy and Rust adaptations.
