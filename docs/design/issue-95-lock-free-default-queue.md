# Design: #95 A Default Mailbox Queue Whose Senders Take No Lock

English | [日本語](./issue-95-lock-free-default-queue.ja.md)

This is the design for the remaining part of [Issue #95](https://github.com/fraktor-io/fraktor-rs/issues/95): a send to an actor must not take a lock on the actor's queue. The upstream reference is Apache Pekko v2.0.0. It implements technique 3 of [the executor design, section 3.8](./issue-234-multithread-executor.md).

## 1. Cause

An earlier stage of the issue took the mailbox's gate off the path of a normal send (`SenderAdmissions`). Two words that every sender of a mailbox writes were left on its path:

- the lock of the queue, taken once per message;
- the count of admitted senders, written twice per message. A closing mailbox waits until this count is zero before it drains the queue.

The table counts operations per message for classic actors on the std executor. "Before" is main without this change and without the one of section 7. The table in section 10 starts from a main that already has the change of section 7, so the allocations differ there. An atomic update is a read-modify-write operation or an attempt at a compare-and-set. The counts come from instrumented builds. They do not depend on the load of the machine, except the second and the third row with four senders.

| Per message | Four senders: before | after | One sender: before | after |
|:---|---:|---:|---:|---:|
| Locks that a sender takes | 1 | 0 | 1 | 0 |
| Of these, locks held by another thread at that moment | 0.21 | 0 | 0 | 0 |
| Atomic updates of a sender | 6.7 | 3.3 | 6.1 | 3.0 |
| Allocations of a sender | 2 | 2 | 2 | 2 |
| Locks that the receiver takes | 5.2 | 5.1 | 5.2 | 5.1 |

These two rows were measured for classic and typed actors, each on the std and on the Tokio executor. The second row was 0.2 to 0.5 before and 0 after, and the third row was 6.7 to 8.7 before and 3.1 to 5.3 after.

Removing one of the two words is not enough. On Linux with four CPUs, four senders gain a third of the improvement when only the count goes, and nothing when only the lock goes, because the senders then meet at the count.

## 2. What Pekko does

- `UnboundedMailbox` is a `ConcurrentLinkedQueue`, so its senders take no lock (`Mailbox.scala:677-690`).
- `Mailbox.enqueue` does not look at the status (`Mailbox.scala:106`). A closed mailbox drains its queue to dead letters (`:354-370`, `:542-550`), and later sends go to the dead letter mailbox.
- `DefaultSystemMessageQueue` keeps system messages on a list with the latest message in front (`:487-527`). A sender puts its message in front with a compare-and-set. The consumer takes the whole list and reverses it. A mark in place of the front turns senders away once the mailbox is closed.

The queue here uses the third shape for normal messages.

## 3. The queue

`UnboundedQueue` has two parts.

| Part | Holds | Who writes it |
|:---|:---|:---|
| `incoming` (`LatestFirstEnvelopes`) | One word: nothing, the mark for closed, or the address of the latest node. Each node leads to the one before it | Senders, with one compare-and-set per envelope. The consumer, with one exchange per batch |
| `outgoing` (`VecDeque` of nodes in a `LockCell`) | The envelopes that the consumer has taken off `incoming`, in the order of arrival | Consumers only |

A consumer takes envelopes from `outgoing`. Once `outgoing` is empty, it takes everything that `incoming` holds. So the consumer meets the senders once per batch. The lock of `outgoing` stays because the members of a balancing team consume one queue together. A mailbox with a queue of its own never contends for it.

| Operation | What it does |
|:---|:---|
| Send | Makes a node for the envelope (section 7), links it to the front it sees, and makes it the front with a compare-and-set. If the front has changed, it links the node to the new front and tries again. If the front is the mark, the sender gets its envelope back |
| Dequeue | Takes the first node of `outgoing`, after a refill from `incoming` if `outgoing` is empty |
| Has messages | Reads the front. If it is no node, looks at both parts inside the lock of `outgoing`, so that a consumer cannot move the last envelope between the two reads |
| Count | Moves `incoming` to `outgoing` and returns the length, so that a later count does not walk the same nodes again |
| Drain | Puts the mark in place of the front and returns both parts. The queue stays closed |
| Put first (`unstashAll`) | Adds to the front of `outgoing`. A closed queue hands the envelopes back |

`SingleConsumerQueue` in its form without a bound now contains this queue. Typed actors use it by default. [Issue #60](https://github.com/fraktor-io/fraktor-rs/issues/60) added that mailbox type and left the shared lock-free component to whichever of the two issues built it first.

## 4. Closing without counting senders

A closing mailbox must not leave an envelope on a queue that nobody will read again. A queue now says how it keeps that rule with `MessageQueue::closes_on_drain`.

| `closes_on_drain` | A send without the gate | A close |
|:---|:---|:---|
| `true`: `UnboundedQueue`, and `SingleConsumerQueue` without a bound | Hands the envelope to the queue, whatever the status says. The queue accepts it or hands it back | Closes the status, then drains. It waits for no sender |
| `false` (the default): every other queue and every custom queue | Is admitted by the count first, as before | Seals the count, waits for the admitted senders, then drains, as before |

An envelope that reaches the queue before the drain is in what the drain returns. A sender that comes after the drain gets its envelope back. Both go to dead letters, so no message is lost and none is delivered twice. A sender that gets its envelope back from a closed mailbox never waits for room. A drained queue has room, so a sender that waited for it would try again forever.

A send between the closed status and the drain is accepted and then drained. Pekko behaves in the same way, because `enqueue` does not look at the status. The user sees the same dead letter in both cases.

A run looks at the status and then takes an envelope. If the status closes between the two steps, the run still takes that one envelope and hands it to the actor. Pekko's run does the same (`Mailbox.scala:283-284`), and so did the queue before this change.

The mailbox cannot check what a queue answers. A queue that says `true` and still takes an envelope after its drain loses that envelope, because nobody reads the queue of a closed mailbox. The documentation of `MessageQueue::drain` and `MessageQueue::closes_on_drain` says so.

Three mailboxes need more than this rule:

- **A balancing team.** The team shares one queue, and a member that closes does not drain it. So the queue stays open for the other members.
- **An attached actor.** `UnstartedQueue` keeps what is sent until the guardian builds the real queue. The mailbox can close before that, and then nobody drains the real queue. `UnstartedQueue` therefore drains the real queue before it takes over, if the mailbox has closed. A queue that closes on its drain then takes over closed.
- **A router's head.** Its normal sends stay inside the gate, as before.

## 5. Abnormal situations

| Situation | What happens |
|:---|:---|
| A sender stops between the link and the compare-and-set | Nobody else knows its node. Other senders, the consumer and a close go on. When the sender goes on, its envelope takes its place behind those that came before, or comes back to it from a closed queue |
| The front that a sender has seen leaves the queue, and another node gets its address. Its memory may have been freed, or the same message may have been sent again | The compare-and-set succeeds, and that is correct: the node at that address is the front now, and the sender's link leads to it. Section 6 explains why the link is an address and not a pointer |
| A queue is dropped with envelopes on it | The nodes leave the list first. Then each envelope is dropped once, also when the `Drop` of a payload panics |
| The last other handle on a message goes away while an envelope with that message waits in a box | The envelope stays in its box. A node never moves, and its address says where it lies (section 7) |
| The `Drop` of a payload sends to the same actor | A send takes no lock. The consumer drops nodes and envelopes only after it has left the lock of `outgoing`, and a drain returns the envelopes to its caller. So no lock is held while code of the user runs |
| A consumer panics | A run takes one envelope at a time. What is left stays in `outgoing` for the next run |

## 6. Memory order and addresses

- A sender publishes its node with a releasing compare-and-set, and the consumer takes the list with an acquiring exchange. Every write to the front is a read-modify-write operation. So the exchange also synchronizes with the senders of the earlier nodes, whose addresses it never reads from the front itself.
- After a send, the sender asks whether the mailbox needs a run. After a run, the runner lowers the scheduled bit and asks the same question. `can_be_scheduled` starts with a sequentially consistent fence, so at least one of the two sees what the other wrote. This fence was there before, for the read of the scheduled bit. The queue's lock used to order the two as well. Now the fence is all that does, so it must stay. Without it, loom finds a message on the queue of a mailbox that nobody runs (section 9).
- The front and the links are addresses (`usize`) with exposed provenance. A sender compares an address that it has seen with the front. The node at that address may be another one by then. A pointer that was made for the freed node must not be used to reach the new node, so the consumer makes its pointer from the address.
- The place for an envelope in a message has no atomic word of its own. Whoever writes there owns a handle on the message and has just read that there is no other one. Two facts make that enough, although the read synchronizes with nobody:
  - The owner of a handle can rely on a count of one. The value may be old, but it is not from before that handle was made. There was no other handle at that moment. A later one would be a copy of this handle, and its owner would see the copy in the count.
  - A thread that has just dropped another handle never touched the place. Whoever used the place earlier had the only handle at that time. So every other handle since then was copied later, and it came to its thread through a synchronizing hand-over.
- The code uses `portable_atomic` and `alloc` only. It needs a compare-and-set on `usize`, as the rest of the kernel does, and it compiles on targets where `portable_atomic` provides that operation.

## 7. One allocation per message

The queue needs a node per envelope. A box for each node is one more allocation than the old queue made. Alone, it made a single sender 8 to 10% slower. Two steps avoid it:

1. [Issue #2299](https://github.com/fraktor-io/fraktor-rs/issues/2299) put the payload of a message beside the count of its handles. A message was two allocations before and is one now.
2. The same allocation has a place for one envelope (`EnvelopePlace`). A send writes the envelope and its link there (`QueuedEnvelope`), so it allocates nothing beside the message.

Pekko does the second step for its system messages. The link is a field of the message, "to avoid extra allocations and overhead", and nobody may send one system message to two actors (`SystemMessage.scala:187-199`). Users of Pekko may send one normal message to several actors, and it has one place here. So the number of handles on the message decides where the node lies:

| Handles on the message at the send | The node lies in |
|:---|:---|
| One, which is the one in the envelope | The place in the message |
| More | A box of its own, as in the first version of this queue |

**The place has one user at a time.** The send owns the envelope, and with it the only handle. A handle is copied only from a handle, because a message never gives out a `Weak`. So nobody else can get one until the envelope has left the queue. The send reads the count and does not write it, so the decision costs no atomic update.

**Where a node lies is not stored.** The address of the node says it. If it is the address of the place in the envelope's own message, there is no box to free.

**A message that holds itself.** An envelope in the place of its message owns the handle that keeps that memory alive. The coding rules forbid cycles of `Arc`, and this is one for as long as the envelope waits. `QueuedEnvelope` always ends it. It owns the node as a `Box` does, and it moves the envelope out when somebody takes it and also when it is dropped. The list and the `VecDeque` of the queue own nothing but nodes, so dropping a queue drops every envelope on it. Tests count these drops, and Miri reports a leak.

**Cost.** The place adds 88 bytes to every message on a 64-bit machine, also to one that waits in a stash or that a user keeps. A message that goes through a queue needed them before too, in the box.

## 8. Rejected alternatives

The times in this table and in section 7 come from alternating runs on a machine that also did other work. They served to choose between designs and are not a claim about speed.

| Alternative | Reason |
|:---|:---|
| Keep the lock and remove only the count | A third of the gain |
| Remove the lock and keep the count | No gain. The senders meet at the count |
| A linked queue whose sender first swaps the tail and then links its node | A sender that stops between the two steps hides every later envelope from the consumer. The consumer would have to wait for it |
| An array or a list of segments | More unsafe code and more memory per actor. The front is not the bottleneck once the lock and the count are gone |
| A box for every envelope (the first version of this queue) | One more allocation per message, and 10% more instructions with one sender |
| Forbid sending one message to two actors, as Pekko does for system messages | Users of Pekko may do that with a normal message |
| A mark in the message that says whether its place is taken, so that one of several handles can use it | An atomic write per send and another one when the envelope leaves the queue |
| Move the taken envelopes into a `VecDeque<Envelope>` and free the nodes at once | The copy made the receiver 8 to 18% slower with four senders |
| Padding around the front or the processing flag | No gain beyond the variation between runs, and more memory per actor |
| Close every queue on its drain and delete the count | The other queues check a bound or a priority inside their lock, so they gain nothing now. A follow-up can do it and delete `SenderAdmissions` |

## 9. Proof

| What | Where |
|:---|:---|
| Model of the queue, with a stopped sender and reused addresses: the order, no envelope lost, closed for good. A look at whether the queue holds an envelope takes two steps, as in the code, and says no only if the queue was empty at some moment of it. Seven negative controls | `crates/actor/bundle/specs/unbounded_queue.qnt` |
| Model of the mailbox around it: sends during a close, the drain, a run that looks at the status and then takes a message, the reservation at the end of a run, a queue built late. Seven negative controls | `crates/actor/bundle/specs/mailbox_closing_queue.qnt` |
| Model of the move to a queue that the guardian has just built, with sends and a close between its steps. Three negative controls | `crates/actor/bundle/specs/unstarted_queue.qnt` |
| Model of the place in a message: never two envelopes in it, its memory lives as long as the envelope, no box without need. Four negative controls | `crates/actor/bundle/specs/queued_envelope.qnt` |
| Replays of the four models on the real queue, the real mailbox and real messages | `unbounded_queue_mbt_test.rs`, `mailbox_closing_queue_mbt_test.rs`, `unstarted_queue_mbt_test.rs`, `queued_envelope_mbt_test.rs` |
| Replays of the count, now on a bounded queue | `mailbox_send_admission_mbt_test.rs` |
| The memory orders. loom runs the real queue and the real mailbox through every order of a send against a take, a count, a close and the end of a run, with the older values that a load may return. It finds a failure when the fence, every `Acquire` or every `Release` is left out | `tools/kernel-loom-tests` (`default_queue.rs`, `wake_up.rs`), in the job `check` of CI |
| A send takes no lock. A stopped sender holds up nobody. Racing senders, a consumer and a drain lose nothing | `message_queue_test.rs`, `unbounded_queue_test.rs`, `mailbox_test.rs` |
| A send of a new message allocates once, and a send of a message with another handle twice | `message_allocation_test.rs` in the actor bundle |
| The unsafe blocks of the queue and of `QueuedEnvelope` | Miri, by hand, with permissive provenance |

These checks have limits:

- In the models, every thread sees the latest value. So they say nothing about memory orders. loom covers these, for the few threads and messages of each of its models.
- loom does not know every execution that the language allows. Its documentation lists what it leaves out.
- CI does not run Miri, so a later change to the unsafe blocks needs another run by hand. Miri also warns that it can miss a wrong pointer when the code makes pointers from addresses, as this queue does.

The change moves no decision into or out of a `*-domain` crate, so there is no Lean target for it.

## 10. Measured result

Section 1 counts what a sender does. This table counts what the whole process does for one operation of the repository's comparison benchmark (`benchmarks/actor-compare`). fraktor runs classic actors on the std executor. "Before" is main without this change only. It already stores a message in one allocation (section 7).

| | Before | After | Actix | Ractor |
|:---|---:|---:|---:|---:|
| **Ping-pong, one round trip** | | | | |
| Locks | 40 | 28 | 0.1 | 0.1 |
| Atomic updates | 154 | 130 | 41 | 67 |
| Allocations | 4 | 6 | 4 | 2 |
| Instructions | 14,687 | 14,151 | 3,523 | 6,046 |
| **Four senders, one message** | | | | |
| Locks | 5.3 | 4.1 | 0 | 0 |
| Locks, by a sender | 1.1 | 0 | 0 | 0 |
| Atomic updates | 29 | 25 | 5.4 | 14.6 |
| Atomic updates, by a sender | 7.4 | 3.5 | 4.4 | 7.4 |
| Allocations | 1.2 | 2.2 | 2 | 1 |
| Instructions | 3,523 | 3,565 | 1,085 | 1,726 |
| **One sender, one message** | | | | |
| Locks | 5.2 | 4.1 | 0 | 0 |
| Locks, by a sender | 1 | 0 | 0 | 0 |
| Atomic updates | 28 | 25 | 5.1 | 14.4 |
| Atomic updates, by a sender | 6.1 | 3 | 4.1 | 7.3 |
| Allocations | 1.2 | 2.2 | 2 | 1 |
| Instructions | 3,267 | 3,495 | 1,067 | 1,693 |

- Every column comes from the same method. A compiler pass replaces each atomic operation with a call that counts it. This leaves out the operations inside the precompiled standard library. Instructions come from the processor's counter and a normal release build.
- Locks include the kernel's, the standard library's and those of `parking_lot`, which Actix and Ractor use through Tokio.
- With four senders, the number of repeated attempts at a compare-and-set changes with the run. So the atomic updates of a sender differ a little from those in section 1.
- With this change, a sender makes fewer atomic updates than a sender in Actix or Ractor. The receiver makes about 22 per message, against 1 in Actix and 7 in Ractor. The rest of the difference in these counts is there, and this change does not touch it.
- Fewer atomic updates do not mean a cheaper send. The counts leave out the work inside the allocator. The sender's thread allocates the node and the receiver's thread frees it, which costs many allocators more than a free on the same thread.
- The node is one more allocation per message. The change of section 7 had saved one, so a message has as many as before both changes. The node holds the envelope, which used to be in a slot of a buffer that the queue uses again, so a message now allocates 179 bytes instead of 91.
- With one sender, a message takes 7% more instructions than before, because of the node. It takes 6% fewer than before both changes. For typed actors on the std executor, a message from one sender takes 4.5% more (3,626 before, 3,788 after), and a ping-pong round trip takes 3.5% more (14,262 before, 14,757 after).

The run times were compared in [seven alternating rounds](https://github.com/fraktor-io/fraktor-rs/issues/101#issuecomment-7971186331), on a machine that also did other work. In 15 of 16 comparisons, the gap to main was smaller than the spread of the rounds. So this change claims no speedup.
