# #102: what spawning and stopping one actor costs

English | [日本語](./issue-102-spawn-stop-cost.ja.md)

[Issue #102](https://github.com/fraktor-io/fraktor-rs/issues/102). The counts were taken on the sources of commit `3b3f0b1e9`. Upstream is Apache Pekko v2.0.0 (`9fbd2283b1cf701c90a1223bf621942c191db61f`).

## Conclusion

Starting and stopping an actor is slow because of the fixed work each actor causes. It is not a scan: the work per actor stays nearly the same from 10 to 50,000 siblings.

The three largest costs overlap, because the first one counts by owner and the other two by kind of instruction:

1. **Tables that index each child: 33 % of the samples.** One child is recorded in the actor tree, in the child table of its parent and in the actor table. The tree alone does 26 map operations for one actor.
2. **Taking locks: 22.5 % of the samples.** One actor takes a lock 141 times from its creation to its end, 16 of them spin locks that the kernel makes itself.
3. **Allocating and copying memory: 21.7 % of the samples.** One creation allocates 47 times and asks for 7 KB.

The work lands in stages, one pull request each, the largest gain first. [Stage 1](#stage-1-one-map-per-parent-in-the-actor-tree) keeps a child in one map of the actor tree instead of four maps and two sets. [Stage 2](#stage-2-one-map-in-the-child-table-boxed-actor-entries) does the same for the child table of a parent and boxes the entries of the actor table. [Stage 3](#stage-3-fewer-sections-on-the-central-state) stops asking the shared state for what the actor already knows. [Stage 4](#stage-4-fewer-allocations-in-a-creation) allocates only what a new actor needs. [Stage 5](#stage-5-choose-the-mailbox-of-an-actor-once) chooses the mailbox of an actor with one look at the shared state. [Stage 6](#stage-6-fewer-looks-when-an-actor-starts) joins two sections in the start of an actor and shortens the comparison of names. The first four stages take 37 % of the instructions, 57 % of the allocations and 55 % of the allocated bytes away. Stages 5 and 6 together take away 10 % of the instructions that are left then.

## How it was counted

The machine was busy with other work, so the analysis uses numbers that the load does not change. A small program outside this repository runs the path of `spawn_lifecycle` in [`benchmarks/actor-compare`](../../benchmarks/actor-compare/README.md) on the classic API with the std host. One parent creates 1,000 children, each child gets one message, and then each child gets a message on which it stops itself. The program uses one worker thread and counts:

- allocations, with a counting global allocator
- lock takes, with a counting `LockFactory`, which does not see the spin locks that the kernel makes itself
- tasks handed to the thread pool, with a counting `DispatcherExecutorFactory`
- instructions and cycles, as the operating system reports them for the process
- how often each source line runs, with the coverage counters of the compiler

The shares of the time come from 3,212 stack samples of the worker thread. They tell where the time goes. They are not a speed measurement.

## What one actor costs

| Per actor | Creation | One message | Stop |
|:--|--:|--:|--:|
| Allocations | 47.4 | 4.2 | 6.2 |
| Allocated bytes | 6,980 | 370 | 2,154 |
| Lock takes | 49 | 19 | 57 |
| Map and set operations | 72 | 4 | 55 |
| System messages | 2 (`Create`, `Supervise`) | 0 | 2 (`Terminate`, `DeathWatchNotification`) |
| User messages | 0 | 1 | 1 |
| Mailbox runs of the actor | 1 | 1 | 1 |
| Wakeups (tasks handed to the thread pool) | 1 | 1 | 1 |
| Instructions | 49,300 | 9,000 | 39,400 |

The stop column includes the user message that asks for the stop. The parent handles `Supervise` and `DeathWatchNotification` in batches, so its own runs do not show per actor.

The number of siblings hardly matters:

| Children of the parent | Instructions per creation | Instructions per stop |
|--:|--:|--:|
| 10 | 53,900 | 41,900 |
| 100 | 46,900 | 37,800 |
| 1,000 | 50,000 | 39,500 |
| 10,000 | 52,900 | 41,600 |
| 50,000 | 54,500 | 43,500 |

### Where the time goes

| Part | Share of the samples |
|:--|--:|
| Actor tree (`live_actors.rs`) | 16.8 % |
| Child table of the parent and insertion into the actor table | 6.7 % |
| Removal from the actor table | 5.0 % |
| Removal from the child table of the parent | 4.7 % |
| Short sections on the central executor state | 18.1 % |
| Mailbox gate and mailbox run | 11.7 % |
| Run queue and thread pool tasks | 10.6 % |
| User message frame | 6.9 % |
| Dispatcher and mailbox configuration lookups | 4.2 % |
| System message frame | 3.9 % |
| Building the mailbox | 3.0 % |
| Everything else | 8.4 % |

### Map and set operations

One actor causes 131 operations on maps and sets. The settings are cheap to look up, because their maps hold a few entries at most. The other tables hold an entry for every actor or every child.

| Table | Creation | One message | Stop |
|:--|--:|--:|--:|
| Dispatcher and mailbox settings | 25 | 0 | 0 |
| Actor table | 21 | 0 | 19 |
| Actor tree | 12 | 0 | 14 |
| Receive timeouts | 5 | 0 | 8 |
| Child table of the parent | 3 | 0 | 7 |
| Run queue and thread pool | 5 | 4 | 5 |
| Others | 1 | 0 | 2 |
| Total | 72 | 4 | 55 |

### Lock takes

The state that all actors of a system share is behind one lock. It is the lock an actor takes most:

| Lock | Creation | Stop |
|:--|--:|--:|
| Central state of the executor | 33 | 37 |
| Gate of a mailbox | 7 | 6 |
| Message queue of a mailbox (two locks, one inside the other) | 6 | 9 |
| Run queue | 2 | 3 |
| Actor tree | 1 | 2 |

The spin locks that the kernel makes itself come on top. They guard the dispatcher pools and the hook that catches a panic. The coverage counters show 6 takes for the creation, 4 for the message and 6 for the stop.

These places take a lock at least three times for one actor:

| Place | Creation | Stop | What it does |
|:--|--:|--:|:--|
| `stash_state` | 6 | 5 | Asks whether the actor waits for its children, three times for each system message |
| `has_messages` and `dequeue` of the message queue | 6 | 4 | Look for the next message of a run |
| `try_enter` and `leave` | 4 | 4 | Mark the start and the end of a run, each of them twice |
| `has_entry` | 2 | 3 | Asks whether the actor is still in the actor table |
| `system_enqueue` | 2 | 2 | Puts a system message into a mailbox |
| `spawn_child` | 4 | 0 | Checks the parent and the configuration, and draws the name of the child |
| `release_cell` | 2 | 1 | Puts the actor back into its mailbox after a run |
| `debug_settings` | 2 | 1 | Asks whether debug events are published |

About 45 more places take a lock once or twice.

## Candidates

The share of a part is the most its removal can gain. "Models" says what the rules for changed state logic require.

| Change | Expected gain | What it touches | Models |
|:--|:--|:--|:--|
| **1. One map per parent in the actor tree** | About 10 % (the tree falls from 17 % to 7 % in a prototype) | Name uniqueness, `ActorSelection`, `children()`. The same names, order and time of release | None: only the representation changes. The replays of `child_name_reservation.qnt` and `selection_incarnation.qnt` cover it |
| **2. One map in the child table, smaller actor table entries** | About 10 % | Supervision and the stop order read the child table. The same children in the same order | None while only the representation changes |
| **3. Fewer sections on the central state** | Up to 10 %, more with several worker threads, because they wait for the same lock | Suspended system messages, the wait for children, the end of an actor | None where a check only moves before the lock. A flag that moves out of the lock needs a Quint model, a replay with a negative control and, in a domain crate, a Lean proof |
| 4. Configuration lookups once per recipe | Up to 4 % | Which dispatcher and mailbox an actor gets | None if the settings cannot change after the start, which is still to be shown |
| Not chosen: start the actor in the run of its parent, without a pool task for `Create` | One wakeup and one mailbox run per creation | The thread that runs `pre_start`, and the order between a parent and its new child. Upstream schedules the mailbox of the child (`dungeon/Dispatch.scala`) | It would change what users can observe |

The first three do not change what a user can observe, so they come first, in the order of their gain. No shortcut around supervision, DeathWatch or the stop order is part of any stage.

Three costs belong to other work and stay out of this issue: the cost of one lock take (`kernel/sync`), the thread pool and its queue ([#118](https://github.com/fraktor-io/fraktor-rs/issues/118)), and the default mailbox queue ([#95](https://github.com/fraktor-io/fraktor-rs/issues/95)).

## Stage 1: one map per parent in the actor tree

### Before

The tree held each actor twice: in a slot for the lookup by exact path at its own node, and in a list at the node of its parent. The list had a map of entries by number, and for each of the two kinds of child a map by name and a map by handle, each to a set of numbers. One actor cost 26 map and set operations, 5 scans of the list of roots and 3 lock takes.

### After

Every handle is registered at the node of its own path, and nowhere else. A node keeps its handles, the oldest first, and one map of the nodes below it by name. This is how the `TreeMap` of a `ChildrenContainer` holds the children (`dungeon/ChildrenContainer.scala:120`).

- The map key is the path of the child, compared by its last element (`ElementName`). No name is copied.
- The parent and the name of a handle come from its path. The callers no longer pass them, so they cannot disagree with it.
- The slot for the lookup by exact path is gone. A stopped actor left it when its mailbox closed, but stayed in the list of its parent until the parent handled the end. Every reader looked in both places. `parent_of` alone preferred the slot, for a handle that records no creator. The guardians and dead letters are the only such handles, and the root guardian is the one cell at the path of their parent. So the slot never changed an answer.

### Why nobody can see a difference

| Behavior | Before and after |
|:--|:--|
| A name is taken from the creation until the parent has handled the end of the child | A cell at the path refuses a second one. `remove_cell` frees the name at the same places as before |
| `children()` lists the children by name | The map is ordered by the text of the name. Equal names, which only a creation without a reservation can cause, stay in the order of registration |
| A function reference does not take a name from an actor | A node keeps the kind of each handle. Only cells count for the reservation, and `child(name)` finds a cell first |
| A path finds the incarnation it means | A handle is found by its key at its path, so a later actor with the same name is not taken for it |
| Stop order and DeathWatch | They do not read the tree, except for the question whether a child is left, which the node answers from a count |

The tests for these rules were written first and pass on the old tree and on the new one. The replays of `child_name_reservation.qnt` and `selection_incarnation.qnt` pass unchanged. No Quint model was added, for the reason given in [#753](./issue-753-top-level-actor-waves.md#why-no-quint-spec-was-added): every operation gives the same elements in the same order and removes the same entries.

### Result

The same program ran before and after the change, in five alternating pairs of 30 rounds. These are the medians for 1,000 children:

| Per actor | Before | After | Change |
|:--|--:|--:|--:|
| Map and set operations of the tree | 26 | 5 | −81 % |
| Instructions of one creation | 49,400 | 44,900 | −9 % |
| Instructions of one stop | 39,500 | 35,000 | −11 % |
| Instructions of the whole life | 97,900 | 88,900 | −9 % |
| Allocations of one creation | 47.4 | 43.0 | −9 % |
| Allocated bytes of one creation | 6,980 | 6,410 | −8 % |
| Lock takes of the whole life | 125 | 124 | −1 % |

The instructions of one version differ by less than 1 % from run to run. The whole life takes 4 % fewer instructions with 10 children and 10 % fewer with 10,000. This note claims no gain in time, because the machine was busy.

## Stage 2: one map in the child table, boxed actor entries

### Before

The child table of a parent kept each child in three maps: the records by name and number of creation, the key of a record by handle, and the number of children by name. One child cost 10 map and set operations and five copies of its name.

The actor table held its entries by value. An entry has 632 bytes, and a node of the map holds up to 11 of them, so adding or removing one actor moved the entries of others. The end of each actor also rebuilt the list of the parents that have no entry in that table, although the actor is rarely one of them.

### After

- The child table is one map from a name to the children that hold it, the oldest first. A child is found under the name in the path of its handle, and then by the key of the handle. `NormalChildrenContainer` does the same (`getByRef`, `dungeon/ChildrenContainer.scala:127-130`). The key is the `ElementName` of stage 1, so no name is copied.
- The actor table keeps each entry in a box. Adding and removing an actor moves pointers.
- The end of an actor takes its own entry out of the list of parents and leaves the others in place.

### Why nobody can see a difference

| Behavior | Before and after |
|:--|:--|
| A parent asks, restarts and stops its children by name | The map is ordered by the text of the name. Equal names stay in the order of creation |
| A handle of an earlier child with the same name finds nothing | The key of the handle is compared after the name |
| A name is in use while a child holds it | A name leaves the map together with its last child |
| The restarts a child has used and the strategy it was started under | They stay in the record of the child |
| Values are dropped outside the lock | The record, the entry and the parents still leave the lock before they are dropped |

The tests of the child table pass on the old table and on the new one. The replays of `child_order.qnt`, `constructor_children.qnt`, `selection_incarnation.qnt` and of the supervision models pass unchanged. No Quint model was added, for the same reason as in stage 1.

### Result

Measured like stage 1, with stage 1 as the version before. These are the medians for 1,000 children:

| Per actor | Before | After | Change |
|:--|--:|--:|--:|
| Map and set operations of the child table | 10 | 5 | −50 % |
| Instructions of one creation | 44,700 | 41,200 | −8 % |
| Instructions of one stop | 35,000 | 30,400 | −13 % |
| Instructions of the whole life | 88,600 | 80,500 | −9 % |
| Allocations of the whole life | 53.3 | 49.0 | −8 % |
| Allocated bytes of the whole life | 8,950 | 7,370 | −18 % |

The whole life takes 6 % fewer instructions with 10 children and 10 % fewer with 10,000. The number of lock takes stays the same. This note claims no gain in time here either.

## Stage 3: fewer sections on the central state

### Before

The central state was behind its lock 33 times for one creation, 6 times for one message and 37 times for one stop. One take of the lock costs about 100 instructions while no other thread wants it. With several worker threads each take also waits for the others. Of the 70 sections for a creation and a stop, 32 told the runtime nothing new. The cell of the actor already knew the answer, the same run had asked a moment before, or the answer never changes.

### After

| Question | Before | After |
|:--|:--|:--|
| Does the actor wait for its children? | Three times for each system message | To set a message aside, only for the kinds this can happen to: `Suspend`, `Resume`, `Recreate` and `Failed`. To replay what was set aside, only while the cell keeps something |
| Is the actor still in the actor table? | After each system message | Only when another system message is left |
| Does a hook of the actor run? | Counted in the central state | Counted in the record that the cell shares with its entry, as a message already was |
| Which receive timeout did the actor set? | Looked up once at the start and twice at the end | Looked up only when the same record says that the actor set one |
| Are debug events published? | Read from the central state | A field that is set when the system is built and never changes |
| Which callbacks wait for the end of the actor? | One section to queue them, one to drive the queue | The queue is driven only when something waits |
| What did the parent keep of a child that ended? | Three sections: whether it is a child, its record, the strategy for the hook | One section |

The end of an actor no longer searches the watches of the function references. Only a function reference is a watcher there, and it clears its own watches when it ends.

The six sections of each thread pool task are not part of this stage. They are the subject of [#94](https://github.com/fraktor-io/fraktor-rs/issues/94), because every message pays for them. [#2304](https://github.com/fraktor-io/fraktor-rs/pull/2304) has since taken four of them away. The counts below are from before that.

### Why nobody can see a difference

| Behavior | Before and after |
|:--|:--|
| A parent that waits for its children handles the messages it set aside later, in the order of their arrival | Only the run of a cell sets messages of that cell aside. The same four kinds are set aside in the same states |
| What was set aside ends with the actor, and the rest of the batch goes to dead letters | The question for the entry stays wherever a message is left |
| A subscriber that resolves the path of an actor finds it alive while a hook of the actor runs | The answer comes from both counts, as before |
| An actor whose hook outlasts a fatal end of the system counts as alive | An end that takes the actor table away while another context still runs an actor keeps the records. Before, such an actor counted as ended when the end was done, although its hook still ran |
| The hook for a terminated child runs with the strategy of the parent, and not for a parent that never started | The strategy leaves the lock in the section that removes the child. Only the run of the parent can replace it |
| Debug events follow `pekko.actor.debug` | The value comes from the setup of the system, as before. Nothing is published before the event stream is installed |

No Quint model changes. The stage changes where the runtime reads these answers. It adds no state and no step that another thread could see in between. The replays of the models for supervision, DeathWatch, receive timeouts, messages set aside and the end of a system run against the changed code.

### Result

Measured like stage 2, with stage 2 as the version before. These are the medians for 1,000 children:

| Per actor | Before | After | Change |
|:--|--:|--:|--:|
| Lock takes of the central state, whole life | 76 | 44 | −42 % |
| All lock takes of the whole life | 124 | 92 | −26 % |
| Instructions of one creation | 41,300 | 36,200 | −12 % |
| Instructions of one message | 8,970 | 9,000 | 0 % |
| Instructions of one stop | 30,300 | 25,000 | −18 % |
| Instructions of the whole life | 80,600 | 70,200 | −13 % |
| Allocations of the whole life | 49.0 | 45.0 | −8 % |
| Allocated bytes of the whole life | 7,340 | 5,290 | −28 % |

A creation now takes the central lock 19 times and a stop 19 times. A message still takes it 6 times, all of them in the thread pool task. The bytes fall because a system message that comes alone no longer goes through a queue of its own. The whole life takes 11 % fewer instructions with 10 children and 14 % fewer with 10,000. This note claims no gain in time, because the machine was busy.

## Stage 4: fewer allocations in a creation

### Before

After stage 3 the allocator is the largest cost of a creation. An instruction profile on Linux gives it 26 % of the instructions, more than the locks (8 %) and the work inside the central sections (12 %) together. One creation allocates 37.6 times. 20 of these allocations hold nothing that the actor needs:

| Place | Allocations | What they hold |
|:--|--:|:--|
| Resolving the name of the dispatcher, seven times for one creation | 7 | A list of the names seen so far, which stops a cycle of aliases. Most names are not an alias |
| Looking up the deployment for the path | 5 | A copy of the path as text, even in a system without deployments |
| The two routes for what the mailbox turns away | 4 | The same two functions for every actor |
| Drawing the name of an unnamed child | 2 | A first buffer that is too small, and a copy of the name for the path |
| Queueing the first system message | 1 | Room for four messages (768 bytes), although `Create` comes alone |
| The path in the handle of the actor | 1 | A shared pointer to a path that is a shared pointer itself |

The creation also sends `Supervise` to the parent, which wakes it, takes the central lock twice and in most cases finds nothing to do. The parent has work only when the child still waits for its start, or when lifecycle events are logged.

### After

- The list against alias cycles is filled only when a name is an alias.
- The lookup of a deployment borrows the names of the path, and a system without deployments answers at once.
- A system builds the two routes once, and its mailboxes share them.
- The name of an unnamed child is written into one buffer, and the path takes that buffer over.
- The queue of system messages keeps its first message in place and allocates only for a second one. (Since #2439 there is no such queue. Each system message has one allocation of its own, as in Pekko, where the message is its own list node.)
- A handle holds its path directly.
- The parent of a started child gets `Supervise` only when lifecycle events are logged or the parent has closed, and it gets it before the child starts. A child that waits for its start is announced as before.

### Why nobody can see a difference

| Behavior | Before and after |
|:--|:--|
| An alias that leads to itself, and a chain of more than 20 names, are refused | The same names are compared. The first name is compared by itself instead of through the list |
| A deployment applies to its path, with wildcards | The same names reach the same lookup |
| A message for a stopped actor goes to dead letters, also after the end of the system | The shared route keeps what each route kept before: the state of the dead letters and their handle |
| System messages are handled in the order they arrive, and `Create` first | A test compares the queue with a plain double-ended queue for every sequence of six steps |
| A panic in one system message leaves the later ones in the mailbox, in order | The rest of the batch goes back in front of the queue, as before |
| `now supervising` is published when lifecycle events are logged | The parent gets `Supervise` in that case |
| A child that is created under a parent that has just stopped leaves `Supervise` in the dead letters | `Supervise` is sent to a parent whose mailbox is closed |
| The parent starts a child that was created from outside | This child still waits for its start, so the parent gets `Supervise` |

Upstream sends `Supervise` with `async = false` for a started child (`dungeon/Dispatch.scala:110-113`). Its parent then only logs the child, because `handleSupervise` does nothing unless `async` is true (`ActorCell.scala:712-733`).

One difference can be seen, and it removes a deviation from upstream. Upstream queues `Supervise` while it builds the child (`ActorRef.scala:343`) and starts the child afterwards (`dungeon/Dispatch.scala:130-134`). The kernel did this the other way around. A child on the calling thread runs inside its own start. When it ended there, or stopped its parent there, the parent could close before `Supervise` came, and `Supervise` was a dead letter that upstream never has. The kernel now looks at the parent and sends before the start. A parent that is open at that moment waits for the child before it closes, so nothing can overtake the look.

`child_announcement.qnt` is a new Quint model of this rule. It follows each creation twice, with the rule of the kernel and with every parent told as upstream does, and its invariant states that the two never differ. The replay runs it against a real system, with three negative controls: the announcement after the start, a parent that logs and is not told, and a closed parent that is not told.

No other model changes. The queue, the routes, the names and the lookups give the same answers in the same order. The other models that contain `Supervise` cover the children that wait for their start (`top_level_attach.qnt`) and the log of the parent (`death_watch_debug.qnt`), and both are replayed against the changed code.

### Result

Measured like stage 2, with stage 3 as the version before. These are the medians for 1,000 children:

| Per actor | Before | After | Change |
|:--|--:|--:|--:|
| Allocations of one creation | 37.6 | 17.6 | −53 % |
| Allocated bytes of one creation | 4,510 | 3,420 | −24 % |
| Instructions of one creation | 37,000 | 27,100 | −27 % |
| Instructions of one message | 9,120 | 9,120 | 0 % |
| Instructions of one stop | 25,300 | 25,100 | −1 % |
| Instructions of the whole life | 71,500 | 61,400 | −14 % |
| Allocations of the whole life | 45.0 | 25.0 | −44 % |
| Lock takes of the whole life | 92 | 87 | −5 % |

A creation now takes the central lock 16 times. Two of the takes that are gone were the handling of `Supervise` in the parent, the third built a route. The whole life takes 12 % fewer instructions with 10 children and 14 % fewer with 10,000. These counts, too, are from before [#2304](https://github.com/fraktor-io/fraktor-rs/pull/2304) and [#2312](https://github.com/fraktor-io/fraktor-rs/pull/2312). With both, a creation takes the central lock 12 times and a stop 15 times, and the whole life takes 58,300 instructions and 23 allocations. This note claims no gain in time, because the machine was busy.

## Stage 5: choose the mailbox of an actor once

### Before

After stage 4 a creation takes the central lock 12 times. Two of these belong to the task of the thread pool that runs the child, and three to the run of the child itself. The other seven have one purpose each:

| Takes | Purpose |
|--:|:--|
| 2 | Ask whether the parent stops, and whether the user guardian is down when it is the parent |
| 1 | Draw the name of an unnamed child |
| 1 | Look for a deployment for the path, and for the dispatcher of the parent |
| 1 | Verify that the settings define the dispatcher and the mailbox of the recipe |
| 1 | Choose the queue and the limits of the mailbox, and the executor that runs it |
| 1 | Enter the child in the actor table and in the child table of its parent |

Some of this work is done twice. The verification finds the dispatcher and the mailbox and drops both, and the next section finds them again. The two resolve the name of the dispatcher seven times together. The last section looks the parent up three times.

### After

- One section refuses the child of a parent that stops, draws the name, looks for a deployment and verifies the recipe. The verification hands over what it found: the queue, the limits and the executor. The mailbox is built from that. For a router this is the mailbox of its head. The mailbox of the routees is only checked there and chosen for each routee later, as upstream does (`ActorRefProvider.scala:745-754`).
- Only a recipe that a deployment or the dispatcher of the parent changes needs a second section, because the changed recipe is the one to verify.
- The child is entered with one lookup of its parent.

This is the fourth candidate of the table above, once per creation instead of once per recipe. So it does not matter whether the settings can change after the start.

### Why nobody can see a difference

| Behavior | Before and after |
|:--|:--|
| A parent that stops, a user guardian that is down and a system that has ended refuse a child | The same questions in the same order and with the same text |
| An unnamed child gets the next name, and a refused recipe uses that name up | The name is still drawn before the recipe is verified |
| A deployment overrides the recipe, and `..` takes the dispatcher of the parent | Both are looked up in the section that draws the name, and applied before the verification, as before |
| A refused recipe names the first problem: the dispatcher, then the mailbox, then the missing router | The verification asks in the same order |
| Queue, capacity, stash capacity, push timeout and executor of an actor | The same rules choose them, once instead of twice |
| All actors of a dispatcher that has no executor of its own share one | When two first creations meet, the second finds the executor of the first and removes its own, as before |

No Quint model changes. The stage joins sections that one thread ran one after the other. So every run that is possible now was possible before: it is the run in which no other thread came in between. One creation asks its questions in another order. The recipe of a named child that is created from outside was verified before the last look at its name, and the deployment was applied twice, with the same result. Now the name comes first and the deployment is applied once, as upstream does (`dungeon/Children.scala:313-329`). Only a child that loses its name to another thread in the meantime, and whose recipe is wrong as well, can get another refusal: for its name instead of its recipe.

The models of these rules are replayed against the changed code: `mailbox_selection.qnt`, `router_mailbox_selection.qnt`, `dispatcher_inheritance.qnt`, `dispatcher_fallback_executor.qnt`, `default_pinned_dispatcher.qnt`, `deploy_fallback.qnt`, `child_name_reservation.qnt`, `child_announcement.qnt` and `top_level_attach.qnt`.

### Result

Measured like stage 2, with stage 4 as the version before. Both versions contain #2304 and #2312, so the first column is lower than the last column of stage 4. These are the medians for 1,000 children:

| Per actor | Before | After | Change |
|:--|--:|--:|--:|
| Takes of the central lock in one creation | 12 | 7 | −42 % |
| All lock takes of the whole life | 75 | 70 | −7 % |
| Instructions of one creation | 26,300 | 22,800 | −13 % |
| Instructions of one message | 7,920 | 7,920 | 0 % |
| Instructions of one stop | 23,800 | 23,800 | 0 % |
| Instructions of the whole life | 58,000 | 54,500 | −6 % |
| Allocations of the whole life | 23.0 | 23.0 | 0 % |

The creation takes all of the gain. The whole life takes 5 % fewer instructions with 10 children and 5 % fewer with 10,000. This note claims no gain in time, because the machine was busy.

## Stage 6: fewer looks when an actor starts

### Before

After stage 5 a creation takes the central lock seven times. Three of these belong to the start of the child. It asks whether the actor waits for its children, makes the entry of the actor as a parent, and writes the strategy of the actor there. An actor without a strategy of its own writes the default strategy over the default strategy.

A parent finds a child by name in two maps, one in the actor tree and one in its child table. The key is the path of the child, so every comparison reads the path of another child from memory.

### After

- One section asks whether the actor waits for its children, and makes its entry as a parent when it does not.
- An actor writes its strategy only when it is not the default one, or when its entry was there before this start.
- The key of a child holds the first eight bytes of its name as a number. A search reads the path of another child only when both names begin alike.

### Why nobody can see a difference

| Behavior | Before and after |
|:--|:--|
| A child that `pre_start` starts is placed under the strategy of the actor | A new entry has the default strategy, and any other strategy is written before `pre_start` |
| A start that is tried again replaces the strategy of the failed one | The entry was there before, so the strategy is written every time |
| An actor that waits for its children is not started | The section that makes the entry asks first |
| The order of `children()`, and which names are taken | The key compares the first eight bytes and then the whole name, which is the order of the text |

No Quint model changes. Two sections that one thread ran one after the other become one, and the write that is gone changed nothing. So every run that is possible now was possible before. The models that start actors are replayed against the changed code: `constructor_children.qnt`, `restart_pending_child.qnt`, `child_name_reservation.qnt`, `child_announcement.qnt` and `top_level_attach.qnt`.

### Result

Measured like stage 2, with stage 5 as the version before. These are the medians for 1,000 children:

| Per actor | Before | After | Change |
|:--|--:|--:|--:|
| Takes of the central lock in one creation | 7 | 5 | −29 % |
| All lock takes of the whole life | 70 | 68 | −3 % |
| Instructions of one creation | 22,800 | 20,800 | −9 % |
| Instructions of one message | 7,970 | 7,970 | 0 % |
| Instructions of one stop | 23,900 | 23,300 | −2 % |
| Instructions of the whole life | 54,600 | 52,100 | −5 % |
| Allocations of the whole life | 23.0 | 23.0 | 0 % |

The five takes that are left are the section that chooses the mailbox, the one that enters the child, the one in the run of the child, and the two of the thread pool task. The stop gains only from the new key. The key is eight bytes larger, so a creation asks for 26 bytes more. The whole life takes 2 % fewer instructions with 10 children and 6 % fewer with 10,000. This note claims no gain in time, because the machine was busy.
