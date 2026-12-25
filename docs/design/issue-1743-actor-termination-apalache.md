# Bounded checks for actor termination (#1347)

English | [日本語](./issue-1743-actor-termination-apalache.ja.md)

Apalache starts with a live child watched by its parent. The child has either an empty mailbox or one queued user message.

- [actor_termination.json](../../quint-verify/actor_termination_impl.json) selects `actor_termination_check` for a successful `postStop`.
- [actor_termination_tests.json](../../quint-verify/actor_termination_tests_impl.json) selects `actor_termination_tests_check` for a throwing `postStop`.

Both checks enqueue `Terminate` with `stopMode`. Next, `finishTerminateWith` must close the child, dead-letter queued messages, log any failure and send the parent a system message. In step three, `tellRest` delivers the watcher notification. The checks also verify that a late user message and a second stop go to dead letters. Each step must satisfy the integrated invariant.

## Negative controls

Each command must report an invariant counterexample. The broken modes notify the watcher twice, omit the error log or leave the child open. Omit `--init` to check the fixed behavior.

```sh
spec=crates/actor/bundle/specs/actor_termination
quint verify "$spec.qnt" --main=actor_termination_check --invariant=invariant --max-steps=5 --init=duplicateInit
quint verify "${spec}_tests.qnt" --main=actor_termination_tests_check --invariant=invariant --max-steps=5 --init=unloggedInit
quint verify "${spec}_tests.qnt" --main=actor_termination_tests_check --invariant=invariant --max-steps=5 --init=abortedInit
```

## Earlier measurements of the integrated step (#1743)

The following experiments used a 60-second budget with a warning at 48 seconds. They measured broader transitions than the two registered checks.

Measurement setup:

- Apalache 0.62.4, Quint 0.35.0
- DGX Spark container (8GiB memory limit)
- `--invariant=invariant` (45 invariant conditions)
- Measured on 2026-12-11
- Memory measured from container cgroup `memory.peak`

### Unmodified single spec

| Configuration | Depth | Time | Breakdown |
|:---|:---|:---|:---|
| `init` and `step` of `actor_termination` | 1 | 106.9 s | Type checking (Snowcat) ~30 s, encoding one `runSys` transition 48.6 s |
| Same `step` with `mode` fixed to literal `Fixed` | 1 | 79.8 s | `runSys` transition 23.4 s |
| `init` and `step` of `actor_termination` | 5 | 300 s timeout | n/a |

Two costs dominate. First is the expression volume passed to type checking. Second is encoding transitions that rewrite a map of 4 actors by about 30 record fields on every `updA`, which grows with depth. Operators unreachable from `step` are not passed to Apalache; a `step` containing only `spawn`, `send`, `stop`, and `tellRest` took 21.5 seconds at depth 1.

### Option A: split by responsibility

Created specs that import the model and narrow the message types invoked by `step`:

- `life`: `Create`, `Terminate`, `ChildTerm` (no failures)
- `decide`: `Create`, `Failed`, `Suspend`, `Resume`, and `receive` failures
- `restart`: `Recreate`, `Terminate`, `ChildTerm`, `SupervisorStop`, `SelfStopAfterRestart`, and `receive` failures

Tested two initial states: the model's `init`, and a prebuilt tree where `p`, `c1`, `c2`, and `g` are already `Alive`.

| Split | Initial state | Depth 2 | Depth 3 |
|:---|:---|:---|:---|
| `life` | `init` | 58.5 s, 2.12GiB | 217 s, 3.05GiB |
| `life` | Prebuilt tree | 48.8 s, 2.04GiB | 376 s, 2.62GiB |
| `decide` | `init` | 141 s, 4.34GiB | Not measured |
| `decide` | Prebuilt tree | 81 s, 2.98GiB | 528 s, 4.72GiB |
| `restart` | `init` | 156 s, 7.94GiB | Not measured |
| `restart` | Prebuilt tree | 151 s, 5.07GiB | OOM over 8GiB |

No split fit within 48 seconds even at depth 2. A split keeping all message types hit an internal Quint flattening error (`QNT404`) under qualified imports and could not be measured.

`SupervisorStop`, `SelfStopAfterRestart`, and `unwind` are not reached by depth 3 in any split, nor by depth 5 in the full spec (`quint run`, 100,000 traces).

### Option B: rewrite the `actors` map

`actor_termination.qnt` accesses `actors` in only 3 places (`act`, `updA`, `init`). Built two alternative representations:

- `R1`: one `Actor` record per actor
- `R2`: 4 x 28 flat fields (actor by field)

Both copies passed 109 `quint test` runs. Measured depth 3 on a split containing only `spawn` and `Create`:

| Representation | Time | Peak memory |
|:---|:---|:---|
| Current map | 162.2 s | 2.71GiB |
| `R1` | 156.5 s | 3.36GiB |
| `R2` | OOM at state 2 | Over 8GiB |

`R1` saved only 4%, nowhere near half.

### Option C: one step from a concrete `quint test` state

Set a concrete state reached by a passing `quint test` run as a literal initial state and checked one step of `step`. Starting from state `P2` (parent `postRestart` failed and `SupervisorStop(ROOT)` is queued), depth 1 returned `[ok]` in 245.9 seconds and 8.00GiB (the container limit), roughly 5x the budget.

## Other checks

These checks run on required CI paths.

| Verification | Contents | Where CI runs it |
|:---|:---|:---|
| `quint test` | 1 smoke run in `actor_termination.qnt` and 113 runs in `actor_termination_tests.qnt`, including separate runs creating same-named children inside and outside hooks (#1733) and runs verifying invariant violations in broken modes | `specs` stage of the `quint` job in `ci.yml` (`scripts/quint-check-specs.sh`); fails if the count differs from the number of runs |
| `quint run` positive control | Checks both specs with `--invariant=invariant --max-steps=50`, dividing 10,000 samples per spec across shards | Same stage (`scripts/quint-check-specs.sh`) |
| `quint run` negative controls | 9 broken copies from `scripts/quint_actor_termination_evidence.py` that must break the invariant. Fixes the seed and requires `[violation]` for each. Also verifies that the counterexample (`--mbt` ITF) contains the first diverging step where the mutated action (`runSysMode`, `receiveMode`, `stopMode`) produces the expected delta (for example, `suspend` does not increment when an actor starts awaiting child termination, or a system message is queued into a closed mailbox), and confirms 100 `quint run` traces of the unmodified spec never take that `(action, delta)` pair | `quint mutants of actor_termination.qnt` in the `mutants` stage of the same job (`scripts/quint_actor_termination_mutants.py`) |
| Fixture and spec parity | Regenerates 1 positive fixture and 25 negative fixtures from the runs and 25 mutants in `scripts/quint_fixtures/actor_termination.py` | `fixtures` stage of the same job (`scripts/quint_run_fixtures.py --check`) |
| 1:1 Rust MBT | `mbt-replays/actor-termination.json` (positive), `mbt-replays/actor-termination-mutants.json` and `mbt-replays/actor-termination-release-name-after-hook.json` (negative). Replays on the real kernel and rejects the delayed-name-release mutant at the hook step | `kernel-no-std` job; runs on PRs changing `crates/actor/bundle/tests/*` fixtures and pushes to `main`, with `MBT replays are selected` confirming test selection |

The `specs`, `fixtures`, and `mutants` stages of the `quint` job run on PRs and merge groups that modify spec inputs (`.qnt`, fixtures, registries, `scripts/quint*`) per `scripts/ci_quint_parts.py`, and all stages run on pushes to `main`. The `mutants` stage (5-minute limit) was split out for this check and `quint_condition_one_mutants.py` because the `specs` stage approached its 20-minute limit (18.4 minutes on `ubuntu-latest` for a 2026-12-11 `main` push, two 20-minute timeouts, and two timeouts in the 2026-12-10 merge group, #2333).

## Registered focused specs covering individual components in Apalache

`actor_termination.qnt` combines stopping, supervision, and watch in a single actor tree. Each component is individually registered in `quint-verify/` and checked by Apalache in the following focused specs:

| Spec | Covered behavior | `max_steps` / `full` |
|:---|:---|:---|
| `system_termination` | The order in which a system ends, its termination hooks and callbacks, and the failure of a guardian | 4 / 6 |
| `last_messages` | What an actor still sends when it stops: a message to its function reference, the notices, and a reply | 4 / 6 |
| `termination_callback_end` | System termination initiated by a termination callback and awaiting that callback | 5 / 6 |
| `termination_drive_handoff` | Which context drives normal termination of a system running on a pool | 12 / 14 |
| `death_watch` | `Watch`, `Unwatch`, `DeathWatchNotification`, T1 unwatch on stop, T4 parent-first notification | 5 / 6 |
| `bounded_death_watch` | Bounded mailbox rejecting `Terminated` when full | 5 / 8 |
| `child_terminated_siblings` | Which child the parent's `child-terminated` hook receives | 5 / 8 |
| `constructor_children` | Name reservation, recreate and stop awaiting child completion | 5 / 8 |
| `child_order` | Parent decision ordering across two children | 2 / 2 |
| `supervisor_strategy` | `OneForOne`, `AllForOne`, temporary suspension, restart hook order, nested bulk restart | 4 / 5 |
| `post_restart_supervision` | `postRestart` failure, G2 wait with `Suspend`/`Recreate` pair, replay inside `systemInvoke` | 5 / 8 |
| `escalate_supervision` | Supervisor publishing decisions, escalation causes, `/user` strategy observing top-level termination | 3 / 5 |
| `death_pact_supervision` | Unhandled `Terminated` (`DeathPactException` and default `Stop`) | 5 / 8 |
| `actor_error_supervision` | Convergence of `ActorError` and panic failure paths | 6 / 8 |
| `stash_unstash_failure` | Recipients of `PostStop` and `PreRestart` on failure during unstash | 8 / 10 |
| `monitor_watch_termination` | Stream `Flow.monitor` and `watchTermination` completion | 6 / 8 |

## Scope and limitations

- The two registered checks cover a leaf with a live parent. No bounded exhaustive check covers the combined state space of these two files (where stopping, supervision, and watch intersect in a 4-actor tree).
- `quint test` fixes selected paths through 1 smoke run and 113 named runs. `quint run` samples 10,000 random traces of 20 steps per spec.
- 1:1 MBT verifies the 26 positive fixture runs and the negative fixture paths on the real system. For respawning a child with the same name, it checks that `handleChildTerminated` yields a new reference and that the delayed-name-release mutant diverges at the first expected step. `runChildTermWithRespawn` (creating a same-named child inside the hook) is not picked by the normal `step`, so it does not appear in random `quint run` traces; it is covered by named runs and their fixture MBT.
