# `#1545` `pipe_to_and_forward.qnt` design note (Pekko v2.0.0 PipeTo and Forward)

English | [日本語](./issue-1545-pipe-to-and-forward-qnt.ja.md)

- Target issue: [#1545](https://github.com/fraktor-io/fraktor-rs/issues/1545) (asynchronous forwarding and `sender` preservation in `PipeToSpec` and `ForwardActorSpec`)
- Authoring family and model: `antigravity / gemini-4-neon-medium`
- Upstream reference: Apache Pekko `v2.0.0` (commit `879512455865e4a81433c8c96fd11c2b95c5bd7d`, `git -C <pekko-checkout> show v2.0.0:<path>`). Modeled strictly from upstream without reading fraktor Rust code.
- Quint specification: `crates/actor/bundle/specs/interface/pipe_to_and_forward_contract.qnt`
- Quint verification registration: `quint-verify/pipe_to_and_forward_contract.json` (one file per entry, following `#1341`)

---

## 1. Mapping to upstream Pekko v2.0.0 lines

| Model element | Upstream (Pekko v2.0.0) location and lines | Upstream behavior |
| :--- | :--- | :--- |
| `startPipe` / `completePipeSuccessWith` / `completePipeFailureWith` (`ActorRef`) | `actor/src/main/scala/org/apache/pekko/pattern/PipeToSupport.scala:31-36, 43-47` | `future.andThen { case Success(r) => recipient ! r; case Failure(f) => recipient ! Status.Failure(f) }`. Default `sender = Actor.noSender`, explicit or implicit `sender` is forwarded as-is |
| `startPipe` / `completePipeSuccessWith` / `completePipeFailureWith` (`ActorSelection`) | `PipeToSupport.scala:37-42, 48-52` | Forwards success values and `Status.Failure(f)` to `ActorSelection` with the specified `sender` in the same way |
| `forwardHopWith` | `actor/src/main/scala/org/apache/pekko/actor/ActorRef.scala:162` | `def forward(message: Any)(implicit context: ActorContext): Unit = tell(message, context.sender())`, preserving the original `sender()` across intermediary actors |
| `sendTellChain` / `sendAskChain` / `replierReply` | `actor-tests/src/test/scala/org/apache/pekko/actor/ForwardActorSpec.scala:26-60` | Preserves `replyTo` for `tell` and `PromiseActorRef` for `ask` through a 3-hop chain (`Forwarder1 -> Forwarder2 -> Forwarder3 -> Replier`) so `Replier`'s `sender() ! x` reaches the original sender |
| Positive scenarios | `actor-tests/src/test/scala/org/apache/pekko/pattern/PipeToSpec.scala:29-102`, `ForwardActorSpec.scala:45-60` | `pipeToActorRefSuccessAndSenderTest`, `pipeToActorRefFailureTest`, `pipeToSelectionSuccessFailureAndSenderTest`, `pipeToStoppedTargetDeadLettersTest`, `forwardOnTellTest`, `forwardOnAskWithPipeToTest` |

---

## 2. Invariants (`val invariant`)

1. **`validForwardHop`.** The in-flight hop `fwdHop` is always within `{0, Forwarder1, Forwarder2, Forwarder3, Replier}`.
2. **`pipeSuccessDeliversValueAndSender`.** Right after `complete_pipe_success`, if the recipient is alive, the message is delivered with `kind == "Value"`, `sender == prePipeSender`, and `via == prePipeTargetKind`. If stopped, `deadLetters` increments by 1 and `lastDeadLetterSender == prePipeSender`.
3. **`pipeFailureWrapsStatusFailureAndSender`.** Right after `complete_pipe_failure`, if the recipient is alive, the message is delivered with `kind == "StatusFailure"`, `sender == prePipeSender`, and `via == prePipeTargetKind`. If stopped, `deadLetters` increments by 1 and `lastDeadLetterSender == prePipeSender`.
4. **`forwardPreservesOriginalSender`.** Right after `forward_hop`, if the next hop is alive, `fwdSender == preFwdSender == fwdOrigin` and is not overwritten by intermediary actors (`Forwarders`). If the next hop is stopped, `deadLetters` increments by 1 and `lastDeadLetterSender == preFwdSender`.
5. **`replyReachesOriginalSender`.** Right after `replier_reply`, if the original sender is alive and not `NoSender`, `Value` reaches the original sender (`askCompleted == true` when `OriginAsk`). Otherwise `deadLetters` increments by 1.

---

## 3. Broken variants violate invariants (non-vacuity check)

| Negative-control `run` | Injected defect (`bug` argument) | Violated invariant |
| :--- | :--- | :--- |
| `bugForwardOverwritesSenderTest` | `"forward_overwrites_sender"` (`forward` overwrites `sender` with the intermediary actor ID) | `forwardPreservesOriginalSender`, `invariant` |
| `bugPipeDropsFailureTest` | `"pipe_drops_failure"` (drops a failed Future without sending anything) | `pipeFailureWrapsStatusFailureAndSender`, `invariant` |
| `bugPipeRawFailureTest` | `"pipe_raw_failure"` (sends the raw error without wrapping it in `Status.Failure`) | `pipeFailureWrapsStatusFailureAndSender`, `invariant` |
| `bugPipeDropsSenderTest` | `"pipe_drops_sender"` (drops the specified `sender` to `NoSender`) | `pipeSuccessDeliversValueAndSender`, `invariant` |

---

## 4. Every action fires at least once (reachability)

`allActionsReachableTest` executes all 8 `step` actions (`start_pipe`, `complete_pipe_success`, `complete_pipe_failure`, `send_tell_chain`, `send_ask_chain`, `forward_hop`, `replier_reply`, `stop_actor`) in a single trace and checks `seenActions == AllActionNames and invariant`.

---

## 5. Verification scope and what the model excludes

### Verification scope
- Actor topology: 3 senders (`NoSender=0`, `OriginTell=1`, `OriginAsk=2`), a 3-hop forwarding chain (`Forwarder1..3`), a terminal replier (`Replier=6`), and 2 target kinds (`"ActorRef"`, `"ActorSelection"`).
- 11 `run` definitions (6 positive scenarios, 1 all-action reachability check, and 4 negative controls).
- Commands run: `quint typecheck`, `quint test`, `quint run --invariant=invariant --max-steps=30 --max-samples=20000`, `bash scripts/quint-check-specs.sh`, and `python3 scripts/mbt_registry.py check`.
- Measured results: `quint typecheck` succeeded, `quint test` passed 11/11 (347ms), `quint run --invariant=invariant --max-steps=30 --max-samples=20000` found no violations (1153ms, 17346 traces/s, trace length `max=31, min=31, average=31.00`, `--seed=0x9c27705bea13363d --backend=rust`), `bash scripts/quint-check-specs.sh` passed (exit 0), and `python3 scripts/mbt_registry.py check` passed (exit 0).

### What this model excludes (abstraction boundaries)
- **Interleaving of multiple concurrent `PipeTo` or `forward` chains.** To keep the state space small, at most one `PipeTo` and one `forward` chain are active at a time.
- **Wildcard multi-matching (`*` / `?`) and recursive path resolution in `ActorSelection`.** Abstracted to two outcomes for a single recipient: resolved alive or stopped (undelivered `DeadLetters`).
- **Null success values in `CompletionStage` (`PipeToSupport.scala:59`) and Java/Scala DSL syntax differences.** Mapping to Rust `Result` and `Option` is verified in Rust tests; the model narrows outcomes to success or failure.
- **`ask` timeouts and `PromiseActorRef` stop races.** Covered by `ask_start.qnt`, `ask_reply.qnt`, and `actor_selection_ask.qnt`, so this spec does not duplicate them.

---

## 6. Review and MBT connection (claude / claude-opus-5-5)

### Review (following quint-modeling)

- **Non-vacuity.** Invariants 2 through 5 restate the update expression of the previous action as a relational invariant and fail only on the `bug` branch. Four mutants that take the `bug` branch even when `bug == "none"` (table below) were tested with `quint run --invariant=invariant` (seed `0x1545`, 5000 traces x 20 steps), and all four violated the invariant. The original spec did not violate under the same conditions.
- **Action reachability.** `allActionsReachableTest` exercises all 9 step actions.
- **Fixes from review (PR #1694).**
  - Stopping an actor that holds an in-flight forwarded message sends that message to dead letters with the original sender intact and ends the chain (upstream `Mailbox.cleanUp`, fraktor `queued_to_dead_letters`). Previously, `stopActor` only flipped liveness, allowing a stopped actor to keep forwarding or replying. Updated `stopActor` to move the message to dead letters, restricted `forwardHopWith` and `replierReply` to live holders, and added invariants `chainHolderAlive` and `stopDeadLettersChainMessage` plus `stopChainHolderDeadLettersTest`.
  - An `ask` to a stopped entry actor fails immediately without waiting for a reply (no temporary ref wait). Because `ask_start.qnt` covers that case, `sendAskChain` now requires a live entry actor.
  - `ForwardActorSpec` L56-59 runs `chain.ask(ExpectedMessage).pipeTo(testActor)`, sending the `ask` reply itself to the test actor with no sender (`pipeTo` default `Actor.noSender`). The earlier run started a separate pipe value after the reply. Added action `pipeAskReply` to deliver the completed `ask` reply to `OriginTell` (the test actor) with sender 0, constrained by invariant `askReplyPipedWithoutSender`.
- **Mapping to production functions.** In fraktor, `pattern::pipe_to` and `pipe_to_selection` (`crates/actor/kernel/src/kernel/pattern/pipe.rs`) send values as-is and wrap failures in `Status::failure` using the supplied sender. `ActorRef::forward` sends with the received message's sender. Upstream `NoSender` corresponds in fraktor to using the system dead letters as sender.
- **Verification size.** After the review fixes, Apalache (`quint verify`) took about 3 seconds at 6 steps and about 6 seconds at 8 steps, well below half of the 60-second and 90-second budgets in `quint-verify/pipe_to_and_forward_contract.json`.

### Rust replay

`crates/actor/bundle/tests/pipe_to_and_forward_mbt_test.rs` replays fixtures from `scripts/quint_fixtures/pipe_to_and_forward.py` against the real system. Actor IDs match the spec; ID 2 is the temporary `ask` ref (the sender first observed by the receiver).

- Intermediaries and the replier are children of a parent actor. Stopping a child enqueues a system message into the child's mailbox, so it runs ahead of queued user messages and routes them to dead letters. Top-level `ActorSystem::stop` goes through the guardian, so queued messages run first (matching upstream).
- `forwardHopWith` and `replierReply` use `ActorSystem::run_one` to deliver one message at a time to the holder. The system drains to idle only in steps where the model has no in-flight forwarded message. Steps that stop a non-holder while a message is in flight are not replayed because draining would advance the chain (no replayed run contains such a step, and replay aborts if one appears).
- `startPipe` calls `pipe_to` or `pipe_to_selection` with a future that the test completes later. The call polls the future once, and replay verifies that the pipe then waits and sends nothing. `completePipe*` completes the future and wakes the pipe, which sends the result.
- In the `ask` reply step, replay verifies that the `AskFuture` result matches the chain message before counting it as a reply delivery. `pipeAskReply` calls `AskFuture::pipe_to`, where fraktor sends from a no-op temporary ref instead of `noSender`; replay counts that as sender 0.

At steps where the model has neither an in-flight forwarded message nor an active pipe, replay compares the last delivery (kind, sender, recipient), dead-letter count and last sender, reply count received by the original sender, and `ask` completion. It does not compare `via` because the action itself determines the delivery path.

All 8 positive runs pass. The 4 `bug*Test` runs are excluded because replay has no calls that trigger broken transitions (documented in `mbt-replays/pipe-to-and-forward.json`).

### Negative controls (mutants)

Each mutant specifies the rejecting step action, the delivery the mutant expects at that step, and the actual delivery from the real system. Mismatches at other steps or of other shapes do not count as rejection.

| Mutant | Target run | Rejecting step |
|:---|:---|:---|
| `forward_overwrites_sender` | `forwardOnTellTest` | At the reply step, the mutant expects recipient 5 (last forwarder), real system delivers to 1 |
| `pipe_drops_failure` | `pipeToActorRefFailureTest` | At the failure pipe step, the mutant expects no delivery, real system delivers `Status` failure |
| `pipe_raw_failure` | `pipeToActorRefFailureTest` | At the failure pipe step, the mutant expects a raw error, real system delivers `Status` failure |
| `pipe_drops_sender` | `pipeToActorRefSuccessAndSenderTest` | At the second pipe step, the mutant expects sender 0, real system delivers sender 1 |
