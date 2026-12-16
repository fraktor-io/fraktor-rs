# Typed monitor ordering

[Pekko v2.0.0 Behaviors.monitor](https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor-typed/src/main/scala/org/apache/pekko/actor/typed/scaladsl/Behaviors.scala#L194-L208) sends a copy before invoking the wrapped behavior. The DeferredSpec case “must un-defer underlying when wrapped by monitor” observes the two messages on separate probes. The interceptor replay uses one FIFO probe so the observations preserve send order.

| Quint state or action | Runtime observation |
| --- | --- |
| `init` | The probe starts empty. |
| `receiveMonitored(false)` | `Behaviors::monitor` forwards the input through `MonitorInterceptor::around_receive`. The target sends a marker and returns `Behaviors::same()`. A second delivery confirms the actor remains live. |
| `receiveMonitored(true)` | The target sends its marker and panics. `LoggingTestKit` observes the failure and `expect_terminated` confirms termination. |
| `monitorEvents`, `monitorBeforeTarget` | The probe receives the forwarded input before the target marker in both runs. |

## Reproduction and limits

Run `uv run python3 scripts/quint_run_fixtures.py --check typed_behavior_interceptor` and `cargo test -p fraktor-testkit-typed --test typed_behavior_interceptor_mbt_test`. With seed `0x739`, the simulation checked 10,000 traces of 20 steps. The first 100 exported traces exercised init, wrapWithTransform, receiveMessage, receiveSignal, stopActor, evaluateDeduplicate and receiveMonitored (14 returns and 7 failures).

The `target_before_monitor` mutant produced `[violation]` at step 1 after `receiveMonitored(true)` with `["failed", "monitor"]`. The replay rejects both reversed event pairs at step 1 in `monitorEvents`. Substituting the mutant fixture into the positive replay also failed at that field.

The model covers one synchronous monitored delivery from the initial state. It makes no claim about scheduling across mailboxes. The send and target invocation have no deferred callback, drop-triggered send or reentrant callback between them.
