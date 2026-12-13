# ゴール G0issue1269：classic ActorSelectionSpec・DeathWatchSpec

## 対象ノード

| id | Rust の統合テスト | 原典のケース数 |
|:---|:---|---:|
| `actor-tests/src/test/scala/org/apache/pekko/actor/ActorSelectionSpec.scala` | `crates/fraktor-actor/tests/actor_selection_spec.rs` | 28 |
| `actor-tests/src/test/scala/org/apache/pekko/actor/DeathWatchSpec.scala` | `crates/fraktor-actor/tests/death_watch_spec.rs` | 11 |

台帳は ActorSelectionSpec が原典28件、移植28件、成功28件です（残りの6件は #1306 で任意の anchor の `ActorSelection::from_path` / `from_elements` を入れて移した）。DeathWatchSpec は原典11件、移植11件、成功11件です（only notify when watching は #1309 で移した）。 [Issue #1269](https://github.com/fraktor-io/fraktor-rs/issues/1269)

## 移し方

- 原典の `actorSelection(path: ActorPath)` は `ActorSystem::actor_selection(&ActorPath)` と `ActorContext::actor_selection(&ActorPath)`、`actorSelection(path: String)` は `ActorSystem::actor_selection_from_string(&str)` と `ActorContext::actor_selection_from_string(&str)` で作ります（#1305）。原典が文字列で選択するケースは、文字列のまま移します。
- 原典の `identify` は、`Identify` の送信、`?`、`resolveOne` の3つが同じ答えを返すことを確かめます。Rust でも3つとも確かめます。
- 原典の `supervisor ? props` と `terminal ? "foo"` は `ask` です。spec の wait driver がこれを完了させます。
- 原典はケースごとに系を共有しますが、Rust はケースごとに系を作ります。`c1`・`c2`・`c21` と、DeathWatchSpec の `watchers` は、ケースごとに作ります。

## ActorSelectionSpec

| 原典のケース | Rust の試験、または未移植の理由 |
| --- | --- |
| An ActorSystem must: select actors by their path | `an_actor_system_selects_actors_by_their_path`。`system.child`・`system / Seq`・`system.descendant` は、同じ `ActorPath` を組むので1つにまとめる |
| An ActorSystem must: select actors by their string path representation | `an_actor_system_selects_actors_by_their_string_path_representation`（[#1305](https://github.com/fraktor-io/fraktor-rs/issues/1305) で文字列のパスでの選択を入れた） |
| An ActorSystem must: take actor incarnation into account when comparing actor references | `an_actor_system_takes_actor_incarnation_into_account_when_comparing_actor_references` |
| An ActorSystem must: select actors by their root-anchored relative path | `an_actor_system_selects_actors_by_their_root_anchored_relative_path` |
| An ActorSystem must: select actors by their relative path | `an_actor_system_selects_actors_by_their_relative_path` |
| An ActorSystem must: select system-generated actors | `an_actor_system_selects_system_generated_actors` |
| An ActorSystem must: return ActorIdentity(None), respectively, for non-existing paths, and deadLetters | `an_actor_system_returns_actor_identity_none_for_non_existing_paths_and_dead_letters` |
| An ActorContext must: select actors by their path | `an_actor_context_selects_actors_by_their_path` |
| An ActorContext must: select actors by their string path representation | `an_actor_context_selects_actors_by_their_string_path_representation` |
| An ActorContext must: select actors by their root-anchored relative path | `an_actor_context_selects_actors_by_their_root_anchored_relative_path` |
| An ActorContext must: select actors by their relative path | `an_actor_context_selects_actors_by_their_relative_path` |
| An ActorContext must: find system-generated actors | `an_actor_context_finds_system_generated_actors` |
| An ActorContext must: return deadLetters or ActorIdentity(None), respectively, for non-existing paths | `an_actor_context_returns_dead_letters_or_actor_identity_none_for_non_existing_paths` |
| An ActorSelection must: send messages directly | `an_actor_selection_sends_messages_directly`（[#1306](https://github.com/fraktor-io/fraktor-rs/issues/1306)） |
| An ActorSelection must: send messages to string path | `an_actor_selection_sends_messages_to_string_path` |
| An ActorSelection must: send messages to actor path | `an_actor_selection_sends_messages_to_actor_path` |
| An ActorSelection must: send messages with correct sender | `an_actor_selection_sends_messages_with_correct_sender`（#1306） |
| An ActorSelection must: drop messages which cannot be delivered | `an_actor_selection_drops_messages_which_cannot_be_delivered`（#1306） |
| An ActorSelection must: resolve one actor with explicit timeout | `an_actor_selection_resolves_one_actor_with_explicit_timeout` |
| An ActorSelection must: resolve one actor with implicit timeout | `an_actor_selection_resolves_one_actor_with_implicit_timeout`。暗黙の timeout は `DefaultTimeout` の値を渡す |
| An ActorSelection must: resolve non-existing with Failure | `an_actor_selection_resolves_non_existing_with_failure` |
| An ActorSelection must: compare equally | `an_actor_selection_compares_equally`（#1306、[#1307](https://github.com/fraktor-io/fraktor-rs/issues/1307)） |
| An ActorSelection must: print nicely | `an_actor_selection_prints_nicely`（#1306、#1307） |
| An ActorSelection must: have a stringly serializable path | `an_actor_selection_has_a_stringly_serializable_path`（#1306、#1307） |
| An ActorSelection must: send ActorSelection targeted to missing actor to deadLetters | `an_actor_selection_sends_selection_targeted_to_missing_actor_to_dead_letters` |
| An ActorSelection must: deliver a wildcard selection promptly even when the pattern would make a regex backtrack | `an_actor_selection_delivers_a_wildcard_selection_promptly_even_when_the_pattern_would_make_a_regex_backtrack` |
| An ActorSelection must: identify actors with wildcard selection correctly | `an_actor_selection_identifies_actors_with_wildcard_selection_correctly` |
| An ActorSelection must: forward to selection | `an_actor_selection_forwards_to_selection` |

## DeathWatchSpec

| 原典のケース | Rust の試験、または未移植の理由 |
| --- | --- |
| notify with one Terminated message when an Actor is stopped | `notify_with_one_terminated_message_when_an_actor_is_stopped` |
| notify with one Terminated message when an Actor is already dead | `notify_with_one_terminated_message_when_an_actor_is_already_dead` |
| notify with all monitors with one Terminated message when an Actor is stopped | `notify_with_all_monitors_with_one_terminated_message_when_an_actor_is_stopped` |
| notify with _current_ monitors with one Terminated message when an Actor is stopped | `notify_with_current_monitors_with_one_terminated_message_when_an_actor_is_stopped`。原典は2件の通知だけを確かめる。Rust はさらに、どちらの通知も監視をやめた `monitor2` から来ていないことと、3件目が来ないことを確かめる |
| notify with a Terminated message once when an Actor is stopped but not when restarted | `notify_with_a_terminated_message_once_when_an_actor_is_stopped_but_not_when_restarted`。原典の `List(classOf[Exception])` の decider は、どの失敗も再起動する |
| fail a monitor which does not handle Terminated() | `fail_a_monitor_which_does_not_handle_terminated`。原典の `handleFailure` の上書きの代わりに、decider が `FF` を子を送り手にして送る |
| be able to watch a child with the same name after the old died | `be_able_to_watch_a_child_with_the_same_name_after_the_old_died` |
| only notify when watching | `only_notify_when_watching`（#1309）。原典の `InternalActorRef.sendSystemMessage` に当たる `ActorRef::send_death_watch_notification` で送る。原典の受け手の testActor は mailbox を持つアクターで、監視していない通知を ActorCell が捨てる。[#1213](https://github.com/fraktor-io/fraktor-rs/issues/1213) で test actor が mailbox を持つアクターになったので、原典どおり test actor へ直接送る（それまでは test actor が function ref で、通知を `Terminated` に変えたため、受け手を監視しない mailbox アクターで中継していた）。対照として、監視しているアクターには同じ口の通知が `Terminated` として届くことを `notify_a_watching_actor_of_a_sent_death_watch_notification` で確かめる |
| discard Terminated when unwatched between sysmsg and processing | `discard_terminated_when_unwatched_between_sysmsg_and_processing`。下の節を参照 |
| watch with custom message | `watch_with_custom_message` |
| stash watchWith termination message correctly | `stash_watch_with_termination_message_correctly` |

### discard Terminated when unwatched の移し方

原典は、watcher を latch で待たせている間に probe を止め、`U` を送ってから latch を開けます。これで watcher の mailbox には、死活の通知と `U` が同時に入ります。Rust は試験のスレッドが系を動かすので、受信の中で待つことはできません。代わりに、probe が終わるまで系を1歩ずつ進めます。probe が終わった時点で、通知は watcher に届いています。watcher が動く前に `U` を送ります。

watcher は、通知を処理して `Terminated` を `U` の後ろに積み、`U` を処理し、最後に `Terminated` を捨てます。watcher は `U` を受けた時点で監視しているかを報告し、`false` であることを確かめます。これで、原典と同じ順（通知の処理が `U` より先）になったことがわかります。`U` を送らない版では、watcher は `Terminated` で止まり、`Identify` に `None` を返すことをローカルで確かめました。
