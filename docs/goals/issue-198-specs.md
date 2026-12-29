# ゴール G0issue198：actor の FSMTimingSpec／ActorRefSpec の移植

## 目的

Pekko v2.0.0 の `actor-tests` の FSMTimingSpec と ActorRefSpec を Rust へ移植し、台帳の対象ノードに原典の実数を書く。

移植の本体（Spec のファイル、FSM のタイマと状態タイムアウト、`ActorContext::child`、`ActorInitializationException` へのパスの同梱、`EventFilter` の拡張）は PR #288 で main に入った。その後、#313・#356・#357・#361・#362・#369 などで原典どおりに直した。設計は [docs/design/issue-198-fsm-timing-actor-ref.md](../design/issue-198-fsm-timing-actor-ref.md) にある。この文書は、原典の各ケースと fraktor の対応を一覧にし、台帳の数え方を記録する。

## 対象ノード

| id | Rust の統合テスト | 原典のケース数 | 移植 | status |
|:---|:---|---:|---:|:---|
| `actor-tests/src/test/scala/org/apache/pekko/actor/FSMTimingSpec.scala` | `crates/actor/bundle/tests/fsm_timing_spec.rs` | 10 | 10 | green |
| `actor-tests/src/test/scala/org/apache/pekko/actor/ActorRefSpec.scala` | `crates/actor/bundle/tests/actor_ref_spec.rs` | 12 | 10 | red |

原典の件数は `" in {"` で数えた。`ignore` と `pending` はどちらの Spec にも無い。

## 対応表：FSMTimingSpec（10 件）

| # | 原典のケース（`FSMTimingSpec.scala` の行） | Rust のテスト | 状態 |
|:---:|:---|:---|:---|
| 1 | receive StateTimeout（:35） | `receives_a_state_timeout` | 移植済み |
| 2 | cancel a StateTimeout（:45） | `cancels_a_state_timeout` | 移植済み |
| 3 | cancel a StateTimeout when actor is stopped（:55） | `cancels_a_state_timeout_when_the_actor_is_stopped` | 移植済み |
| 4 | allow StateTimeout override（:64） | `allows_a_state_timeout_override` | 移植済み |
| 5 | receive single-shot timer（:77） | `receives_a_single_shot_timer` | 移植済み |
| 6 | resubmit single-shot timer（:88） | `resubmits_a_single_shot_timer` | 移植済み |
| 7 | correctly cancel a named timer（:102） | `correctly_cancels_a_named_timer` | 移植済み（#2486） |
| 8 | not get confused between named and state timers（:115） | `does_not_get_confused_between_named_and_state_timers` | 移植済み（#2486） |
| 9 | receive and cancel a repeated timer（:131） | `receives_and_cancels_a_repeated_timer` | 移植済み |
| 10 | notify unhandled messages（:142） | `notifies_unhandled_messages` | 移植済み |

ケース 7 と 8 では、状態関数の中で 1ms の名前付きタイマを張り、印が自分のメールボックスに積まれるまで `TestKit.awaitCond(context.asInstanceOf[ActorCell].mailbox.hasMessages, ...)` で待つ（`:240`、`:267`）。ケース 8 はさらに、自分を `suspend` し、テスト側から `resume` する。この待ちが観察の中心なので、待ちを落として移すと別の試験になる。名前付きタイマが実行器の表にあった間は、状態関数が終わるまで印が届かず、この待ちが終わらなかった。FSM が自分でスケジューラへ頼むようになって（#2486）、原典と同じく状態関数の途中で届く。そこで 2 件を、待ちを残したままスレッドの上で移した。メールボックスの中を見る代わりに、FSM へ渡す待ち行列をテストが `MessageQueueFactory` で作り、その長さを見る。`suspend` と `resume` は、親を失敗させ、親の監督が `Resume` と答えることで起こす。どちらも公開 API だけを使い、製品コードに試験専用の口は無い。

## 対応表：ActorRefSpec（12 件）

| # | 原典のケース（`ActorRefSpec.scala` の行） | Rust のテスト | 状態 |
|:---:|:---|:---|:---|
| 1 | not allow Actors to be created outside of an actorOf（:148） | `does_not_allow_actors_to_be_created_outside_of_an_actor_of` | 移植済み（小ケース 2〜13。小ケース 1 は設計 §1.5 の決定 4） |
| 2 | insert its path in a ActorInitializationException（:277） | `inserts_its_path_in_an_actor_initialization_exception` | 移植済み |
| 3 | be serializable using Java Serialization on local node（:288） | — | 未移植。直列化の移植（#1185）を待つ |
| 4 | throw an exception on deserialize if no system in scope（:319） | — | 未移植。直列化の移植（#1185）を待つ |
| 5 | return EmptyLocalActorRef on deserialize if not present in actor hierarchy (and remoting is not enabled)（:341） | `returns_an_empty_local_actor_ref_for_a_path_that_is_not_in_the_hierarchy` | 移植済み（バイト列の往復は設計 §1.5 の決定 3） |
| 6 | support nested actorOfs（:367） | `supports_nested_actor_ofs` | 移植済み |
| 7 | support advanced nested actorOfs（:379） | `supports_advanced_nested_actor_ofs` | 移植済み |
| 8 | support reply via sender（:390） | `supports_reply_via_sender` | 移植済み |
| 9 | support actorOfs where the class of the actor isn't public（:415） | `supports_actor_ofs_where_the_type_of_the_actor_is_not_public` | 移植済み |
| 10 | stop when sent a poison pill（:422） | `stops_when_sent_a_poison_pill` | 移植済み |
| 11 | restart when Kill:ed（:442） | `restarts_when_killed` | 移植済み |
| 12 | be able to check for existence of children（:465） | `can_check_for_the_existence_of_children` | 移植済み |

ケース 3 と 4 は、`java.io.ObjectOutputStream` による往復と `JavaSerializer.currentSystem` を確かめる。オーナーの決定（設計 §1.5 の決定 1・2）で直列化の移植まで延ばす。直列化の前提は #1185 で追う。2 件は除外にせず、総数に含めたまま未移植とする。

## 台帳

`cases` に原典の実数を書いた。FSMTimingSpec は total 10・ported 10・passing 10 で、`status: green` である。ActorRefSpec は total 12・ported 10・passing 10 である。ActorRefSpec は、ケース 3・4 の移植に加えて、ケース 5 で延ばしたバイト列の往復（設計 §1.5 の決定 3）も直列化の移植（#1185）のあとに戻してから green にする。#198 は待ち先が片づくまで開けておく。

## 原典と違う振る舞い

今回の照合では、新しいずれは見つからなかった。移植の後に見つかったずれは、それぞれの issue（#313、#356、#357、#361、#362、#369 など）で原典どおりに直してあり、MBT は `crates/actor/kernel/specs/interface/fsm_timing_contract.qnt` と `crates/actor-testkit/bundle/src/test_fsm_ref/fsm_timing_mbt_test.rs` にある。

## 時間の扱い

`fsm_timing_spec.rs` は実時間で発火を確かめ、遅延は `TestKitSettings::dilated` で伸ばす（設計 §1.2）。境界と順序の網羅は、仮想時刻（`ActorSystem::set_clock`）で決定的に回す `fsm_timing_property_test.rs` と、`fsm_timing.qnt` の再生が受け持つ。
