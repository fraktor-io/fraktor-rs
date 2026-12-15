# #1292：付けたアクターの mailbox のキューを guardian の番で作る

[English](./issue-1292-unstarted-queue.md) | 日本語

#1205 の段1（`docs/design/issue-1205-top-level-async-spawn.md` §4.3 の案 A）は、mailbox がキューを後から差し替えられないので、`MessageQueueFactory::create_queue` を `actor_of` の呼び出し元で ref を返す前に呼んでいた。この issue は原典どおり guardian の番で作る形に戻す。#1292 は2つの PR に分けた。初期化の失敗の文面（「failure while creating ActorCell」）は先の PR で直し、この文書は残りのキューを作る時点を扱う。

## 原典

- `RepointableActorRef.initialize` は `UnstartedCell` を置き、`Supervise` を親に送る（`RepointableActorRef.scala:95-104`）。guardian が `Supervise` を処理する番に `point(catchFailures = true)` が `newCell` を呼び、mailbox の型からキューを作る（`RepointableActorRef.scala:112-131`、`dungeon/Dispatch.scala:93-115`）。キューが投げると `initWithFailure` が `UnboundedMailbox` でセルを作り、`Create` が初期化の失敗になる（`dungeon/Dispatch.scala:117-125`）。
- `UnstartedCell` は、置き換わるまでに送られたものを上限の無い列にためる（`RepointableActorRef.scala:265-289`）。`replaceWith` は、ためた system message と通常のメッセージを、作ったセルの `sendMessage` に順に送る（`RepointableActorRef.scala:211-238`）。キューの順序づけ（priority など）は作ったキューが決め、入らなければ通常の送信と同じく dead letters に行く。
- Pool の routee を作る `cell.start()` は `newCell` のあとなので、キューが投げた head は routee を作らない。

## 作り

- `UnstartedQueue`（`dispatch/unstarted_queue.rs`）：付けたアクターのキュー。置き換わるまでは上限の無い列にため、guardian の番に mailbox の型が名指すキューを作る（独自の型なら factory を呼び、投げたら上限の無いキューと投げた値を返して失敗の印を立てる）。置き換わったあとは、`MessageQueue` のすべての操作を作ったキューへ委ねる。
- システムが自分で作るキュー（Unbounded・Bounded・ControlAware・Logger）も同じく guardian の番に作る。投げはしないが、Bounded を付けた時点で作ると、guardian の番より前に容量を超えて送ったものがその場で dead letters に行き、原典（`UnstartedCell` は上限なくためて、`replaceWith` で入らなかったものを guardian の番に dead letters へ送る）と時点が違うため。
- `Mailbox::build_unstarted_queue`（`UnstartedQueue::build_and_move`）：guardian の番に `point_child` が呼ぶ。キューを作り、ゲートの中でためたものを一度に取り出して移し始める。取り出したものは作ったキューの `classify`（ゲートの外、I16）と `enqueue_classified`（ゲートの中）で移す。移している間に来た送信（別のスレッドからも、移している当のスレッドの `classify` や dead letters の購読者からも）は、作ったキューで分類されたうえで脇に取っておかれ、移し終える同じゲートの区間で、ためたものの後ろに作ったキューへ入る。送り手は待たないので、移し替えの中からの再入でも止まらず、移す量は取り出した時点で決まるので有限で終わる（原典は送り手が `replaceWith` の lock を待つ）。入らなかったもの（満杯、閉じた mailbox）は、移し終えたあとで executor がアクター宛ての dead letters に送るので、その購読者が同じアクターに送っても普通の送信になる。
- 送信の側：`offer` と `send_after_routing_check` は、分類した時点で作ったキューが無かったのに、ゲートの中で作ったキューがあれば、作ったキューで分類し直して一度だけ送り直す（`Offer::Repointed`）。置き換わる前の分類（優先度なし）のまま作ったキューに入れることはない。
- キューが投げたアクターは、`hold_creation_failure` で `Create` を初期化の失敗にする（文面は先の PR の `CellCreation`）。Pool の head なら routee の用意をやめる。router の head の recipe は `Props::failing_router_head_when` で包み、キューの失敗の印が立っていれば、原典の `RouterActor` の構築子と同じく毎回失敗する（再起動しても routee の無い head にならない）。今までの「生成の時点でキューが投げたら Unbounded の mailbox と失敗した head の recipe を選ぶ」分岐は消した。
- 付けたアクターが guardian の番より前に片付けられる（guardian が先に止まる、系が終わる）と、キューは作らない。mailbox を閉じると、ためたものは今までどおり dead letters に行く。

## 範囲の外

- 子の入口（`ActorContext::actor_of`、`async = false`）と、guardian でない親を持つ `WeakActorSystem::try_spawn_child` は、原典でもその場で `point(false)` するので、今までどおり呼び出し元でキューを作り、投げたら生成を拒む。
- 利用者の与えた guardian を親にする生成も同じ（`docs/design/issue-1291-guardian-attach.md`）。

## 検証

- 回帰（`actor_creation_configuration_test.rs`）：`attached_actor_builds_its_queue_in_the_guardians_turn`（`/user` と `/system`、ref を返した時点で factory は0回、系を回すと1回、ためたものが順に届く）と `attached_actor_of_a_system_that_ends_first_never_builds_its_queue` は修正前の実装で落ちる。`kept_messages_are_ordered_by_the_queue_the_guardian_builds`（ためたものを作った priority のキューが並べ直す）と `kept_messages_the_built_queue_has_no_room_for_go_to_dead_letters`（入らなかったものは dead letters）は、移し替えの振る舞いを見る。
- MBT：`top_level_attach.qnt` に `queueBuilt`（プールでないアクターのキューを作った回数）と不変条件 `queueBuiltInTheGuardianTurn`、run `queueIsBuiltInTheGuardianTurnTest` を足した。負の対照は、付けた時点でキューを作る変異 `build_at_attach` を `top_level_attach_rejects_a_queue_built_at_attach` が退ける。kernel を先の PR までの版に戻すと、正の再生が `attachWith(false)` の段（`queue_built` が 1）で落ちることを手元で確かめた。
