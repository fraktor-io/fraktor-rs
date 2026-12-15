# 駆動 Future の中止時は別スレッドで `ActorSystem` を破棄する

[English](./issue-1142-drive-cancellation.md) | 日本語

`ActorSystem::drive_async` は、最初の poll より前に `DrivenSystem` に系を預ける。blocking turn を実行する間だけ、系を取り出す。turn が系を返すときは同じ所有型で包むため、idle 待機中も、turn の実行前や戻り値の受け取り前も、中止時は `TaskSpawner::detached_dropper` に破棄を委ねられる。turn の実行、待機と期限、終了の判断は kernel が持つ。

Tokio adaptor は、OS スレッドを起動して `Handle` のコンテキストで系を破棄する。kernel と adaptor は port を介してつながる。このスレッドは Tokio の blocking pool の稼働に依存しない。runtime の停止後に終了を完了するには、OS がスレッドを起動でき、終了に必要な処理がその runtime の task に頼らず進む必要がある。すでに実行中の blocking turn は、Tokio の通常の runtime drop が完了する前に戻る必要がある。 [Tokio の停止処理](https://docs.rs/tokio/1.54.1/tokio/runtime/struct.Runtime.html#shutdown)

`SpawnedActorSystem::shutdown().await` は、runtime が動いている間に終了を要求し、hook と callback を終えた driver の完了を待つ。Future の中止や runtime の停止では、系の終了処理が別スレッドで続く。完了を確認してから runtime を止めるには、runtime を動かしたまま `shutdown().await` を待つ。

`tokio_tick_shutdown.qnt` は、1つの系、1つの終了 callback、同じ current-thread runtime 上の返信 task を扱う。`actorDriveIdles` は `AsyncWakeSignal` の待機、`cancelIdleDrive` は駆動 Future の drop、`handOffTermination` は終了を worker の外へ渡すこと、`awaitReply` は callback が返信を待つこと、`replyToCallback` と `finishCallback` は返信と callback の完了に対応する。旧版は `step` に入れない `dropBugTerminatesInline` で、drop がその場の worker で終了を走らせ、返信 task が動けない（#1279、`docs/design/issue-1279-tokio-tick-shutdown-drop.md`）。 [修正前の CI](https://github.com/fraktor-io/fraktor-rs/actions/runs/47471356656/job/145520425916)
