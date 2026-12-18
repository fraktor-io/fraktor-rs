# #508 未処理メッセージの Debug に宛先の参照種別を記録する

[English](./issue-508-unhandled-debug-log-class.md) | 日本語

監査585の設計候補。調査基点は `001eedb8683ebec0ab70809ac126de15e0892f2a`。公開の `LogClass` を維持し、内部で宛先参照の種別を整数に対応づける方針は承認済み。下表の値と適用範囲は独立照合にかける提案であり、対応する EventStreamSpec のケースは照合と後続の試験が通るまで **deferred** とする。[課題 #508](https://github.com/fraktor-io/fraktor-rs/issues/508)

本文で「独立照合」とした観測は、前候補 `7b56f584dc370469be1829ecc72aea5a8191b737` を対象に、レビュアーが main `2310cf61b334e4e60116dd9d35dd01ab3087d776` の一時コピーで行った試作による。末尾の試験条件は、後続の実装に対して改めて検証する。

## 原典と現行の差

Pekko v2.0.0 の forwarder は、受け取った通知の `recipient` からパスと参照オブジェクトの実行時クラスを取り、Debug の `logSource` と `logClass` に渡す。本文には `sender` と元のメッセージを使う。EventStreamSpec は両役に同じ dead letters を渡し、元通知と、3フィールドのそろった Debug の両方を期待する。このケースだけでは両役の取り違えを検出できない。[Logging.scala 169–170](https://github.com/apache/pekko/blob/v2.0.0/actor/src/main/scala/org/apache/pekko/event/Logging.scala#L169-L170)・[EventStreamSpec.scala 140–148](https://github.com/apache/pekko/blob/v2.0.0/actor-tests/src/test/scala/org/apache/pekko/event/EventStreamSpec.scala#L140-L148)

fraktor の forwarder は既に宛先パスと送信者を含む本文を組み立てている。欠けているのは、クラス引数に渡す宛先由来の値である。購読者には公開の `LogEvent::log_class() -> i32` を通して現在の固定値 0 が見えている。既存テストは通知2件、元通知の中身、Debug の型・レベル・パス・本文全文を検査する。[発行点](../../crates/fraktor-actor-kernel/src/kernel/event/event_stream.rs)・[公開の取得口](../../crates/fraktor-actor-kernel/src/kernel/actor/logging/log_event.rs)・[対応テスト](../../crates/fraktor-actor/tests/event_stream_spec.rs#L356-L384)

## 宛先の生成経路と整数案

対象は通常ビルドで実配送から通知を出す4種（−2〜−5）、原典が通知を直接 publish する dead letters（−1）、test-support で実配送から通知を出す TestActorRef（−6）とする。整数は fraktor の forwarder が発行時に割り当てる候補値である。同一種別ならシステムやインスタンスをまたいでも同じ値を返す。表の `executor_value.rs` は固定基点の [Executor](../../crates/fraktor-actor-kernel/src/kernel/executor/executor_value.rs) を指す。

| 宛先と整数案 | どの経路で通知に載るか | 種別を確定できる生成点 |
|---|---|---|
| dead letters **−1** | 原典どおり両役に使って直接 publish するケース。dead letters への通常の配送は dead-letter 処理へ進む | `create_dead_letters` の返却用とハンドラー内の再構築用の両方。既定 provider の `DeadLetterActorRef` に対応（executor_value.rs 948–976） |
| 一般の最上位 actor **−2** | `Props::empty()` または利用者の actor が `ActorContext::unhandled` を呼び、受信時の sender と自身の参照を渡す | `try_spawn_user` の router 無し分岐（2092–2100、2162–2169）。Pekko の `ActorSystem.actorOf → attachChild` は async で `RepointableActorRef` を作る |
| 一般の子 actor、user guardian、system guardian **−3** | 子は同じ context 経路。guardian は直接配送と selection の両方で、fraktor が通知の sender に dead letters を入れる | 子の生成（2121–2137、2385–2389）と guardian の生成（657–659）、通知（4408–4416、4607–4615）。Pekko の context による子生成と user/system guardian はいずれも `LocalActorRef` |
| root guardian **−4** | 同じ guardian の2経路 | 同じ生成点の root。原典は親・子の検索を上書きした `LocalActorRef` の匿名サブクラスなので、user/system と異なる |
| router head **−5** | 最上位で router を指定すると、現在の head は受けたメッセージを `context.unhandled` に渡す | router の有無が分かる 2092–2100 で選ぶ。通常の mailbox を作る 2166 まで待つと情報が消える。−5 は実際に生成した暫定 head の参照を表す（受信は 363–371、配送の差は下記） |
| test-support の `TestActorRef` **−6** | 独立照合で、包んだ actor への実配送から context 経由の通知を確認した | 専用生成の 2424、2462、2518。原典の `TestActorRef` は `LocalActorRef` のサブクラス |

原典の生成点は [dead letters と guardian](https://github.com/apache/pekko/blob/v2.0.0/actor/src/main/scala/org/apache/pekko/actor/ActorRefProvider.scala#L418-L423)、[root・user・system の実体](https://github.com/apache/pekko/blob/v2.0.0/actor/src/main/scala/org/apache/pekko/actor/ActorRefProvider.scala#L545-L605)、[ActorSystem の入口](https://github.com/apache/pekko/blob/v2.0.0/actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala#L942-L958)、[子生成の async 引数](https://github.com/apache/pekko/blob/v2.0.0/actor/src/main/scala/org/apache/pekko/actor/dungeon/Children.scala#L59-L66)、[通常と router の生成](https://github.com/apache/pekko/blob/v2.0.0/actor/src/main/scala/org/apache/pekko/actor/ActorRefProvider.scala#L714-L755)、[TestActorRef](https://github.com/apache/pekko/blob/v2.0.0/testkit/src/main/scala/org/apache/pekko/testkit/TestActorRef.scala#L33-L34) を参照。

### 子 router の反例と課題の分担

独立照合の一時試作で、`context.actor_of` に Broadcast を設定した `Props::empty()` を渡して子を作り、42 を送った。fraktor は子の props を通常のセルに渡すため、候補式は −3 を返した。パスと本文は一致した。Pekko の provider は子でも router 分岐で `RoutedActorRef`（表では −5）を作り、通常のメッセージは routee に振り分ける。fraktor の最上位で head が未処理通知を出す試験は、現行の暫定実装を観測するものと位置づける。[fraktor の最上位と子の生成](../../crates/fraktor-actor-kernel/src/kernel/executor/executor_value.rs)・[Pekko の router 生成](https://github.com/apache/pekko/blob/v2.0.0/actor/src/main/scala/org/apache/pekko/actor/ActorRefProvider.scala#L728-L755)・[通常メッセージの振り分け](https://github.com/apache/pekko/blob/v2.0.0/actor/src/main/scala/org/apache/pekko/routing/RoutedActorCell.scala#L142-L150)

#508 は生成済みの宛先参照に従って値を付ける。router 設定だけを見て子を −5 にすると、未実装の配送経路をテストが正しいものとして固定してしまう。routee の生成と振り分けは #269、子の生成口でも dispatcher・mailbox の設定検証をそろえる作業は #247 が扱う。子でも router 参照を生成するようになった時点で、その生成経路で −5 を付け、実際に未処理を報告した宛先を照合する。[#269](https://github.com/fraktor-io/fraktor-rs/issues/269)・[#247 の追加条件](https://github.com/fraktor-io/fraktor-rs/issues/247)

### 通知を直接組み立てた場合

公開の `UnhandledMessage::new` には任意の `ActorRef` を渡せる。直接 publish した場合も、上表に載る参照はその値を使う。関数参照、ask の一時返信先、解決できなかった空参照、停止後に作った detached no-op は **0** とする。独立照合ではこの4種への通常送信で未処理通知も Debug も届かず、これらを宛先にした通知を直接 publish すると両方が届いた。空参照を新しく作る場合と、解決で既存参照（dead letters を含む）を返す場合は区別する。[公開の通知生成](../../crates/fraktor-actor-kernel/src/kernel/actor/unhandled_message.rs)・[ask 返信先](../../crates/fraktor-actor-kernel/src/kernel/pattern/ask_future.rs)・[パス解決](../../crates/fraktor-actor-kernel/src/kernel/executor/executor_value.rs)・[no-op の生成](../../crates/fraktor-actor-kernel/src/kernel/actor/actor_ref/actor_ref_value.rs)

- fraktor の `TestProbe` は関数参照を使うため、probe を宛先にした合成通知は 0。Pekko の probe は `systemActorOf` で生成した `RepointableActorRef` を返す。この合成ケースには原典とのクラス一致を求めない。[fraktor の test actor](../../crates/fraktor-testkit/src/test_kit/test_kit_base.rs#L76-L90)・[Pekko の testActor](https://github.com/apache/pekko/blob/v2.0.0/testkit/src/main/scala/org/apache/pekko/testkit/TestKit.scala#L184-L197)
- fraktor の `TestFsmRef::actor_ref()` は内側の最上位または子の参照を返すので、宛先に使えば −2 または −3。FSM 自身の既定の未処理動作は Warning を出す。Pekko の `TestFSMRef` は `TestActorRef` の別サブクラスだが、fraktor のラッパーに固有の番号は割り当てない。[生成](../../crates/fraktor-testkit/src/test_fsm_ref/test_fsm_ref_value.rs#L183-L199)・[参照の取り出し](../../crates/fraktor-testkit/src/test_fsm_ref/test_fsm_ref_value.rs#L297)・[FSM の Warning](../../crates/fraktor-actor-kernel/src/kernel/actor/fsm/fsm_value.rs)・[Pekko の TestFSMRef](https://github.com/apache/pekko/blob/v2.0.0/testkit/src/main/scala/org/apache/pekko/testkit/TestFSMRef.scala#L44-L46)

## 内部表現と互換性

既存の `ActorRef` が通知とともに届くので、参照を作る時に crate 内の種別を一つ記録し、forwarder では `recipient` の種別を固定表で整数に変換する。新しい種別を足すと変換の追加が必要になるよう、照合は全列挙にする。既存の `detached` フラグを保ち、no-op を作る際は対象外の値 0 を使う。配送先を持つ `Endpoint` と、id・世代を使う等価性とハッシュは既存のまま使う。clone・解決済み参照の返却・dead letters の再構築で種別を保ち、`spawn_at` にはセル・呼び出し元が同じ参照を受け取る前に種別を渡す。[ActorRef の構成](../../crates/fraktor-actor-kernel/src/kernel/actor/actor_ref/actor_ref_value.rs)・[clone・等価性・ハッシュ](../../crates/fraktor-actor-kernel/src/kernel/actor/actor_ref/actor_ref_value.rs)

`Endpoint` の mailbox には一般 actor と router が入り、boundary には dead letters・関数参照・guardian などが入る。パスは停止と再生成で再利用され、no-op は元と同じ id を持つ。生成点で区別すれば、発行中に executor を借り直したり、生存中の参照を表で引いたりする必要がない。購読用の `EventClass` は配信されるメッセージ型の `TypeId` を持ち、ここで必要な宛先種別とは役割が異なる。[Endpoint](../../crates/fraktor-actor-kernel/src/kernel/actor/actor_ref/endpoint.rs)・[EventClass](../../crates/fraktor-actor-kernel/src/kernel/event/event_class.rs)

| 現在の発行元 | 購読者が読める値と本提案の影響 |
|---|---|
| unhandled forwarder | 現在は全宛先で 0。提案では対象6種が負数へ変わり、`log_class() == 0` で抽出する既存の購読者はその6種のログを拾えなくなる。上記の対象外の参照では従来どおり 0（event_stream.rs 371–381） |
| EventStream と unsubscriber の Debug | 購読・単一解除・全解除は 0。終了時の解除・unwatch と executor が後で発行する watch 関連通知も 0。この経路の発行元は stream または unsubscriber（event_stream.rs 49–51、163、186、207、252、256、executor_value.rs 4543–4555） |
| ActorEventBus の Debug | watch 登録・解除・終了時の2件も 0（actor_event_bus.rs 40–42、154、174、224–229） |
| dead-letter listener と executor のログ | dead-letter Info は 0（executor_value.rs 1088、別件 #458）。actor や provider の Warning/Error は 3。未処理通知と並行して event sink に出す Warning も 3（95–96、1717、1990–1996、5210、5308–5312、5347–5363） |
| 利用者が生成するログ | `Debug::new` などは呼び出し側の整数、publisher と marker adapter は `LogClass::new(i32)` の値をそのまま渡す。既存テストでも 0、3、最小・最大値を使う（Logging/log_class.rs 19–40、log_publisher.rs 111–118、log_marker_adapter.rs 48・89、tests/log_publisher_format_test.rs 41、tests/log_marker_contract_test.rs 26、tests/marker_logging_spec.rs 145・182） |

負数を選ぶ理由は既存の組み込み値 0・3 と区別するためである。**この番号は forwarder が発行するときの約束であり、購読者が由来を証明するための情報にはならない。** 利用者も同じパス・−1・本文で `Debug::new` を呼び、公開の `publish` に渡せる。レベルと空の MDC まで一致し、バスは具体的なイベント型に従って同じ購読者へ届ける。公開 API は引き続き全 `i32` を受け入れるため、この衝突を許容する。採用した番号は種別を追加しても維持する。[Debug の構築と取得口](../../crates/fraktor-actor-kernel/src/kernel/actor/logging/debug.rs)・[バスの配信](../../crates/fraktor-actor-kernel/src/kernel/event/event_stream_bus.rs)

## 後続試験の合格条件

1. **原典ケース。** 送信者・宛先とも dead letters の通知を直接 publish する。元通知の payload・sender・recipient と、Debug の型・レベル・宛先パス・本文全文・クラス −1 を照合する。両イベントの順序は問わない。各1件を確かめるため、2件を受け取って処理を最後まで駆動した後、キューが空であることも検査する。[既存の回帰](../../crates/fraktor-actor/tests/event_stream_spec.rs#L356-L384)
2. **送信者と宛先の異なる実配送。** forwarder を起動し、dead letters を sender として最上位の `Props::empty()` に 42 を送る。元通知はその両参照と 42、Debug は宛先 actor のパス、−2、本文 `unhandled message from Actor[<送信者のパス>]: 42`。各1件を手順1と同じ方法で確認する。送信者と宛先の期待パスは別々に保持し、クラスの期待値は本番の変換を呼ばず、独立した整数リテラルで比較する。[実配送からの通知](../../crates/fraktor-actor-kernel/src/kernel/actor/actor_context.rs)
3. **その他の実経路。** 一般の子は −3、root/user/system guardian は順に −4/−3/−3 を直接配送と selection で確認する。guardian の試験では実送信者に dead letters を指定する。fraktor は別の送信者を指定しても通知の sender を dead letters に置き換えるためである。暫定の最上位 router head は −5、test-support の専用生成で作った `TestActorRef` に実配送して actor が unhandled を報告したケースは −6。子 router の反例は原典一致の合格件数に含めない。[guardian の試験](../../crates/fraktor-actor/tests/local_actor_ref_provider_spec.rs#L96-L133)・[暫定 head の試験](../../crates/fraktor-actor/tests/actor_configuration_verification_property_test.rs#L134-L150)
4. **互換性。** 上記4種の対象外参照への合成通知は 0。同じ id・パスの停止済み最上位参照は −2、そこから作った detached no-op は 0。clone・別系の同種参照、購読・個別解除・全解除・watch/unwatch・終了時の Debug、利用者指定値の透過も照合する。既存の EventStreamSpec と所有権試験を通す。[所有権試験](../../crates/fraktor-actor/tests/unhandled_message_forwarder_ownership.rs#L67)

正常版で手順1・2を通した後、発行側を一度に1箇所だけ変え、下表を確認する。「クラス」「パス」「本文」は、そのフィールドだけが期待値と異なり、元通知・件数・他のフィールドが一致することを表す。各変異を外した版でも再び成功することを合格条件とする。

| 一時変異 | 手順1（同じ参照） | 手順2（異なる参照） |
|---|---|---|
| dead letters 宛てだけ −1 から −2 に変更 | クラスだけ失敗 | 成功 |
| クラスだけ sender から取得 | 成功 | クラスだけ失敗（期待 −2、実際 −1） |
| log source のパスだけ sender から取得 | 成功 | パスだけ失敗 |
| 本文中の参照だけ recipient に変更 | 成功 | 本文だけ失敗 |
| 全宛先に現行の固定 0 を使用 | クラスだけ失敗（期待 −1） | クラスだけ失敗（期待 −2） |
