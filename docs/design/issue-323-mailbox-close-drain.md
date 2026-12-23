# #323 同じ drain で取得した system message を close の後片付け後に配送する

段4c の #323 の順序を決めるため、main `bd440533032a879c0692882532da9222a8946b4f` と Apache Pekko v2.0.0 を照合した。候補は、メールボックスの system queue からその時点の列をまとめて取得する。処理したメッセージがメールボックスを閉じた場合、close の後片付けが戻ってから、取得済みの列の残りを FIFO で dead letters に送る。独立レビュー後、試験の書き手が観測を固定し、そのあと本番の書き手が実装する。

## 1. 二つの列で配送順が分かれる

Pekko の `processAllSystemMessages` は `systemDrain` で一列を取得する。後続の送信はメールボックスの system queue に入る。処理中にアクターが終わると、`detach` がメールボックスを閉じ、`cleanUp` がその時点でキューに残る system message を先に配送し、通常の封筒を続けて配送する。close を起こした `systemInvoke` が戻ると、メールボックスの drain で取得済みだった残りを配送する。取得と close の二つの境界が、この順を決める。 [Mailbox.scala:303–367](https://github.com/apache/pekko/blob/v2.0.0/actor/src/main/scala/org/apache/pekko/dispatch/Mailbox.scala#L303-L367) · [AbstractDispatcher.scala:279–284](https://github.com/apache/pekko/blob/v2.0.0/actor/src/main/scala/org/apache/pekko/dispatch/AbstractDispatcher.scala#L279-L284) · [FaultHandling.scala:247–275](https://github.com/apache/pekko/blob/v2.0.0/actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala#L247-L275)

現行 Rust の `process_all_system_messages` はキューから一通ずつ取り出す。先に積んだ `Resume` も `Terminate` の処理中はキューに残る。close がこの `Resume` を回収するので、通常の封筒より前に観測される。既存試験は移植時点のこの順を期待する。 [mailbox.rs:395–403](https://github.com/fraktor-io/fraktor-rs/blob/bd440533032a879c0692882532da9222a8946b4f/crates/fraktor-actor/src/kernel/dispatch/mailbox.rs#L395-L403) · [executor_value.rs:3211–3254](https://github.com/fraktor-io/fraktor-rs/blob/bd440533032a879c0692882532da9222a8946b4f/crates/fraktor-actor/src/kernel/executor/executor_value.rs#L3211-L3254) · [既存試験:4497–4545](https://github.com/fraktor-io/fraktor-rs/blob/bd440533032a879c0692882532da9222a8946b4f/crates/fraktor-actor/src/kernel/executor/executor_value_test.rs#L4497-L4545) · [#296・#297 設計 §5.1](issue-296-297-dead-letters-followup.md#51-behavior-verified-in-upstream)

## 2. 同じ入力で Pekko と Rust を実行した

容量3のメールボックスで `a,b,c` を stash し、`late1,late2` を入れてから停止する。停止フックの unstash で、収まらない `b,a` が先に dead letters に届く。混在例では、実行前に `Terminate,R1,R2,T2` を積む。停止フックで `Q1,Q2` を追加する時点では、Pekko の最初の drain は取得済みで、メールボックスはまだ system message を受け付ける。

| 記号 | メッセージと投入時点 |
| --- | --- |
| `R1`, `R2` | 先頭の `Terminate` に続けて積む二通の `Resume`。失敗由来の値を変えて区別 |
| `T2*` | `R2` に続けて積む二通目の `Terminate`。`SuppressedDeadLetter` を一件観測 |
| `Q1`, `Q2` | 停止フックで追加する `Create` と `Suspend` |
| `C` | `Q1` の dead letter を観測したその場で、保持していた閉鎖済みのメールボックスへ送る `Recreate`。cause の値 `closed` で識別 |

| 入力 | Pekko v2.0.0 の実測 | 固定コミットの Rust の実測 |
| --- | --- | --- |
| 既存試験と同じ入力（`Terminate,R1`） | `b,a,c,late1,late2,R1` | `b,a,R1,c,late1,late2` |
| 混在（`Terminate,R1,R2,T2` とフック中の `Q1,Q2`） | `b,a,Q1,Q2,c,late1,late2,R1,R2,T2*` | `b,a,R1,R2,T2*,Q1,Q2,c,late1,late2` |
| 混在で、unstash 後に停止フックが捕捉可能な例外を返す | 混在と同じ | 混在と同じ |
| 混在で、後片付け中に `C` を送る | `b,a,Q1,C,Q2,c,late1,late2,R1,R2,T2*` | `b,a,R1,R2,T2*,Q1,C,Q2,c,late1,late2` |

両プローブは購読者一つで普通・抑制の両イベントを記録し、表の各メッセージを一件ずつ照合した。Rust は `R1`、`R2` を `caused_by_failure` の値、`C` を `Recreate` の cause で識別し、現行列と候補の期待列を同じ入力で比較した。先頭の `Terminate` の dead letter はゼロ件。停止フックは一回で、通常メッセージの受信は停止前の `a,b,c` のみだった。実行終了後は cause が `afterRun` の `Recreate` が末尾に一件届いた。

| イベント | 送り手 → 受け手（両実装で確認） |
| --- | --- |
| 通常封筒の `DeadLetter` | 元の送り手 → 停止したアクター |
| 普通の system message の `DeadLetter` | 停止したアクター → 停止したアクター |
| `T2` の `SuppressedDeadLetter` | 停止したアクター → dead letters |

候補も既存の分類とアドレスを使う。 [Pekko Mailboxes.scala:54–65](https://github.com/apache/pekko/blob/v2.0.0/actor/src/main/scala/org/apache/pekko/dispatch/Mailboxes.scala#L54-L65) · [Pekko ActorRef.scala:688–719](https://github.com/apache/pekko/blob/v2.0.0/actor/src/main/scala/org/apache/pekko/actor/ActorRef.scala#L688-L719) · [Rust dead_letters_shared.rs:220–234](https://github.com/fraktor-io/fraktor-rs/blob/bd440533032a879c0692882532da9222a8946b4f/crates/fraktor-actor/src/kernel/actor/dead_letters_shared.rs#L220-L234)

Rust の閉鎖後送信は、保持したメールボックスの `system_send` が返した `Err` を既存ルートに一度渡して観測した。現行の `Executor::send_system` は表に宛先がなければ送信しない。Pekko ではセルのメールボックスの差し替えが旧メールボックスの受付終了より先に起きる。表の `C` は旧メールボックスへの制御された再入で、一般の ActorRef 経由の送信との全順序は定めない。 [mailbox.rs:139–151](https://github.com/fraktor-io/fraktor-rs/blob/bd440533032a879c0692882532da9222a8946b4f/crates/fraktor-actor/src/kernel/dispatch/mailbox.rs#L139-L151) · [executor_value.rs:818–839](https://github.com/fraktor-io/fraktor-rs/blob/bd440533032a879c0692882532da9222a8946b4f/crates/fraktor-actor/src/kernel/executor/executor_value.rs#L818-L839) · [Pekko AbstractDispatcher.scala:279–284](https://github.com/apache/pekko/blob/v2.0.0/actor/src/main/scala/org/apache/pekko/dispatch/AbstractDispatcher.scala#L279-L284)

## 3. 取得と close を別々に扱う

| 状態と操作 | メッセージの移動と観測 |
| --- | --- |
| 開いているメールボックスの drain に入る | system queue の現在の列を、ロック中に一度でその実行へ移す。移した列を FIFO で処理し、処理中に受け付けた送信は次の列に積む。列を処理し終えても開いていれば次の drain に進み、従来どおり次の通常メッセージの前に system message を処理する |
| 停止フックから close へ進む | 既存の stash overflow を先に配送する。close でキュー受付を止め、その時点の system queue を取り出す。close の後片付けは、その列、残りの stash、通常の封筒の順で配送する |
| close を起こした呼び出しが戻る | 実行が保持していた列の残りを FIFO で dead letters に送る。実行中のセルが持つ宛先参照を使い、既存の分類・送信者・受信者の規則に従う |
| キュー受付を止めたあとに送信を受ける | 閉鎖済みの経路へ直接送る。進行中の後片付けとの全順序は定めない |

Pekko で system message の受付が止まるのは `cleanUp` が system queue を `NoMessage` に差し替えた時点である。Rust では `Mailbox::close` がゲート内で閉鎖の印を付け、キューを回収する。モデルの `seal` は、この受付の境界を表す。 [Mailbox.scala:354–364,500–518](https://github.com/apache/pekko/blob/v2.0.0/actor/src/main/scala/org/apache/pekko/dispatch/Mailbox.scala#L500-L518) · [mailbox.rs:294–313](https://github.com/fraktor-io/fraktor-rs/blob/bd440533032a879c0692882532da9222a8946b4f/crates/fraktor-actor/src/kernel/dispatch/mailbox.rs#L294-L313)

取得と close は system enqueue と同じゲートで列の所有権を移す。通常の取得では、ゲート内で受付状態を確かめ、列を移す際に system flag を下ろす。その後に積まれた新着は enqueue が flag を上げる。実行は取得済み列を処理し、開いていれば次の通常封筒より先に新着を drain する。実行を終えるときは既存の手順でセルを返却し、scheduled bit を下ろして再予約する。 [mailbox.rs:216–235,381–403](https://github.com/fraktor-io/fraktor-rs/blob/bd440533032a879c0692882532da9222a8946b4f/crates/fraktor-actor/src/kernel/dispatch/mailbox.rs#L381-L403) · [mailbox_run.rs:77–121](https://github.com/fraktor-io/fraktor-rs/blob/bd440533032a879c0692882532da9222a8946b4f/crates/fraktor-actor/src/kernel/dispatch/mailbox_run.rs#L77-L121)

（追記、#2439）システムメッセージの列は、錠を取らない一列（`AtomicList`）に替わり、列についてのゲートと system flag は無くなった。実行は列の先頭を CAS で空に替えて、その時点の列をまとめて取る。close は先頭に閉鎖の印を置き、列に残っていた分を受け取る。印があれば、送信は列に入らず、取得は何も取らない。Pekko の `NoMessage` と同じである。開いたまま unwind したときは、取得済みの残りを CAS で新着より前へ戻す。戻す前に閉じていれば破棄する。この戻しは Pekko に無い一時的な違いで、#2440 が全アクターの表と一緒に無くす（`docs/pekko-differences/2440-system-messages-kept-on-unwind.yaml`）。この文書の配送順はどれも変わらない。同時に触る順番のモデルは `system_message_list.qnt` にある。 [Mailbox.scala:487–527](https://github.com/apache/pekko/blob/v2.0.0/actor/src/main/scala/org/apache/pekko/dispatch/Mailbox.scala#L487-L527)

close を起こした呼び出しが戻ったら、実行は内部の `MailboxCell` と実行環境を介して残りを `route_closed_system_message` へ渡す。セルが保持する宛先を使うので、アクター表から取り除いたあとも配送できる。invoke、dead letters への配送、ペイロードの破棄はゲートの外で行う。 [mailbox_cell.rs:24–45](https://github.com/fraktor-io/fraktor-rs/blob/bd440533032a879c0692882532da9222a8946b4f/crates/fraktor-actor/src/kernel/dispatch/mailbox_cell.rs#L24-L45) · [executor_value.rs:2925–2969](https://github.com/fraktor-io/fraktor-rs/blob/bd440533032a879c0692882532da9222a8946b4f/crates/fraktor-actor/src/kernel/executor/executor_value.rs#L2925-L2969)

後片付けが正常に完了すれば、close で未処理だった各メッセージは一回だけ dead letters に配送される。停止フックの失敗を既存の catcher が捕捉し、後片付けが完了する場合も同じである。処理を試みたメッセージは未処理列から取り除いておく。

### 停止要求でまだ閉じない場合と例外

- 子を待つ `Terminate` ではメールボックスが開いたままで、取得済みの後続を既存の `system_invoke` に渡す。そこで処理するか保留するかは既存の状態遷移に従う。最後の子の通知が close を起こした場合も、呼び出し後の閉鎖状態を見て配送を切り替える。既存の Rust 試験では親の待機と停止を再確認した。最後の通知を含む drain の末尾の順序は原典とモデルで確認し、比較実測には子のいないアクターを使った。 [Pekko FaultHandling.scala:180–211](https://github.com/apache/pekko/blob/v2.0.0/actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala#L180-L211) · [Pekko FaultHandling.scala:327–350](https://github.com/apache/pekko/blob/v2.0.0/actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala#L327-L350) · [executor_value.rs:2998–3022](https://github.com/fraktor-io/fraktor-rs/blob/bd440533032a879c0692882532da9222a8946b4f/crates/fraktor-actor/src/kernel/executor/executor_value.rs#L2998-L3022)
- 残りを持たずに close した場合も通常の後片付けを行う。system queue が空でも取得済みの残りがあれば、それを後片付け後に送る。共有の通常キューを持つメールボックスでは、close 時にその通常キューを回収しない既存規則を適用する。 [mailbox.rs:294–313](https://github.com/fraktor-io/fraktor-rs/blob/bd440533032a879c0692882532da9222a8946b4f/crates/fraktor-actor/src/kernel/dispatch/mailbox.rs#L294-L313)
- 開いたまま unwind したときは、試行済みの一通を再試行しない。ゲート内で受付状態を確認し、取得済みの未処理列を FIFO のまま新着より前へ戻して flag を上げる。その後、既存の `RunGuard` がセル返却、scheduled bit の解除、再予約を行う。既存試験は現行方式の flag と再予約を実測する。古い列を新着より前へ戻す順は候補のモデルで確認した。 [mailbox_run.rs:107–121](https://github.com/fraktor-io/fraktor-rs/blob/bd440533032a879c0692882532da9222a8946b4f/crates/fraktor-actor/src/kernel/dispatch/mailbox_run.rs#L107-L121) · [mailbox_run_test.rs:489–505](https://github.com/fraktor-io/fraktor-rs/blob/bd440533032a879c0692882532da9222a8946b4f/crates/fraktor-actor/src/kernel/dispatch/mailbox_run_test.rs#L489-L505)
- 閉じてから unwind した場合、未配送分は既存の fatal cleanup と同じくゲート外で破棄する。すでに配送した分の再送や、`Drop` から購読者を呼ぶ再配送は行わない。Pekko は残りを配送するループに到達した場合、各配送の NonFatal と interrupt を捕捉する。 `systemInvoke` 自体から fatal が出ると、そのループには到達しない。閉鎖後 unwind と配送中の例外についてはソースからの判断であり、比較プローブと Quint の対象外である。 [Mailbox.scala:303–346](https://github.com/apache/pekko/blob/v2.0.0/actor/src/main/scala/org/apache/pekko/dispatch/Mailbox.scala#L303-L346) · [executor_value.rs:4236–4275](https://github.com/fraktor-io/fraktor-rs/blob/bd440533032a879c0692882532da9222a8946b4f/crates/fraktor-actor/src/kernel/executor/executor_value.rs#L4236-L4275)

この候補はメールボックスの二列を扱う。#445 は `ActorCell::system_invoke` が再生中の system stash を持つ境界である。T4 の親優先と T5 の stop-and-reply は既存の完了処理に従う。Watch の応答、通常 stash、ワイルドカードの展開は各担当の範囲に置く。公開 API と段4a・4b の状態遷移を維持する。 [#445](https://github.com/fraktor-io/fraktor-rs/issues/445) · [設計 §6](issue-234-multithread-executor.md#6-phased-implementation-plan)

## 4. 試験の書き手への申し送り

1. 既存試験 `executor_value_test.rs:4497` の6件入力で Pekko の完全な順序を期待し、現行コードで `R1` の位置の差による red を確認する。コメントに両実装での `R1` の所在を書く。
2. 混在例では最初の drain より後に送るため、停止フック内で `Q1,Q2` を積む。単一購読者で順序、ペイロード、分類、送受信者を10件すべて照合する。 `R1,R2` は値で区別し各一件。停止フックは一回、後続の `T2` は抑制イベント一件とする。取得済みの残りは、アクター表から宛先を外したあともセルが保持する参照へ配送できることを、この混在例で確認する。
3. 保持した mailbox への送信は後片付け中と実行終了後で分け、閉鎖による拒否と既存ルートの配送を各一回確認する。後片付け中の `C` は `Q1` 観測時の再入とし、固定ペイロードで識別する。 `C` がキューや取得済みの残りから再度届けば失敗とする。
4. 捕捉済み停止フック失敗は正常完了と同じ列を期待する。開いたまま unwind する例には古い末尾を二件以上と新着を入れ、次回の実行で古い FIFO → 新着を各一回観測する。試行済みの一通の再処理がないことに加え、flag、セル返却、再予約を確認する。閉鎖後の unwind を扱う試験を加える場合は、追加配送が始まらないことを確認する。
5. 子を待つ `Terminate` でまだ開いていることと、取得済みの後続が `system_invoke` に渡ることを確かめる。最後の子の通知とその後続を同一 drain に置き、通知が起こす close の後片付けが済んでから後続が一回届くことを確認する。取得済みの末尾が空、close 時のキューが空で末尾はある、の両方を検査し、共有通常キューの既存の扱いも維持する。

既存の試験、設計 §6 の正しさの条件、S1〜S4 の測定・報告は実装段で扱う。

## 5. Quint 候補と再現手順

`mailbox_close_drain.qnt` は一つの bounded mailbox の順序を扱う。 `queue` は未取得のキュー、`batch` は実行の取得済み列、`sealedQueue` は close が回収した列である。

| モデルの操作 | 対応する実装 |
| --- | --- |
| `drain` | Pekko `Mailbox.scala:305,515–518` |
| `seal`、`cleanSystem`、`cleanNormal` | Pekko `Mailbox.scala:354–367` |
| `routeTail`、`sendAfterSeal` | Pekko `Mailbox.scala:326–341,500–509` |
| `restoreOnOpenUnwind` | 現行 Rust `mailbox_run.rs:107–120` の再予約を、取得済み列がある場合にも保つ候補 |

不変条件は、モデル内の ID ごとに所在が一つであることと、配送記録が対応することを検査する。各列の順、close 後の invoke 禁止、完了時に残りの列が空であることも検査する。`Done` 到達時の安全性を扱い、進行性は保証しない。捕捉済み停止フックの失敗はフラグで表し、配送は損失なく戻ると仮定した。

最後の子の通知とその後続を同時にキューへ積むシナリオを使う。その投入は、前の drain に後続が残っている間にも起きる。open unwind は試行済みの一通を除き、未処理列を FIFO で復元する一手で表す。モデルの対象は ID と列であり、同種メッセージのペイロード、普通・抑制の分類、送受信者は実測と恒久試験で確かめる。閉鎖後 unwind、購読者が投げる例外、実ロックと flag の競合はモデル外である。現行対照は `OneAtATime` を使う。実装で境界を変える場合は、先に対応するモデルの遷移と観測条件を更新する。

- Quint 0.32.0 で typecheck に成功し、具体トレース6件が通った。リポジトリの `scripts/quint-check-specs.sh` は列挙した各ファイルに `run` を求めるため、試験はモデルと同じファイルの末尾に置いた。
- `quint run` は seed `0x323`、最大35手。混在500本では違反なし。両列を配送した完了197本、捕捉されたフックの失敗からの完了95本。close 後の直接配送は後片付け中476本、取得済み列の配送段階22本、実行完了後2本。別初期化の各100本で子待ちからの完了100本（前の drain が残る間に通知が入ったもの49本）、open unwind と新着を含む完了49本、取得済みの残りが空の完了100本。
- CI と同じ Rust backend と上限（20手・10,000本）でも、この候補単体は違反なし。トレース長は14〜18。
- `--init=current --invariant placementOrder --seed=0x323` では、現行方式が `R1` をキューに残し、close が `R1` を `Q1` より先に配送した時点で違反した。既存入力6件の完全な比較は `currentOrderTest` に固定した。取得済みの残りを一件落とす変異と二回送る変異では、どちらも保存の不変条件が失敗した。unwind 時に新着を古い末尾より先へ置く変異では `openUnwindTest` が失敗した。

§2 の比較実測を再現するには、このリポジトリをチェックアウトし、ルートから次を実行する。固定した基点と依存の取得先、期待する順序と件数は [比較プローブの実行手順](issue-323/reproduction/README.md) にある。

```sh
bash docs/design/issue-323/reproduction/reproduce.sh
```

スクリプトは Rust の固定基点を一時ディレクトリへ展開し、その中だけに試験差分を適用する。Pekko 側は SHA-256 を照合した Maven JAR を使い、実際のメールボックスを一回ずつ動かす。両方の実行ログは、コマンドが表示する一時ディレクトリに残る。

`crates/actor/bundle/specs` で `quint typecheck mailbox_close_drain.qnt` と `quint test mailbox_close_drain.qnt` を実行する。混在の実行は次のとおり。

```sh
quint run mailbox_close_drain.qnt --backend=typescript --seed=0x323 \
  --max-samples=500 --max-steps=35 --invariant invariant \
  --witnesses mixedFinished failedHookFinished closedSendDuringCleanup closedSendDuringTail closedSendAfterRun
```

子待ち、unwind、取得済みの残りが空の例は、それぞれ `--init=withChild`、`--init=withOpenUnwind`、`--init=noTail` で実行した。
