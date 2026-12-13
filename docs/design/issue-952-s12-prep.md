# S12（#952）の下ごしらえ：#1069 と #1045

- 状態：下書き。読むだけで調べた。コードと設計文書は変えていない。cargo は流していない。
- 対象：#931 の段 S12（`docs/design/issue-931-crate-split.md:533`）。S12 の前提は S11 と D8（同 :474、:48）。
- 調べた版：`j5ik2o/issue-950-s10-2`（6c77978d2）、`origin/j5ik2o/issue-951-adaptor-tokio`（PR #1066、OPEN、MERGEABLE）、`j5ik2o/issue-950-s10-3-rules`（規則の PR のブランチ）。
- 注意：S10-3 の crates 本体（kernel の crate への移動）はブランチ `j5ik2o/issue-950-s10-3` にあるが、マージ済みかどうかは未確認。下の「S10-3 の後」の記述は、`issue-950-kernel-split-plan.md` の固定案による。

## 1. S12 で決めること（#1069）

#1069 の本文：<https://github.com/fraktor-io/fraktor-rs/issues/1069>。コメントは無い。決める点は2つ。close の後の引き渡しと、step が走る場所である。

### 1.1 今のコード

S11 の前半は PR #1066 で、まだ main にも `j5ik2o/issue-950-s10-2` にも無い。下の `TokioTickDriver` の行は `origin/j5ik2o/issue-951-adaptor-tokio` のもの。

| 点 | 場所 | 内容 |
|:--|:--|:--|
| 型 | `crates/fraktor-actor-adaptor-tokio/src/scheduler.rs:47-50` | `scheduler: Arc<dyn SchedulerTick>` と `task: JoinHandle<()>` だけを持つ |
| 起動 | 同 :55-59 | `handle.spawn(drive(..))`。runtime は呼び手が渡す `&Handle` |
| step | 同 :81-94（`drive`）、:83 | `scheduler.next_tick()` を async の task の中で同期に呼ぶ。runtime の worker で走る |
| 待ち | 同 :84、:89 | `Advanced` は `yield_now`、`Sleep(d)` は `tokio::time::sleep(d.max(1ms))` |
| close | 同 :69-72 | `scheduler.close()` のあと `task.abort()`。終わりは待たない |
| Drop | 同 :75-79 | `close()` を呼ぶだけ |
| doc | 同 :42-46、:61-68 | step が worker で走ること、close が終わりを待たないことを書き、どちらも #1069 に回している |
| 対照（std） | `crates/fraktor-actor-adaptor-std/src/scheduler.rs:58-62`、:88-105 | 専用のスレッド `fraktor-scheduler`。`close` が `handle.join()`（:102）で終わりを待つ。自分のスレッドからの `close` は join しない（:101） |
| port の契約 | `crates/fraktor-actor-port/src/scheduler/scheduler_tick.rs:27-37` | `next_tick`、`close`、`is_closed` の3つだけ。終わりの待ちは契約に無い |
| kernel の実体 | `crates/fraktor-actor/src/kernel/scheduler/light_array_revolver_scheduler.rs:504-516` | `SchedulerTick` を実装。callback は step の中で走る（#1069 の本文。実行の経路の確認は未確認） |

### 1.2 S11 が変えたこと、残したこと

| 項目 | S11（PR #1066） | 根拠 |
|:--|:--|:--|
| adaptor-tokio の依存 | fraktor の crate では port だけ。kernel を知らない | PR #1066 本文、`docs/design/issue-951-adaptor-tokio.md:8` |
| `TokioTickDriver` の公開 | crate の根の `pub use scheduler::TokioTickDriver` | `lib.rs:40`（PR のブランチ） |
| バンドルへの配線 | 入れていない。feature `tokio` と `fraktor_actor::tokio::…` は S10 の確定の後に別の PR | `issue-951-adaptor-tokio.md:43-47` |
| 製品のコードからの利用 | 無い。契約の試験（`tools/port-contract-verify/tests/port_contract/tick_driver.rs:24`、:95）だけ | PR のブランチ |
| #1069 の2点 | どちらも直していない。doc に書いて S12 に回した | `scheduler.rs:42-46`、:61-68 |
| 仮の形 | 単独の workspace、`tools/port-contract-verify`、CI の job `adaptor-tokio`。S10 で消す | `issue-951-adaptor-tokio.md:35-41` |

S12 の設計（kernel の駆動の `Future`、port の spawn の口）は、どちらもまだ書かれていない。#952 の本文は、案の形だけを述べる（<https://github.com/fraktor-io/fraktor-rs/issues/952>、コメントなし）。§7 の文は `crate-split.md:559`。

### 1.3 2つの点は、別の問いである

- close の引き渡しは、いつ callback の資源を片づけてよいかの問いである。終了の順序の契約にあたる。
- step の場所は、worker を callback が止めてよいかの問いである。隔離の契約にあたる。
- 2つは同じ道具（blocking の pool、専用のスレッド）で同時に解ける場合がある。下の案はそうなるように組んだ。

### 1.4 案：step が走る場所

| 案 | 中身 | crate | 依存の向き | 公開のパス | 残る問題 |
|:--|:--|:--|:--|:--|:--|
| S-a 今のまま（worker） | doc だけ。組み立ての側が multi-thread の runtime を求める | 変更なし | 変更なし | 変更なし | worker を止める callback を防げない。current_thread は全体が止まる。要求は doc とアサートで守るだけ |
| S-b `spawn_blocking` | tick ごとに `next_tick` を blocking の pool で呼ぶ。待ちは async のまま | adaptor-tokio だけ | adaptor-tokio → port のまま | 変更なし（`TokioTickDriver::start` の形は同じ） | tick ごとに pool への受け渡しが入る（遅さは未確認）。pool は大きさに上限があり、callback が詰まると pool を使い切りうる。実行中の step は abort できない |
| S-c 専用のスレッド | adaptor-tokio が std のスレッドを持つ。std の driver と同じ形 | adaptor-tokio | tokio の依存だけで足りるが、「tokio の task が回す」性質は失う。`RevolverSchedulerDriver` と重複する | 変更なし | adaptor-tokio を作る意味が薄れる。tokio の timer も使わない |
| S-d 専用の runtime | driver が自分の runtime（current_thread か小さい multi-thread）を持つ | adaptor-tokio | 同上 | `start` が `&Handle` を取らなくなる（引数の変更） | 2つの runtime の持ち主が増える。`TokioClock` の runtime との関係を決める必要がある |

### 1.5 案：close の後の引き渡し

| 案 | 中身 | crate | 依存の向き | 公開のパス | 残る問題 |
|:--|:--|:--|:--|:--|:--|
| C-a 今のまま | abort のまま。doc のとおり | 変更なし | 変更なし | 変更なし | 持ち主が「callback が資源を使い終わった点」を作れない。abort は実行中の step を止めない |
| C-b 非同期の口 | adaptor-tokio の `TokioTickDriver` に、終わりを待つ async のメソッド（`JoinHandle` を await）を足す。abort はやめ、`is_closed` を見て抜ける。sleep は `Notify` との `select` で起こす | adaptor-tokio だけ | 変更なし | 追加（`TokioTickDriver` のメソッド1つ） | Drop は await できない。Drop の経路では引き渡しが無い。同期の待ち（runtime の外のスレッドから）は、current_thread を誰も回していないと永久に待つので足さない（#1069 の本文） |
| C-c port の契約に足す | `SchedulerTick` に、実行中の step の終わりを待つ口を足す。kernel の scheduler が自分で「step が走っていない」を数える | port、kernel、adaptor-std、adaptor-tokio | port の trait の変更。kernel と両 adaptor が揃って変わる | port の公開が増える（`publish = false`、バンドルの公開のパスは増えない） | std の driver の `join` と二重になる。`close` を callback の中から呼ぶと、自分を待つ（std は :101 で避けている）。S6b で固めた契約を動かす |
| C-d 組み立ての側の async の停止 | バンドルの `spawn_system` が返す持ち主の型に、`shutdown().await`（kernel の駆動の `Future` と tick の driver の終わりを順に待つ）を置く。待つ部品は C-b | adaptor-tokio（部品）、バンドル（順序） | バンドル → kernel と adaptor-tokio（§4 の向きのまま） | `fraktor_actor::tokio::…` に新しい型（バンドルが定義するもの。再公開ではない） | S12 の spawn の口の形に依る。まだ設計が無い（未確認） |

### 1.6 推奨

C-b と S-b を adaptor-tokio の中に入れ、C-d の順序をバンドルの `spawn_system` に置く。理由は4つ。

1. port を動かさない。`SchedulerTick` は S6b で std と kernel が合わせた契約で、足す理由が tokio の事情だけになる（C-c を避ける）。
2. adaptor-tokio が kernel を呼ばない（S12 の「確かめること」、#952）。C-b と S-b はこの向きを変えない。
3. S-b は current_thread の全体停止を防ぐ。S-a は doc と要求で守るだけで、検査で落とせない。
4. 終了の順序（driver が終わるまで callback の資源を片づけない）は、持ち主がいる場所で決める。持ち主は組み立ての側である（`crate-split.md:559`）。adaptor は、待てる部品を渡すだけにする。

S-b の費用は未確認である。S12 の PR で、tick の間隔（最小 1ms、`scheduler.rs:32`）での受け渡しの費用を実測してから決める。実測が悪ければ、S-d に倒す。Drop の経路は、abort ではなく close のあと detach する形にし、doc に「await する口を使うこと」を書く。

公開のパス：`TokioTickDriver` を `fraktor_actor::tokio` に再公開するかは、#1045 の例外を増やす問いになる（§2.4）。バンドルが持ち主の型を自分で定義すれば、再公開は要らない。

## 2. S12 で消すもの（#1045）

#1045 の本文：<https://github.com/fraktor-io/fraktor-rs/issues/1045>。オーナーの方針は2つのコメントにある。

- 補足（2026-12-04）：<https://github.com/fraktor-io/fraktor-rs/issues/1045#issuecomment-7412085569>。「再エクスポートを禁止しているのに、再エクスポートしたいからは理由になりません」。旧いパスを保ちたいだけでは理由にならず、再公開に頼らない形を優先して比べる。
- 方針（2026-12-04）：<https://github.com/fraktor-io/fraktor-rs/issues/1045#issuecomment-7412162032>。再公開はライブラリの利用者向けの機能で、ライブラリ開発者が使う機能ではない。crate の中のコードが再公開のパスを使っている箇所を、定義元のパスに直す。どの再公開を残すかは、オーナーが後で決める。

#1045 の本文の「時期」：S11 と S12 の時点で、棚卸しと是正の案を判断する。公開のパスの削除や移行は、別の設計の issue を立て、オーナーの承認を取ってから実施する。

### 2.1 今ある組み込みの例外

出所：`j5ik2o/issue-950-s10-3-rules` の `tools/syn-check/src/rules/module_wiring/port_reexport.rs`（以下 `pr.rs`）と `tools/syn-check/notes/module-wiring.md`（以下 `mw.md`）。#1045 の本文の表は3行（17、10、1）だが、規則の PR の後は4つの一覧になる。

| 一覧 | 件数 | 定義 | 再公開してよい crate | 出所 | 承認 |
|:--|--:|:--|:--|:--|:--|
| PORT | 17 | `pr.rs:73-94` | `fraktor-actor-kernel`、`fraktor-actor`（移る間） | `fraktor_actor_port` | S1（#940）11件、S4（#943）5件、S6b（#942）の `TickOutcome` 1件（e36713） |
| ADAPTOR_STD | 10 | `pr.rs:104-122` | `fraktor-actor` | `fraktor_actor_adaptor_std`（optional、`std` が有効にする） | オーナー承認 |
| KERNEL_CRATE | 11 | `pr.rs:133-153` | `fraktor-actor` | `fraktor_actor_kernel`（`std` が `blocking-api` を有効にする） | e38154（ask の9型）、e38169（根の `kernel` と `TerminationWaitError`） |
| KERNEL（移る間だけ） | 1 | `pr.rs:164-168` | `fraktor-actor` | `crate`（`TerminationWaitError`） | |

合計は 17 + 10 + 11 + 1 = 39 件である。KERNEL の1件と KERNEL_CRATE の `TerminationWaitError` は同じ公開のパスの同じ型で、二重に数えている。S10-3 で KERNEL が消えると、公開のパスの数は 38 になる（#1045 本文の「二重に数えない」）。

### 2.2 一覧ごとの内訳と、外せるか

| 一覧 | ファイル | 項目 | なぜあるか | 外せる条件 | 外す段 |
|:--|:--|:--|:--|:--|:--|
| PORT | `src/kernel.rs`、`src/kernel/actor.rs`、`dispatch.rs`、`io/dns.rs`、`scheduler.rs`、`supervision.rs`、`sync.rs`（`pr.rs:78-93`） | `Clock`、`DeadLetterJob`、`DeadLetterTrampoline`、`WakeSignal`、dns の5件と id の3件、`TickOutcome`、`FailureCatcher`、`RunOutcome`、`LockFactory`、`RawLock` | port に移した型の旧い公開のパス `fraktor_actor::kernel::…` を保つ | 旧いパスを廃止する承認（別の設計の issue）が要る。承認が無い間は外せない。外すと型のパスが `fraktor_actor::kernel::…` から `fraktor_actor_port::…` に変わる | S12 では外せない。S10-3 で再公開する crate が `fraktor-actor-kernel` に移り、`fraktor-actor` の許可は消える（`issue-950-kernel-split-plan.md:38`、:195） |
| ADAPTOR_STD | `src/adaptor.rs`（`pr.rs:110-120`） | `CondvarSignal`、`RandomIdGenerator`、`RevolverSchedulerDriver`、`SenderThreadTrampoline`、`StdLockFactory`、`SystemClock`、`SystemHostDnsConfiguration`、`UnsupportedHostDnsPlatformError`、`UnsupportedIdGeneratorPolicyError`、`UnwindCatcher` | std の実装を `fraktor_actor::adaptor::…` の旧いパスで保つ | 同上。さらに、これは std の利用者の入口そのもの（`fraktor_actor::adaptor::SystemClock` など）である | S12 では外せない。S10-3 は「変えない」と固定済み（`issue-950-kernel-split-plan.md:102`、「adaptor-std の10件（変えない）」の節） |
| KERNEL_CRATE | `src/lib.rs`（`pr.rs:139`） | `kernel` | `fraktor_actor::kernel::…` の全部を1つの再公開で保つ | 同上。外すと kernel の型のパスがすべて変わる（`docs/migration.md` の表の規模） | 外す段は未定。オーナーの判断（`kernel-split-plan.md:37`） |
| KERNEL_CRATE | `src/adaptor.rs`（`pr.rs:140-151`） | `TerminationWaitError`、ask の9型 | S7、S9 で型が kernel に移ったので、旧い `fraktor_actor::adaptor::…` を保つ | 同上 | 外す段は未定 |
| KERNEL | `src/adaptor.rs` | `TerminationWaitError`（`crate::kernel::…` から） | S7 で型を kernel に移した後、kernel が分かれるまでの許可 | S10-3 の crates の PR で KERNEL_CRATE の同じ名前に替わり、一覧ごと消える（`pr.rs:158-168`、`mw.md:88-91`） | S10-3（S12 より前）。S12 の仕事ではない |

### 2.3 S12 が消せるもの、消せないもの

消せる：

| もの | 証拠 | 備考 |
|:--|:--|:--|
| KERNEL の1件 | S10-3 の crates の PR で消える。S12 の時点で残っていれば、消し忘れ | S10-3 がマージされていることを前提にする（未確認）。確かめ方は、`port_reexport.rs` に `SourceKind`/`KERNEL` が無く、`SOURCES` が3つになっていること |
| PORT の `fraktor-actor` を再公開してよい crate とする許可 | 同上（`pr.rs:68-72` の注） | 同上 |
| crate の中のコードが再公開のパスを使う箇所 | #1045 の2つ目のコメント。約80行の棚卸し（`kernel-split-plan.md:214`）。バンドルに残るのは `adaptor/channel_boundary.rs:7`、`:8`、`:11` の3行 | S10-3 で直す計画。S12 の PR で、新しい adaptor-tokio とバンドルの `tokio` の中のコードが再公開を使っていないことを、syn-check か走査で確かめる |

消せない（保つ）：

| もの | 理由 |
|:--|:--|
| PORT の17件、ADAPTOR_STD の10件、KERNEL_CRATE の11件 | 旧い公開のパスを保つ承認に基づく。外すのは旧いパスの廃止であり、#1045 本文が別の設計の issue とオーナーの承認を求めている。S12 の単独の判断では外せない |
| ただし、「保ちたいから」だけでは理由にならない（#1045 のコメント1） | 保つなら、再公開に頼らない形を比べる。次の節 |

外すのに使える証拠：
- 旧いパスの利用者がいないこと（`git grep` による、リポジトリの中と testkit の利用の棚卸し。外の利用者は未確認で、リポジトリからは見えない）。
- 新しいパスで同じ型が使えること（定義元のパスと、`TypeId` の同一性。`kernel-split-plan.md:246` の記載どおり）。
- 影響先、移行先、互換の期間、導入する版を書いた設計の issue と、オーナーの承認（#1045 本文）。

### 2.4 S12 で例外を増やさないこと

S12 と S11 の後半で、バンドルに `fraktor_actor::tokio::…` を足す（`crate-split.md:509`、:443-445）。ここで再公開を足すと、4つ目、5つ目の例外になる。

| 足したくなるもの | 規則への影響 | 推奨 |
|:--|:--|:--|
| `TokioTickDriver`、`TokioChannel`、`TokioSignal`、`TokioClock` の再公開 | 一覧 `ADAPTOR_TOKIO` を足す（`pr.rs` の `SOURCES` が5つになる）。#1045 に反する | 再公開しない。バンドルが newtype（`TokioBoundary` など、`crate-split.md:444`）か、`spawn_system` の持ち主の型を自分で定義する。利用者は必要なら `fraktor-actor-adaptor-tokio` に直接依存する |
| `fraktor_actor::tokio` をモジュールごと再公開 | `kernel` の根の再公開（`pr.rs:139`）と同じ形の例外になる | 同上 |

`issue-951-adaptor-tokio.md:46` は「再エクスポートの定義は、オーナーが後で決める」と書いている。S12 の PR も、この方針に従う。

### 2.5 #1045 の本題（例外をなくす構造）について、S12 で出せるもの

#1045 は「2〜3の案を比べる」ことを求めている。S12 の時点で出せる案は次のとおり。どれも決めるのはオーナーである。

| 案 | 中身 | 旧いパスの扱い | 例外の一覧 | 懸念 |
|:--|:--|:--|:--|:--|
| R-1 構造の規則 | バンドルの `src/lib.rs`、`src/adaptor.rs` に限り、(1) 依存の向きはバンドル → 分割した crate だけ、(2) 公開面は今の公開のパスと同じ名前の同じ型だけ、(3) std の下の再公開は std の feature のときだけ、を syn-check が機械的に確かめる（#1045 本文の候補） | 保つ | 個別の一覧は消え、規則に替わる | 再公開に頼ることは変わらない。コメント1の方針に反しないか、オーナーの判断が要る。「(2) 今の公開のパス」の基準を固定する場所（スナップショットか台帳）が要る |
| R-2 旧いパスの廃止 | 再公開をやめ、`docs/migration.md` で新しいパスへ移す。別の設計の issue を立てる | 廃止 | 一覧が空になる | 影響が大きい（型の表示は S10-3 で既に変わる、`kernel-split-plan.md:246`）。外の利用者が見えない（未確認） |
| R-3 モジュールの置き方 | バンドルの `kernel` モジュールを、定義元の crate のモジュールそのものにする（`pub extern crate` の別名など）。再公開の `use` ではなく、crate の別名で出す | 保つ | 構文の上では再公開が消える | `pub use` と同じ効果で、規則の回避になりうる。syn-check の判定を逃れる形は、人間の承認なしに入れない（除外と抑制は人間だけが決める） |

推奨：S12 では R-1 と R-2 の比較の材料（上の棚卸し、影響先の一覧）を出すところまでにし、R-3 は採らない。R-3 は規則を迂回する形で、オーナーのコメント1の趣旨に反する。

## 3. 判断が要る点

| # | 点 | 案 | 推奨 | 誰が決めるか |
|:--|:--|:--|:--|:--|
| 1 | step の走る場所（#1069） | S-a worker のまま、S-b `spawn_blocking`、S-c 専用スレッド、S-d 専用 runtime | S-b。実測（tick ごとの費用）が悪ければ S-d | 運用担当（設計）。S12 の PR で実測を付ける |
| 2 | close の引き渡し（#1069） | C-a abort のまま、C-b adaptor の async の口、C-c port の契約に足す、C-d バンドルの async の停止 | C-b と C-d の組み合わせ。port は動かさない | 運用担当。port を動かす案（C-c）を採るならオーナー |
| 3 | 終了の順序を持つ場所 | adaptor-tokio、バンドルの `spawn_system` | バンドル。adaptor は待てる部品だけ渡す | 運用担当（D8 の spawn の口の設計と同時） |
| 4 | S12 の spawn の口の形（port に置くか、組み立ての側だけにするか） | port に置く（§7）、バンドルだけに置く | 設計が無いので未確認。#1069 の2点は、どちらでも C-b、S-b で解ける | オーナー。D8 は S12 で別に判断する（`crate-split.md:474`） |
| 5 | `fraktor_actor::tokio::…` の再公開を足すか | 足す（一覧を増やす）、足さない（バンドルが自分で定義する） | 足さない。#1045 に反する | オーナー（再公開の定義は後で決める方針） |
| 6 | 既存の例外（一覧の合計39件、公開のパスでは38）のうち、S12 で外すもの | 外さない、PORT/ADAPTOR_STD/KERNEL_CRATE のいずれかの旧いパスを廃止 | S12 では外さない。S10-3 で消えるのは KERNEL の1件と PORT の `fraktor-actor` の許可だけ | オーナー（旧いパスの廃止は承認が要る） |
| 7 | 例外をなくす構造の案（R-1、R-2、R-3） | 上の表 | 材料を出し、決定はオーナー。R-3 は採らない | オーナー |
| 8 | crate の中の、再公開を通る参照（約80行） | — | S10-2 で定義元に直した（4bdc35ef5）。S12 では、新しい crate（adaptor-tokio の配線）が再公開を通らないことだけ確かめる | 運用担当 |
| 9 | `fraktor_actor::library_extension!` の旧パス（未決、推奨は (a)） | (a) 1件の承認を足す、(b) 廃止、(c) 転送する macro | #1045 の例外が1件増える点を、オーナーに伝えて決める。今の推奨は (a)（`kernel-split-plan.md:265`）。(b) か (c) なら例外は増えない | オーナーからオーナー |

## 4. 未確認

- S10-3 の crates 本体がマージされたか。`j5ik2o/issue-950-s10-3` はブランチとしてあるが、PR の状態を見ていない。
- PR #1066 のマージ。OPEN、MERGEABLE のままである。マージ後に `scheduler.rs` の行番号が動く。
- `spawn_blocking` の費用、blocking の pool の上限の影響。実測していない。
- 外の利用者が旧いパスを使っているか。リポジトリからは見えない。
- kernel の callback が step の中で inline に走る経路の細部（`light_array_revolver_scheduler.rs:463` 以降を読んでいない。#1069 の本文による）。
- S12 の spawn の口の形。設計が無い。

## 5. 運用担当の答え（2026-12-05）

| # | 点 | 決まったこと |
|:--|:--|:--|
| 1 | step の走る場所 | 設計を読むだけで決めない。S12 で `spawn_blocking` と専用の runtime の2案を同じ入力で試作して測り、結果で決める。測るのは、tick ごとの費用、close までの時間、runtime の worker を塞がないこと。worker のままの案は、同期の step が worker を塞ぐので外す |
| 2 | close の引き渡し | 推奨どおり。adaptor-tokio に await できる終了の口を足し、終了の順序はバンドルの `spawn_system` が持つ。port は動かさない |
| 3 | `fraktor_actor::tokio::…` | S12 では出さない。オーナーの決まりで、再公開は利用者向けの機能で優先度が低く、後でオーナーが決める。S8〜S12 では新しい利用者向けの再公開を足さない。バンドルが別の型を定義する案も、型の同一性が変わるので採らない。利用者は `fraktor_actor_adaptor_tokio` を直に使う |
| 4 | #1045 | S12 で消すのは、S10-3 で消える KERNEL の1件と、PORT の `fraktor-actor` の許可の消し忘れの確認だけ。PORT 17、ADAPTOR_STD 10、KERNEL_CRATE 11 は、旧い公開パスを保つ承認に基づくので残す。構造の案は材料として残し、crate の別名は採らない |

## 6. #1069 の試作の結果と決め（運用担当、2026-12-05）

試作は `probe/1069-tick-driver`（6b99a5fbf、run 47390754341、ubuntu の4コア、release で3回）。結果はそのブランチの `docs/design/issue-952-s12-prep.md` の §5 にある。

S12 は、step の走る場所を S-b（`spawn_blocking`）、close の引き渡しを C-b（`Notify` で抜けさせ、async の shutdown で終わりを await する。port は動かさない）で進める。

| 根拠 | 中身 |
|:--|:--|
| (B) worker を塞がない | どちらの案も、同じ runtime の別の task を塞がない。遅れの最大は 1.2〜2.0ms で、基準（100ms を超えると落ちる）を満たした |
| (C) 終わりの待ち | どちらの案も、shutdown は走っている step の終わりまで待ち、返った後に step は走らない。終わりを待たない対照は落ちた |
| (D) 時計 | S-b は、TokioClock と driver の眠りが同じ時計になる。S-d（専用の runtime）は別の時計になる |
| S-d を採らない理由 | driver ごとの runtime と、その Drop の決まりが要る |
| 費用 | S-b の step の費用は p50 で 24〜25µs。10ms の刻みで1コアの約 0.25%、1ms の刻みで約 2.5%（推定） |

S12 の実装で、刻みごとの step の数を測って、費用の推定を実測に置き換える。問題になる負荷が出たら S-d に倒す。

## 7. S12 の実装と確認

`TokioTickDriver` は step を1件ずつ `spawn_blocking` に渡す。眠る場合は Tokio の timer を使う。`close` は scheduler を閉じ、`Notify` で眠っている task を起こす。`shutdown` はループの join を待つので、成功後に callback が使う資源を片づけられる。待っている側がキャンセルされても、join handle を保持して次の呼び出しで待てる。`SchedulerTick` の契約は既存の3操作を使う。

系の非同期駆動では、バンドルが `fraktor_actor::adaptor::spawn_system` で `ActorSystem` を組み立てる。初期化で取り出した `ActorRef` は実行中も使える。kernel の `Future` が `TaskSpawner::spawn_blocking` に同期処理を1回ずつ渡し、join が済んでから次へ進む。`run_one` が呼ぶ scheduler の callback とアクターの処理、および `terminate` が呼ぶ終了処理は、同じ runtime の blocking pool で動く。仕事を待つ間は、境界の通知と kernel が求めた最短の期限を `AsyncWakeSignal` に渡す。Tokio 側は `TaskSpawner` を実装し、kernel から渡された処理を実行して join の結果を返す。`SpawnedActorSystem::shutdown` は停止を要求し、kernel の駆動を join する。

修正前は current-thread runtime で step が worker を塞ぎ、解放を送る task が step のタイムアウトまで動けなかった。ブランチ CI の `a_blocking_step_leaves_the_runtime_worker_free` が `SendError` で失敗した。 [修正前の CI](https://github.com/fraktor-io/fraktor-rs/actions/runs/47462696648/job/145491852232)

`spawn_system` の結合試験では、100 ms かかるアクター処理と scheduler callback をそれぞれ実行し、同じ current-thread runtime の別 task が予定した100回の起床（10 ms 間隔）からの最大遅れを測る。§6 の試作 (B) と同じく 50 ms 未満を合格とする。同期処理を worker に置いた対照では、アクター処理で 90.15 ms、scheduler callback で 91.39 ms 遅れ、両方が失敗した。blocking pool に渡すと、最大遅れはそれぞれ 1.83 ms、1.96 ms だった。 [対照のログ](https://github.com/fraktor-io/fraktor-rs/actions/runs/47466185935/job/145503460359#step:4:1) · [修正後の試験ログ](https://github.com/fraktor-io/fraktor-rs/actions/runs/47466349884/job/145504016717#step:4:1)

次の期限までの残り時間は join が終わった後に読む。駆動の permit を取らずタイマーの状態だけを読むので、待機を決める処理で終了の callback を実行しない。join を仮想時刻で 40 ms 遅らせた対照では、期限を過ぎた wheel の刻みまでさらに 10 ms 待とうとした。修正後は残り 0 ms を待ちの port に渡した。 [対照と修正後のログ](https://github.com/fraktor-io/fraktor-rs/actions/runs/47467575353/job/145508080595)

`tokio_tick_shutdown.qnt` は、step が始まる前、実行中、長い sleep 中の3経路を表す。バンドルの `tick_shutdown_replay` は `beginStep` で実際の step を待ち、`requestShutdown` で shutdown を poll し、`stepSleeps` で step を解放する。`wakeSleeper` または `stopReady` で join が終わり、`returnShutdown` の時点で step が残らないことを確認する。待たない対照は `returnShutdown` で step が残り、通知を失う対照は `requestShutdown` で task が wheel を持ったままになる。モデルの範囲は1台の driver と、完了可能な step、存続する runtime である。バンドルの結合試験では、待機からのメッセージ配送とタイマー、終了通知に別 task が答える経路を確かめる。

## 8. 本番の driver で測った step と CPU 時間

4コアの Ubuntu runner と Tokio 1.54.1 を使用した。実装の `TokioTickDriver` と `LightArrayRevolverScheduler` を2 worker の runtime で動かし、1回に4秒、各条件で5回測った。wheel に設定した刻みと同じ周期で、カウンターを1つ増やす callback を登録した。計測は release の実行ファイルを直接起動し、コンパイルを含まない。CPU 比は子プロセスのユーザー時間とシステム時間の合計を実時間で割った値で、1コアを100%とする。 [実行ログ](https://github.com/fraktor-io/fraktor-rs/actions/runs/47463574414/job/145494747607) · [計測コード](https://github.com/fraktor-io/fraktor-rs/tree/9c3f4997021ddb17b5a895cb06919f1c3ca08939/tools/tokio-tick-measure)

| 設定 | 刻みあたりの平均 step | 4秒間の callback | 1コアに対する CPU 比の中央値（範囲） |
|:--|--:|--:|--:|
| 10 ms | 2.000 | 399 | 0.87%（0.80–0.90%） |
| 1 ms | 1.470–1.473 | 1881–1894 | 3.28%（3.23–3.58%） |
| driver を起動しない runtime | — | — | 0.039%（0.038–0.041%） |

10 ms では、1回の `Advanced` と1回の `Sleep` が各刻みに入った。1 ms では、実時間で区切った1 ms の区間あたりの step は中央値0、p95 は3、最大4だった。`Advanced` は約4000回、callback は約1900回だった。CPU 比には runtime、wheel、callback と観測の費用が含まれる。§6 の1刻み1 step という仮定と受け渡しだけの推定は、この負荷での実測に置き換える。

1 ms では同じ wheel と timer に、S11 のように step を worker で実行する対照も加えた。2方式を交互に各5回測ると、4秒間の callback は `spawn_blocking` が1880–1886回、worker が1936–1937回だった。両方式とも `Sleep` が1秒間に約470–484回あり、callback 回数はその回数に近かった。この入力で1 ms ごとに callback が走ることは、どちらの方式でも確認できなかった。 [対照の実行ログ](https://github.com/fraktor-io/fraktor-rs/actions/runs/47463944949/job/145495956934)

