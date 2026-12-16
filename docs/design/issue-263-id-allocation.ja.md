# #263　割り込みからも使える ID の採番

[English](./issue-263-id-allocation.md) | 日本語

64 ビットの原子操作を持たないターゲットでは、採番する間だけ critical section に入る。カウンターは用途ごとに独立し、各用途では ActorSystem 間で共有する。64 ビットの原子操作を持つターゲットでは、ActorRef の ID と無名の子の名前は、各カウンターの生存中に 64 ビットの番号を使い切らない運用を前提に一意となる。採番のために actor、ref、リストに Arc を足す必要はない。

## 1. 今の形と、割り込みが戻れなくなる条件

設計初稿 `293ebd1` の前提を main `96210eb` と照合した。以下の行番号はこの main を指す。表のファイルは `crates/fraktor-actor/src/` 以下にある。3 本とも初期値は 0 で、更新前の値を返す。

| 用途 | 採番する箇所 | 呼び手と番号の使い道 |
|---|---|---|
| 無名の子の名前 | `kernel/executor/executor_value.rs:70,99–101` の NEXT_SPAWN を relaxed の fetch_add で進める | 同ファイル 2086、2137、2458、2521、3320 行で番号の前に `$` を付ける |
| ActorRef の識別 | `kernel/actor_ref/actor_ref_value.rs:275,278–285` の NEXT_ID も同じ加算。next_actor_ref は generation を 0 にして ref を作る | executor_value.rs の 657–659 行のガーディアン、973、1121、1874、2171、3324、4429 行の ref、`adaptor/ask_future.rs:285` の返信先。ActorRef の等価判定は id と generation の組を見る（actor_ref_value.rs:303–306） |
| NodeId の所属リスト | `kernel/double_linked_list/double_linked_list_value.rs:31,85–90` の NEXT_LIST を fetch_update と checked_add で進める | 公開の DoubleLinkedList::new と、これを呼ぶ Default（376 行）。同じリスト内のノード番号は別に 312 行で進める |

#234 段 0 の `662c851`（PR #262）で core の AtomicU64 を portable-atomic に替えた。`crates/fraktor-actor/Cargo.toml:16` は fallback と critical-section を有効にする。`Cargo.lock:98–101` の版は 1.15.0。thumbv7em-none-eabihf の rustc cfg は atomic 幅 8、16、32、ptr を持つ。portable-atomic の `src/imp/mod.rs:344–381` では ptr CAS があるため 64 ビットには lock-based fallback が選ばれる。critical-section feature を有効にするだけではこの選択は変わらない。

同版の `src/imp/fallback/seq_lock_common.rs:14–42` では、書き手が swap で LOCKED を取り、後続の書き手は解放を待ってスピンする。割り込みを先に止める経路には privileged cfg が要る。現行の通常ビルドで、単一コアのスレッドが取得直後に中断され、割り込みハンドラが同じ採番をすると、ハンドラが戻るまで元の書き手は解放できない。Relaxed を強めても進行順は変わらない。

embassy adaptor は今後の実装である。現行 CI（`.github/workflows/ci.yml:98–103`）も thumbv7em では型検査までで、上記は依存のコードから導いた停止条件である。

## 2. 採番方式の比較

| 案 | 一意性と割り込み時の進行 | std の費用、公開 API と #234 の所有 |
|---|---|---|
| 32 ビットの CAS | 1 語に世代と番号を詰めれば割り込み側が更新できるが、組の数は合計でも 2^32 個。上位と下位を別々の語にすると、桁上がりの途中で再入して旧世代の番号を再発行しうる | native 64 の std は現状のままにできる。公開型を u64 に保っても実用上の上限が下がる。Arc は不要 |
| **64 ビット非対応のときだけ critical section** | u64 全体を一度に読み替える。対象の割り込みは更新後に処理する。割り込みを止める時間は読み取り、検査、書き込みまで | native 64 は relaxed の原子更新。非対応時は採番ごとに区間へ 1 回入る。公開シグネチャも Arc の置き場所も保てる。最終バイナリが環境に合う排他実装を選ぶ |
| ActorSystem に移す | 各 system が 0 から採番すると別 system の ref が等しくなる。system 番号の一意な割当てが別に要り、同じ system への割り込みにはなお排他が要る | std の system 間の競合は減る。単独で作れるリストに system を渡すと API が変わる。採番器を各 ref に Arc で配ると #234 の境界外に共有所有が広がる |

### 既存の AtomicU64 を使い続ける案（助言 A）

#263 の候補には portable-atomic のビルド設定を変える方法もある。特権命令を使える環境なら `portable_atomic_unsafe_assume_privileged` で割り込みをマスクしてから fallback のロックを取れる。単一コアかつ特権命令で対象の割り込みをすべて止められる環境なら `unsafe-assume-single-core` も選べる。いずれも portable-atomic 1.15.0 の `critical-section` feature と同時に有効にするとコンパイルエラーになる（同版 README 149–150 行）。下流の依存グラフ全体でこの feature を外し、実行環境が前提を満たすと保証できる場合に限る。汎用の kernel にはこの仮定を置かず、非対応幅の採番に限って下流が排他実装を選べる案を採る。

## 3. 採番器と下流のリンク契約

kernel 内の非公開の採番器に初期値を渡し、3 本の static からそれぞれ使う。更新前の値を払い出す。オーナー決定に従い、`cfg(target_has_atomic = "64")` では現行の原子操作を維持する。

| ターゲットと用途 | 更新方法 | u64 の上限での振る舞い |
|---|---|---|
| native 64 の NEXT_ID・NEXT_SPAWN | `portable_atomic::AtomicU64` の `fetch_add(1, Relaxed)` | MAX を払い出すと内部値が 0 に戻る。次の採番は 0 を再発行するため、各用途で番号を使い切らないことを運用の前提とする |
| native 64 の NEXT_LIST | 現行の `fetch_update(Relaxed, Relaxed, …)` で `checked_add(1)` を行う | 最後の払い出しは MAX − 1。以後は値を MAX に保ち、既存の文言で panic する |
| 64 ビット原子操作のないターゲットの 3 用途 | `critical_section::Mutex<core::cell::Cell<u64>>` の区間内で旧値を読み、`checked_add(1)` が成功したときだけ書き戻す | 最後の払い出しは MAX − 1。以後は値を MAX に保ち、区間を出てから panic する。NEXT_LIST の panic 文言は現行どおり |

64 ビット原子操作のないターゲットでは critical-section 1.2 を直接の依存にする。文字列化と ref の構築は区間の外で行う。NEXT_LIST はどちらのターゲットでも、初期値 0 から 2^64 − 1 個のリストを作成できる。実装時に DoubleLinkedList::new の公開説明もこの成功数に合わせる。

反論レビューでの採番ループの実測値を示す。Apple M4 Pro、aarch64-apple-darwin、rustc 1.100.0、portable-atomic 1.15.0 の release ビルドで、各スレッドが同じカウンターを 100 万回更新した。各方式を予熱し、順序を入れ替えて各 7 回測った中央値である。

| スレッド数 | fetch_add → checked fetch_update（ns/件、1 回目） | 同じ測定の 2 回目 |
|---|---:|---:|
| 1 | 1.87 → 1.90 | 1.84 → 1.86 |
| 4 | 8.21 → 15.12（1.84 倍） | 9.36 → 13.63（1.46 倍） |

checked fetch_update は競合時に CAS を再試行しうる。表の値は採番 1 件の費用であり、actor 生成全体やメッセージ配送の時間は未計測である。

**既存の no_std 利用者の移行。** thumbv7em の下流で `fraktor-actor` の既定 feature を切り、公開の `DoubleLinkedList::<u8>::new()` を呼ぶだけでも、新たに critical-section の提供者が必要になる。初稿時の main（0ca2c2f）では提供者なしで最終リンクできた。3 本を置き換えた試作はライブラリの型検査を通るが、同じ下流の最終リンクで `_critical_section_1_0_acquire` と `_critical_section_1_0_release` が未解決になった。既存アプリは、すでに HAL が提供していればその実装を使い、未提供なら環境に合う実装を一つ最終バイナリに組み込む。単一コア Cortex-M なら採番を呼びうる通常割り込みをすべてマスクして元の状態に戻せる HAL 実装を使う。NMI や HardFault からの採番は対象外。複数コアなら同じ区間がコア間も排他する実装を要する。64 ビット非対応の std ビルドでは critical-section の std 実装を選べるよう、crate の std feature から依存側へつなぐ。kernel の分岐は atomic 幅だけに置く。

**親設計への反映（助言 B）。** 実装に合わせて #234 §3.2 の C1 に「64 ビット原子操作がない場合、この 3 本は critical section 内で更新し、環境側が排他実装を提供する」という例外を加える。§3.7 の embassy の表にも同じ分岐と HAL の責任を書き、adaptor の割り込み入力には §4 の順序を使う。段 0 の記述は当時の実装記録として残す。

同じ調査で FSM の NEXT_INSTANCE（`kernel/actor/fsm.rs:74,167`、初期値 1）にも同じ停止条件が見つかる。embassy 上で FSM を使う段にはこの採番も初期値を保って移す。arrival_notice.rs の count は通知の計数で、別の利用経路として adaptor 導入時に確認する。3 本の修正だけで kernel 全体の割り込み安全性を保証することはできない。

## 4. 実装の受け入れ条件（Mac 上）

- **ホストでの境界試験（助言 C）。** 用途ごとに、製品の更新操作を使うテスト用の個体を u64::MAX − 1 で初期化する。native 64 の NEXT_ID と NEXT_SPAWN は、3 回の払い出し値が順に MAX − 1、MAX、0 となる。native 64 の NEXT_LIST と critical section 版の 3 用途は、1 回目が MAX − 1、2 回目と 3 回目が panic で、内部値は MAX に留まる。NEXT_LIST の既存の panic 文言も確認する。critical section 版の本体は 64 ビット非対応の target でだけ kernel に組み込む。試験は `scripts/issue-263/irq-model` が同じソースを別の実行ファイルに組み込み、試験の側の提供者で流す（ホストと、qemu-user 上の armv5te。CI の `id-allocator` ジョブ、#986）。
- 32 ビットの桁上がりには初期値 0xffff_ffff を使い、次の 2 回が 0xffff_ffff、0x1_0000_0000 になることを確かめる。複数スレッドで 1 個体から採った値を集め、ソートすると初期値からの連番が過不足なく並ぶことも見る。別 system の ref が衝突しないことと、別リストの NodeId を受理しないことは各公開入口から確かめる。
- **割り込みの順序（助言 D）。** Mac 上の模型で、外側のマスクが解除された状態からスレッドが旧値 n を読み、書き戻す前に同じカウンターを使う IRQ を pending にする。IRQ は保留され、スレッドの払い出し値が n、区間を出てから処理する IRQ の値が n+1 となり、両方が期限内に完了することを確かめる。外側ですでにマスクしていた場合は、内側の release 後も pending のまま、外側の解除後に初めて IRQ が n+1 を受け取る。これで IRQ が先に採番した場合を区別できる。
- **thumbv7em の最終リンク。** Mac で `cargo check -p fraktor-actor --no-default-features --target thumbv7em-none-eabihf` を通したうえで、別の no_std バイナリから `default-features = false` で依存する。開始関数、パニックハンドラー、アロケーターを用意し、開始関数で `core::hint::black_box(DoubleLinkedList::<u8>::new())` を呼んで採番をリンク対象に残す。単一コア Cortex-M の例は `cortex-m` 0.7.10 の `critical-section-single-core` を有効にし、`extern crate cortex_m;` で提供者を組み込む。開始関数名を entry として、下流で `RUSTFLAGS="-C link-arg=--entry=entry" cargo build --release --target thumbv7em-none-eabihf` が成功し、ARM EABI の実行 ELF が得られることを合格条件とする。採番経路の生成コードで acquire、更新、release の順を確認する。インライン化されていれば、マスクと復元の間に更新があることを見る。反論レビューの試作では、Mac 上でこの提供者を組み込み、静的リンク済みの 32 ビット ARM EABI5 実行 ELF が生成されたことを確認した。

Cortex-M 実機で同じカウンターに IRQ が再入した際に双方の採番が完了するかは、未測定のため未確認である。割り込みの保留時間も未測定である に従い、今回の受け入れ範囲は Mac 上の試験、thumbv7em のクロスリンクと生成コードの確認までとする。

## 5. Pekko との差の一覧

環境の違いとして一覧に 1 行要る。Pekko v2.0.0 の `actor/src/main/scala/org/apache/pekko/actor/ActorCell.scala:389–396` では個体を識別する uid に ThreadLocalRandom の Int を使い、0 だけを引き直す。過去の uid との衝突検査はない。fraktor のカウンターには、別々に作った ref を区別する役割がある。JVM には Cortex-M の割り込みマスクに対応する原典の行がない。新しい差を導入する PR に先立ち、#263 を根拠に差の一覧に加える行の文案を示す。

| 区分 | 話題 | 原典の行 | fraktor の振る舞い | issue | 戻す段・入る PR | 状態 |
|---|---|---|---|---|---|---|
| 環境の違い（no_std の割り込み） | 64 ビット原子操作のないターゲットでの ID 採番 | 割り込み排他の対応箇所なし。uid の用途は ActorCell.scala:389–396 | 対象の割り込みを短時間保留し、用途別の u64 を更新する。排他実装は実行環境が提供する | #263 | 環境固有のため維持 | — |
