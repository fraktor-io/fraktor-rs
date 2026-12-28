# #1264 loom の試行：ロックと待ちの総当たりで過去の並行バグを捕まえられるか

## 結論

- 試行のとき、loom が届くのは、port の正規の経路を通るロック（`LockFactory` が作る `LockCell`）と、execution host の待ちの signal だけだった。kernel の非試験のコードで `LockCell` は 14 か所、port を通らない直の `spin::Mutex` は 30 ファイル 73 か所あった。
- #95 からは、`portable_atomic` の変数と fence も、筋書きごとにファイルを選んで loom に見せられる。既定のキューと起床のやり取りは、これで調べている（「[#95：atomic も loom に見せる](#95atomic-も-loom-に見せる)」）。
- #1264 を起こすきっかけになった 7 件（#1229、#1191、#1257、#1175、#1150、#1142、#983）には、どれも届かなかった。port を通らない `spin::Mutex`・atomic・`Arc` の所にあるか、系の全体が要るためである。候補だった #1191（`GatedExecutor` の permit）と #1229（`CoordinatedShutdown` の `driver`）も、`spin::Mutex` を直に使う（後述）。
- 捕まえたのは、main に入っていない直す前の版 1 件だけである。PR #1250 のレビューの段階で見つかり、同じ PR の a79cb2f で直したバグで、「容量 0 の有界の列で、送り手が空きを待ち続ける」ものである。直す前の `wait_for_room` を負の対照に置くと、loom は 6 回目の実行で deadlock として退ける。今の実装は全通りで通る。このバグは単一スレッドのユニット試験でも捕まる。
- 製品のコードは変えていない。`cfg(loom)` を書いたのは試験の crate（`tools/kernel-loom-tests`）だけである。
- 直の `spin::Mutex` を port 経由に寄せ、`RawLock` に試しの取得を足す作業は #1286 で扱う（#1191・#1229 の箇所から）。
- 試行では必須の CI に入れなかった。#1915 で `check` の job に入り、PR ごとに動く。

## 何を作ったか

| ファイル | 役目 |
|---|---|
| `tools/kernel-loom-tests/Cargo.toml` | ワークスペースを持つ独立の crate。kernel のソースを `kernel_src`（`tools/kernel-source-tests` と同じ symlink）で自分の lib として組む。`loom = "0.7"`。`cfg(loom)` は `check-cfg` で宣言する |
| `src/loom_lock_factory.rs` | port の `LockFactory` と `RawLock` を `loom::sync::Mutex` で実装する。ロックは 2 種類ある（[#2457](#2457-the-locks-that-the-tests-run-on)） |
| `src/bounded_wait.rs` | 本物の `Mailbox` と `BlockingBoundedQueue` を `LoomLockFactory` で組み、筋書きを2つ置く。負の対照の `QueueBeforeA79cb2f`（a79cb2f の前の `wait_for_room`）もここに置く |
| `tests/bounded_wait_loom.rs` | loom の execution host（`define_execution_host!`）と試験 3 件。host の signal は `src/loom_wait_signal.rs` が作る |
| `src/atomics.rs`（#95） | kernel のソースが `portable_atomic` という名前で見つけるもの。筋書きが選んだファイルの atomic と、すべての fence を loom のものにする。順序の指定を 1 種類だけ抜くこともできる（負の対照） |
| `src/loom_wait_signal.rs`（#2480） | port の signal を loom の condvar で実装する。以前は `tests/bounded_wait_loom.rs` の中にあった |
| `src/end_waits.rs`、`tests/end_waits_loom.rs`（#2480） | 系の終わりを眠って待つ呼び手と、それを起こす側のやり取り。終わりを進める側と、仕事を終える側のやり取り。筋書き 6 つと試験 5 件 |
| `src/default_queue.rs`、`src/wake_up.rs`、`tests/unlocked_send_loom.rs`（#95） | 既定のキューの送信・取り出し・件数・閉じる処理と、送信と実行の終わりの起床のやり取り。筋書き 7 つと試験 9 件 |
| `src/close_during_hand_over.rs`、`tests/close_during_hand_over_loom.rs`（#101） | メールボックスが閉じるのと、知っている実行器へ送り手が渡すのとのやり取り。閉じたメールボックスには、実行も実行器も残らない。筋書き 2 つと試験 2 件 |
| `src/linked_mailbox.rs`（#2480） | 上の筋書きが使う、実行器を知っているメールボックス |

実行は次のとおり。`--cfg loom` を付けないと試験は空になる。

```sh
RUSTFLAGS="--cfg loom" cargo test --release --manifest-path tools/kernel-loom-tests/Cargo.toml -- --nocapture --test-threads=1
```

試験の crate が kernel のソースを自分の lib として組むので、`pub(crate)` の `Mailbox` に直接触れる。kernel のユニット試験（`#[cfg(test)]` のモジュール）は `[lib] test = false` で組まない。それらは `tools/kernel-source-tests` が流す。execution host は `tests/` の試験のコードで定義するので、`links` は要らない（`scripts/check_execution_host_definers.py` の試験のコードの扱い）。

## 結果

macOS（Apple silicon）、`--release`、`-j2` で 3 回測った。

| 試験 | 版 | 結果 | loom の実行の回数 | 時間 |
|---|---|---|---|---|
| `a_sender_on_a_queue_of_capacity_zero_is_refused_in_every_order_with_the_close` | 今の実装 | 全通り通る | 4 | 0.3〜0.5 ms |
| `loom_finds_the_sender_left_waiting_by_the_queue_before_a79cb2f`（負の対照） | a79cb2f の前 | deadlock で退ける | 6 回目で失敗 | 0.5〜1.0 ms |
| `every_envelope_ends_once_when_a_waiting_sender_meets_a_take_and_a_close` | 今の実装 | 全通り通る | 6429 | 0.54〜0.78 s |

ビルドは、空の `target` から 24 秒だった（kernel のソースと loom を含む）。

回数は loom の実行（スレッドの切り替えの選び方 1 通り）の数で、状態の数ではない。loom は切り替えの回数に上限を置かず（`LOOM_MAX_PREEMPTIONS` を設けない既定）、同じ結果になる順序を省いて探す。そのため「全通り」は、loom の切り替えの点（loom のロック・condvar・スレッドの開始と終了）の間の順序すべてを指す。

### 捕まえたバグ（a79cb2f）

送り手が容量 0 の列に申し出て `Full` を受け取り、門を出る。そのあと送り手が待ちの一覧に入る前に、mailbox が閉じて待っている送り手を起こす。送り手はまだ一覧にいないので起こされない。直す前の `wait_for_room` は、容量 0 でも空きを待つ。そのため送り手は、誰も鳴らさない signal を待ち続ける。製品では待ち時間（最長 1 秒の区切り）が切れるまで眠る。

loom の host には時計が無く、待ちは signal でしか終わらない。そのため「待ち時間でしか終わらない待ち」は、全スレッドが止まった状態（deadlock）として出る。loom が報告した状態は `threads = [(Id(0), Blocked), (Id(1), Blocked)]` だった。主スレッドは送り手の `join` で止まり、送り手は condvar で止まっている。

このバグは、a79cb2f で足したユニット試験 `a_queue_of_capacity_zero_never_waits` でも捕まる。その試験は、1 スレッドで直接 `wait_for_room` を呼んで経過時間を見る。loom の試験は、閉じる処理が申し出と待ちの間に入る順序を自分で見つけ、時間に頼らずに失敗を出す。

### 2 つ目の筋書きの大きさ

満杯（容量 1）の列に送り手が待ち、消費側が 1 件取り、mailbox が閉じる。3 スレッドで 6429 回の実行になった。各封筒が「取られた」「閉じたときに抜かれた」「送り手に返された」のどれか 1 つで終わることを確かめる。ロックの数（門 1、列 1、signal 1 つずつ）と操作の数で順序の数が増える。この大きさなら 1 秒に収まる。

## 相性：no_std・spin::Mutex・atomic・Arc

| 同期の道具 | kernel での使われ方 | loom で差し替えられるか |
|---|---|---|
| `LockCell`（port の `LockFactory` が作る `RawLock`） | mailbox の門、各種の列（`UnboundedQueue`、`BoundedQueue`、`BlockingBoundedQueue` ほか）、`ManualExecutor`、`LiveActors` など、`LockCell::new` は非試験で 14 か所 | できる。`LoomLockFactory` を渡すだけで、製品の変更は要らない |
| 待ちの signal（`ExecutionHost::new_wait_signal`） | `BlockingBoundedQueue` の送り手の待ち | できる。試験の host が loom の condvar で signal を作る |
| `spin::Mutex` を直に | `GatedExecutor` の permit（#1191 の箇所）、`CoordinatedShutdown` の `driver` と `reason`（#1229 の箇所）、イベントバスほか。非試験で 30 ファイル 73 か所 | できない。loom はこのロックを見ないので、そこではスレッドを切り替えない。持ち手が loom のロックの所で切り替えられた後に別のスレッドが `spin::Mutex::lock` を呼ぶと、回り続けて戻らない見込みである（未測） |
| `portable_atomic` | mailbox の `processing`・`started`、`GatedExecutor` の `holder` ほか | できる（#95）。筋書きがファイルを選ぶ。選ばないファイルの atomic は、値は正しく読めるが、loom はそこで順序を分けない |
| `Arc`・`Weak`（`kernel::sync` の別名） | 共有の値すべて | 差し替えていない。loom 0.7.3 の `Arc` は参照数の増減ごとに切り替えの点を置く（`rt/arc.rs` の `branch`）。そのため drop の順序に関わるバグ（#1142、#983 の形）には効く見込みがある。ただし別名は `target_has_atomic` で選ぶだけで port を通らないので、差し替えには `cfg(loom)` の迂回が要る |
| `no_std` | kernel は `no_std`＋`alloc` | 支障なし。試験の crate が `cfg(loom)` のときだけ `std` を入れる |

loom のスレッドは 1 つの OS スレッドの上で動く。`std::thread::current().id()` と `std::thread_local!` は、loom のどのスレッドでも同じ値になった（`ThreadId(2)` と同じアドレスを実測）。そのため `kernel-test-host` のような「std のスレッドで文脈を名指す」host は、loom の下では全スレッドを 1 つの文脈とみなす。permit の再入の判定（#688）を loom で調べるには、host の `context_id` を `loom::thread_local!` で数え直す必要がある。今回の host は `None`（文脈を区別しない）を返す。

## #95：atomic も loom に見せる

既定のキューへの送信は、#95 でロックを取らなくなった。順序を決めるのは、キューの先頭の atomic と、mailbox の status の atomic と、`Mailbox::can_be_scheduled` の fence である。ロックだけを見る loom には、どれも見えない。

### 仕組み

- 試験の crate は、本物の `portable-atomic` を `plain-portable-atomic` という名前で使う。kernel のソースが書く `portable_atomic` は、この crate 自身の `src/atomics.rs` に届く。製品のコードは変わらない。
- `Watching::new(files, left_out)` が生きている間、`files` のファイルで作られた atomic は loom のものになる。どのファイルで作られたかは `Location::caller()` で分かる。fence は、すべて loom のものになる。
- ほかの atomic は本物のままにする。たとえば、ロックの持ち主の記録は持ち主だけが使うので、loom に見せても順序の数が増えるだけで、分かることは無い。
- `LeftOut` は、選んだファイルの `Acquire`、`Release`、または fence を抜く。製品のソースを変えずに、抜いた版が落ちることを確かめられる。
- 封筒の中の番号は `loom::cell::UnsafeCell` に置く。順序の付かない読み書きは、loom が causality violation として報告する。

### 結果

macOS 27（Apple M4 Max）、`--release` で 1 回測った。

| 試験 | 版 | 結果 | loom の実行の回数 | 時間 |
|---|---|---|---|---|
| `every_envelope_of_two_senders_ends_once` | 今の実装 | 全通り通る | 103,596 | 10.3 s |
| `the_envelopes_of_one_sender_keep_their_order` | 今の実装 | 全通り通る | 2,008 | 0.16 s |
| `a_queue_that_is_counted_does_not_look_empty_to_a_sender` | 今の実装 | 全通り通る | 6 | 2 ms |
| `no_message_is_stranded_when_it_comes_while_a_run_ends` | 今の実装 | 全通り通る | 385,793 | 24.8 s |
| `a_message_that_meets_the_close_of_its_mailbox_ends_once` | 今の実装 | 全通り通る | 7 | 3 ms |
| `loom_finds_the_envelope_read_before_it_is_written_without_acquire_or_release`（負の対照） | `Release` を抜く、`Acquire` を抜く | どちらも causality violation で退ける | どちらも 1,112 回目で失敗 | 0.11 s ずつ |
| `loom_finds_the_message_stranded_without_the_fence`（負の対照） | fence を抜く | 2 通目がキューに残るので退ける | 1 回目で失敗 | 0.2 ms |
| `whoever_loses_the_bit_to_a_run_finds_it_in_the_count`（#2532） | 今の実装 | 切り替え 4 回までの全通りで通る | 5,230 | 0.35 s |
| `loom_finds_the_run_that_counts_only_after_it_has_the_bit`（#2532、負の対照） | bit を取ってから数える | 数えられていない実行を見つけて退ける | 880 回目で失敗 | 0.05 s |

fence を抜いた版が落ちるのは、次の順序である。送信者は封筒を積んでから status を読み、まだ実行中だと見て帰る。実行の終わりは status の bit を下ろしてからキューを読み、空だと見て帰る。どちらも相手の書き込みを見ていないので、封筒は、だれも実行しないメールボックスに残る。同じ順序の指定を写した小さいプログラムを Apple silicon で 3,000 万往復させても、この順序は出なかった（#2319 のレビュー）。

#2532 の 2 つでは、2 つのスレッドが 1 つの mailbox の scheduled の bit を争い、取れなかった方が、生きている仕事の数（`ReservationTracker`）を読む。系の終わりも、この数が 0 かどうかで決まる。実行は bit を取る前に数に入るので、取れなかった方は、封筒を任せた実行を必ず数の中に見つける。順序が数十万通りを超えるので、`explore_within` で、動けるスレッドから切り替える回数を 4 回までにする。

### 分かったこと

- loom のどのスレッドにも順序付けられていない atomic に 2 つのスレッドが触れると、loom はそれも causality violation にする。atomic は最初に触れたときに作るので、筋書きは、スレッドを始める前に、見せる atomic に一度触れておく。
- loom の実行が終わると、その中で作った atomic は使えない。見せるファイルに `static` の atomic があってはならない。
- 筋書きの大きさは、スレッド 2〜4 つ、封筒 1〜3 通にした。封筒やスレッドを増やすと、回数が急に増える。
- loom は、C11 のメモリモデルが許す実行をすべて試すわけではない（loom の説明の「Relaxed Memory Ordering」）。`SeqCst` の読み書きは `AcqRel` として扱い、`SeqCst` の fence はそのまま扱う。#2480 から、試験の crate はこれを補っている（「[#2480：`SeqCst` の読み書きを loom に見せる](#2480seqcst-の読み書きを-loom-に見せる)」）。

## #2480：`SeqCst` の読み書きを loom に見せる

系の終わりを待つ呼び手は、自分の signal を登録してから、待つものが残っているかを見て眠る。起こす側は、変化を起こしてから、眠っている呼び手がいるかを見る。2 つの間に、両方が取るロックは無い。どちらかが相手の書き込みを見ることは、すべての `SeqCst` の読み書きと fence に付く 1 つの順序だけが約束する。終わりを進める側と、進める側が見つけた仕事を終える側も、同じ形で出会う。

### 仕組み

- loom は `SeqCst` の読み書きを `AcqRel` として扱うので、そのままでは、正しい実装でも両方が相手を見ない実行を試して、失敗を報告する。
- `src/atomics.rs` は、`SeqCst` の書き込みと fence に、loom が動かした順の番号を付ける。次の 2 つの読み取りには、いちばん新しい値を返す。
  - `SeqCst` の読み取り。その値が `SeqCst` で書かれたか、書いたスレッドの `SeqCst` の fence が後にあるとき。
  - `SeqCst` の fence の後の、それより弱い読み取り。その値が、fence より前に `SeqCst` で書かれたとき。
- ほかの読み書きには何も足さない。だから、1 つの指定だけを弱めても、loom は失敗を見つける。`SeqCst` の読み書きの横に fence を足す方法では、これができない。fence は、その後の弱い読み取りにも相手の書き込みを見せて、足りない指定を隠す。
- 1 つの順序は、loom が読み書きを動かした順である。`Relaxed` の読み取りは、相手が `SeqCst` の書き込みの後に書いた値を見せても、その `SeqCst` の書き込みを見せる約束をしない。この形でだけ起きる失敗は見つからない。
- `SeqCst` の書き込みの上に弱い書き込みが重なると、`SeqCst` の読み取りが両方より古い値を読む実行も試す。これは起きない失敗を報告することがある。
- `LeftOut::TotalOrder` は番号を付けず、`SeqCst` の読み書きを `Acquire` と `Release` に弱める。負の対照に使う。
- 順序が数十万通りを超える筋書きでは、`explore_within` で、動けるスレッドから切り替える回数を 4 回までにする。

### 結果

| 筋書き | スレッド | 今の実装 | loom の実行の回数 |
|---|---|---|---|
| `the_last_work_ends`（最後の仕事が終わる） | 2 | 全通り通る | 96 |
| `a_post_reaches_the_boundary`（境界に封筒が届く） | 2 | 全通り通る | 230 |
| `a_call_ends_beside_the_last_work`（最後の仕事の横で、別の呼び出しが終わる） | 3 | 切り替え 4 回までの全通りで通る | 18,448 |
| `the_end_completes_beside_the_last_work`（最後の仕事の横で、終わりが完了する） | 3 | 切り替え 4 回までの全通りで通る | 12,700 |
| `a_run_ends_beside_a_drive`（番が数の席を返す横で、終わりが始まる） | 2 | 全通り通る | 15 |
| `a_sender_gives_its_place_back_beside_a_drive`（郵便受けの印を取れなかった送り手が、数の席を返す横で、終わりが始まる） | 2 | 全通り通る | 22 |

負の対照は 2 つある。

- `LeftOut::TotalOrder` は 1 つ目と 3 つ目を「だれも起こさない呼び手」の deadlock で、5 つ目と 6 つ目を「席を返した側が見つけない終わり」で退ける。
- `LeftOut::Fences` は 1 つ目から 3 つ目を、同じ deadlock で退ける。

## #2457: the locks that the tests run on

`src/loom_lock_factory.rs` has two locks that keep the contract of the port. `LoomLock::run` chooses the one that `LoomLockFactory` makes.

- `SectionsOnly` writes only `lock` and `try_lock`, on `loom::sync::Mutex<()>`. The kernel runs every section inside one of the two.
- `TakeAndRelease` also writes `try_acquire` and `release`, on `loom::sync::Mutex<bool>` and `loom::sync::Condvar`. The kernel takes a free lock with them, as it does with the locks that the crates ship. The mutex is held only to look at the flag or to change it. So no guard lives while a section runs, and a section that unwinds does not poison loom's mutex.

The six tests of `tests/bounded_wait_loom.rs` and `tests/shutdown_wake_loom.rs` run on both. The other test files run on `SectionsOnly`, or on no lock of the port at all.

The counts are those of 2026-12-28 with loom 0.7.3. For `SectionsOnly` they replace the ones in the table of the trial above, which the kernel has outgrown since.

| Test | `SectionsOnly` | `TakeAndRelease` |
|---|---|---|
| `a_sender_on_a_queue_of_capacity_zero_is_refused_in_every_order_with_the_close` | 142 | 12,947 |
| `loom_finds_the_sender_left_waiting_by_the_queue_before_a79cb2f` (negative control) | deadlock at the 19th | deadlock at the 913th |
| `every_envelope_ends_once_when_a_waiting_sender_meets_a_take_and_a_close` | 63,909 | 111,821 with at most 4 switches |
| `a_loom_lock_runs_the_next_section_after_one_unwinds` | 1 | 1 |
| `the_run_ends_in_every_order_of_its_driving_and_a_wake_from_another_thread` | 82 | 30,022 |
| `loom_finds_the_wake_under_the_lock_of_1229` (negative control) | fails at the 1st | fails at the 1st |

One cell is not a complete search. `TakeAndRelease` goes through loom's mutex twice for each section, and with three threads the search of every order had not ended after nine minutes. There loom tries the orders that take the processor from a thread that could go on at most 4 times, which takes about 9 seconds. All other cells that pass are complete.

`loom_finds_the_thread_that_a_release_does_not_wake` shows that loom reaches the two calls. Its lock, `ReleaseWakesNobody`, is `TakeAndRelease` with a `release` that wakes no waiting thread; the end of a closed section still wakes one. The first model of the table then ends in a deadlock at the 3rd interleaving.

## #1191 と #1229 を対象にしなかった理由

- #1191 の箇所（`GatedExecutor::take_permit`）は、`spin::Mutex<()>` の `try_lock` を直に使う。port の `RawLock` には `try_lock` が無い。loom で調べるには、`RawLock` に試しの取得を足して permit をそこへ移すか、`kernel/sync.rs` に `cfg(loom)` の別名を置くかが要る。前者は port の変更、後者は port を通らない迂回で、どちらもこの試行の範囲を越える。そのうえ再現には系の全体（executor、mailbox、testkit）が要り、ロックの数から見て順序の数が大きすぎる見込みである（未測）。
- #1229 は open で、直した版がまだ無い。通知元が mutex を持ったまま `wake` を呼ぶと、同じスレッドで poll が同じ mutex を取って止まる。この止まり方は 1 スレッドで決まって起きるので、順序の総当たりは要らない。`driver` も `spin::Mutex` を直に使う。

## 手間

- crate の雛形（Cargo.toml、lib、symlink）：`tools/kernel-source-tests` を写せば済む。
- `LoomLockFactory` と loom の host：合わせて 100 行ほど。ほかの箇所でもそのまま使える。
- 筋書き 1 つ：本物の型を組んで 20〜30 行。負の対照は、直す前の関数を試験の側に写して trait の実装に差し込む。`MessageQueue` のように公開の trait で差し込めるときは、製品に手を入れずに済む。
- つまずいた点：`Mailbox` の操作は `MailboxCell` の実装を要求する（実行しないセル `NoCell` を置いた）。`Envelope` は `Debug` を持たないので `expect` が使えない。

## 広げる候補

port の `LockFactory` か host の signal を通る箇所なら、同じ形ですぐ書ける。

1. `BlockingBoundedQueue` の残り：消費側が待ちの一覧を取り出してから鳴らすまでの間に閉じる順序（PR #1250 で CodeRabbit が挙げ、遅れだけと判断したもの）。遅れを「待ち時間でしか終わらない待ち」として見るなら、loom で順序を確かめられる。
2. `ManualExecutor` の列と `MailboxRun` の受け渡し（`LockCell` と `try_schedule` の `fetch_or`）。`fetch_or` は、`mailbox/status.rs` を選べば loom に見える（`src/wake_up.rs`）。
3. `BoundedQueue`・`ControlAwareQueue` の申し出と閉じる処理の並び（`SenderAdmissions` の atomic を見せる）。`UnboundedQueue` は #95 で済んだ。

`spin::Mutex` を直に使う 73 か所（permit、`CoordinatedShutdown`、イベントバスなど）は、`LockCell` へ移したものから順に対象に入る。移す作業は #1286 で扱う。移すかどうかは、ロックの種類を port に任せるという設計（`kernel/sync.rs` の doc）の問題で、loom のためだけに決めることではない。

## 必須 CI

試行のときは、広げるかが決まっていなかったので、必須の CI に入れなかった（#1264 の「やらないこと」）。#1915 で `check` の job の 1 ステップになった。筋書きを足すときは、このステップの時間が長くならないように、回数を見て大きさを決める。
