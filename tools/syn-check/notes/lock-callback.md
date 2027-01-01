# lock-callback（#1266、旧 lint なし）

ロックのガードが生きている区間で、呼んだ側が持たないコードを呼ぶことを違反にする。fraktor-rs のロック（`spin::Mutex`、`std::sync::Mutex`、`RwLock`）は再入できないので、呼んだ先が同じロックを取ると戻らない。PR #1258 の `StashBuffer`（`T::clone` と `PartialEq` をロックの中で呼ぶ）と #1229（future の読む mutex を持ったまま `wake` を呼ぶ）がこの形だった。CLAUDE.md の「ロック保持中に外部オブジェクトを `drop`／コールバック実行しない」を、構文で確かめられる範囲で機械の検査にする。

旧 fraktor-rs の lint には無い。新しく作った規則である。

## 状態：既定で有効（#1287）

main（dde045c25）で 25 件の違反が出たので、直すまでは既定では動かさず、CI の別の段で警告として流していた。直した bug は #1282（Switch）・#1283（Index）・#1284（testkit）・#1285（test-support）・#1433（FailureCatcher の置き換え）と、先行調査の `with_cell`・`update_readiness`・`keep_termination_callback_failure` の書き換えである。

警告の段のあいだに、#1456 が `coordinated_shutdown_value.rs`（`reason` の置き換え）と `termination_watcher.rs`（`timer` の置き換え）で新しい違反を 2 件足した。どちらも古い値は `None` で今は止まらないが、#1287 で古い値を取り出してガードの外で落とす形に直し、規則を既定で有効にした。今は既定の `syn checker` の段（CI と `scripts/check_pr.sh`）が違反で落とす。

#4077 で、#3916・#3928・#1745 が抜けた 3 つの穴（利用者のキーの比較と検索、`with` の区間の中の利用者の実装、ロックの中のログとイベントの発行）をふさいだ。main（a5b1950efd）で出た違反は、名前が同じだけの別の型を除いて 8 件で、どれも抑止せずに直した。`scan_async_stage.rs` の 3 件は値の `Clone` を区間の外へ出し、`setup_stage.rs` は口を `Arc` で持つ形にした。`timer_scheduler.rs` の 3 件（写しを返すのに `read` という名前）と `file_durable_state_store.rs`（索引の更新なのに `publish` という名前）は、名前を変えた。

## 何を見るか

### ガード

次の式を、ロックを取ってガードを返す式とみなす。

- 引数の無いメソッド呼び出し `lock()`、`try_lock()`、`read()`、`write()`、`try_read()`、`try_write()`、`upgradeable_read()`
- 関数呼び出し `lock(..)`、`try_lock(..)`（`crate::kernel::sync::lock(&mutex)` など）
- 同じファイルにある関数で、戻り値の型に `Mutex` か `RwLock` を含み `Guard` で終わる名前の型（`MutexGuard`、`RwLockReadGuard`、`Option<spin::MutexGuard<..>>` など）があるものの呼び出し。PR #1258 の `fn lock(&self) -> MutexGuard<'_, StashState<T>>` がこれに当たる

後ろに `unwrap()`、`expect(..)`、`unwrap_or(..)`、`unwrap_or_else(..)`、`unwrap_or_default()`、`?`、`.await` が続いても、ガードを返す式のままとみなす。

### ガードが生きている区間

- `let` で名前に束ねたガード（`let guard = ..`、`let Some(guard) = .. else { .. }`、`let guard: MutexGuard<..> = ..`）は、同じブロックの終わりまで生きる。同じブロックの文として `drop(guard)`（`mem::drop`、`core::mem::drop` も）があれば、そこで落ちる
- `let` の右辺が、末尾の式でガードを返すブロック、`unsafe` のブロック、`if`（どちらかの枝）、`match`（どれかの腕）であるときも、束ねたガードとみなす。`let v = &mutex.lock().field;` や `let v = &*mutex.lock().unwrap();` のように、ガードの中の場所を借りる `let` も、一時のガードが `let` の終わりまで延びるので、束ねたガードとみなす
- 同じ名前の `let` で隠しても、前のガードはブロックの終わりまで生きる。`drop(name)` は、その時点で名前が指す束縛（最後の `let`）だけを落とす。それが値の束縛なら、ガードは落ちない
- 同じブロックの `let` で束ねた名前に `name = mutex.lock()` と代入し直すと、その束縛はまたガードを持つ。ガードを持たないことが明らかな値（リテラル、`()`、`None`、中身がそのどれかの `Err(..)`）を代入し直すと、持っていたガードは落ちる。判じられない値（`result.or_else(..)` など）の代入では、ガードは生きているとみなす。`drop` と同じく、外側のブロックの束縛への代入は追わない
- `let _ = mutex.lock();` や `let Ok(_) = mutex.lock() else { .. };` のように名前を束ねないパターンでは、ガードは `let` の終わりで落ちる。`let _ = &*mutex.lock().unwrap();` のように借りるときは、一時のガードが延びるので束ねたガードとみなす。借りた参照を `drop` しても、代入し直しても、延びたガードはブロックの終わりまで生きる。代入 `v = &*mutex.lock().unwrap();` では一時のガードは延びず、文の終わりで落ちる
- 名前に束ねない一時のガード（`self.lock().messages.contains(m)`）は、それを作った文が終わるまで生きる。式の中では、ガードを作った後に評価される部分（メソッドの鎖の先、後ろの引数、代入の左辺）が区間に入る
- 次の頭で作った一時のガードは、本体の間も生きる。`match` の頭（すべての腕）、`if let` の頭（then の側。else は入らない）、`while let` の頭、`for` の頭。`let` を含まない `if` と `while` の条件で作ったガードは、条件の評価で落ちる
- ブロックの末尾の式で作った一時のガードは、そのブロックを出ると落ちる（edition 2024）
- 区間の中で書いた閉包の本体も、区間に入るとみなす（`iter().map(|m| m.clone())` は区間の中で呼ばれる）。`async` のブロックの本体は入らない

### 呼んだ側が持たないコード

ガードが生きている区間で次を呼ぶと違反にする。`Waker::wake`、封筒への問い、型引数の trait の実装、利用者のキーの検索、ログとイベントの発行は、`with` に渡した閉包リテラルの本体の中でも同じに見る（#4077）。

- **`Waker::wake`**：引数の無い `wake()` と `wake_by_ref()`
- **`MessageEnvelope` への問い**：引数の無い `marker_type_id()`、`message_type_id()`、`receive_timeout_type_id()`。利用者が実装できる trait の関数へ届き、そこからシステムを使えるので、同じロックを取り直し得る（PR #2458 の `table.with(|t| t.contains(&m.marker_type_id()))`）。先に型を取り出し、区間の外で尋ねる形（`let marker = m.marker_type_id(); table.with(|t| t.contains(&marker))`）は報告しない
- **閉包と関数の値の呼び出し**：
  - 関数の引数や、パターンで束ねた名前（`for handler in ..`、`|h| ..`、`if let Some(f) = ..`）を関数として呼ぶ。小文字で始まる名前だけを見る。`let f = |..| ..;` のようにその場で書いた閉包は、書いた本人のコードなので除く。除くのは、呼んだ位置でその名前が指す `let` が閉包リテラルを束ね、その後に閉包リテラル以外を代入し直していないときだけ。`let` のタプルや構造体のパターン、`for`・`match`・`if let`・`while let` のパターン、閉包の引数で同じ名前を束ねると、そのスコープの間は名前が隠れる
  - フィールドや式が持つ閉包を呼ぶ（`(state.on_change)(x)`）
  - 型が閉包（`impl Fn..`、`&dyn FnMut..`、`Box<dyn FnOnce..>`、`Fn..` で縛った型引数）の引数を、メソッドに渡す（`iter.for_each(&mut f)`）。`push`、`push_back`、`push_front`、`insert`、`register`、`replace`、`set` は引数を持たせるだけなので除く
- **`with` の区間の中で呼ぶ引数の閉包**：メソッド `with` に渡した閉包リテラルの本体で、型が閉包の関数の引数を関数として呼ぶ（`self.gate.with(|gate| read(&gate.cell))`）か、持たせるだけのメソッド（上の `push` など）でないメソッドに渡す（`gate.cell.as_ref().map(read)`）。同じ名前の局所の束縛（`let read = || 1;`、閉包やパターンの引数）が隠している呼び出しと、`async` のブロックの本体は報告しない。ガードを持ったまま `with` を呼ぶと、区間の中の呼び出しは上の「閉包と関数の値の呼び出し」で 1 回だけ報告する。`LockCell::with` の区間はロックの中なので、呼んだ側のコードがロックの中で走る。区間から値を取り出し、区間の外で呼ぶ形（`let n = self.inner.with(|s| s.len()); count(n)`）は報告しない
- **`with` の区間へ値で持ち込んだ閉包の `Drop`（#1424）**：関数の引数のうち、参照でない利用者の閉包（`impl Fn..`、`Fn..`（親に閉包の trait を持つ同じファイルの trait も含む）で縛った型引数、`Box<dyn Fn..>`、同じファイルの型の別名を展開してそれらに当たるもの）またはその値を受け継いだ局所の束縛（`let boxed = Box::new(callback);` など）を、`with` に渡した閉包リテラルへ値で持ち込み、閉包のどれかの道で無条件に持たせも（`push`・`push_back`・`push_front`・`insert`・`replace`・`set`、代入）外へ返しもしない形を違反にする。同じファイルのヘルパ関数・メソッド（`SystemTerminationCallbacks::register` など）へ渡したときは、その本体もたどって持たせる・返す・落とし得るを判定する。ヘルパが返した値を `with` の中で `.is_ok()` や文末の `;` で捨てる形も違反にし、`.err()`・`.ok()` などで区間の外へ返す形は報告しない。`with` の引数や内側の束縛で隠された名前、`&` で借りただけの参照、区間の中で呼ばれて上の規則で既に報告した引数は報告しない。判定の中核は `tools/syn-check/judge/src/section_drop.rs` にあり、Lean 4（`tools/lean/tooling/syn-check`）で証明している
- **ガードの中の代入で落ちる古い値**：ガードが生きている区間の代入で、行き先に至る道（`*self.event_sink.lock() = ..` のフィールドの鎖、または `let mut slot = self.event_sink.lock(); *slot = ..` で束ねたガードが通ったフィールド）に、ファイルの構造体が `dyn` か閉包の型（`Arc<dyn EventSink>`、`Box<dyn FnOnce()>`、閉包で縛った型引数）で宣言したフィールドがあるもの。閉包で縛った型引数は、関数と `impl` の型引数のほか、フィールドを宣言した構造体の型引数（自身の並びと `where` 節、`impl` がその構造体のものなら `impl<G: Fn()> Renamed<G>` の `G` の境界も）から読む（#1606）。境界の trait は、同じファイルの trait が親の trait（`trait Callback: Fn()`、親の親も）に閉包の trait を持てば閉包の trait とみなす。境界の trait は名前でなく、境界を書いた所の mod から mod の道・`self`・`super`・`use`（`as` の付け替えも）をたどって指す trait で引く（#2007）。同じ名前の別の trait（別の mod の `Callback`）の親は読まない。`use` の道は、edition 2018 からの規則どおり、書いた mod から解く（`crate::`・`self::`・`super::` で始まらない道も crate の根でなく今の mod から）。関数の本体の中の `use` は mod の名前に数えず、そのブロックの中では同じ名前の外側の import を隠す（関数の中のインライン `mod` 直下の `use` は、その `mod` の import として数える）。指す先が分からないとき（`crate::` や先頭の `::` から始まる道、glob の `use`、別のファイルや crate の trait）は親をたどらない。同じファイルの型の別名（`type SharedSink = Arc<dyn EventSink>`、型引数つきの `Handler<u32>`、別名の別名も）は、別名の先の型で見る。別名の型引数は、使う所で与えた型に置き換えて読む（`type Slot<T> = Option<T>` の `Slot<F>` は `F` で、別名の中の `T` は外の同じ名前の型引数とも同じ名前の別名とも取り違えない。別名の中で使わない型引数に渡した型は見ない。省いた引数は既定の型で読む。引数は const の型引数も数えた宣言の位置で当てる）。既定の型は型引数ごとに一度だけ読み、同じ別名の同じ型引数へ戻る既定の型はそこで止める。構造体の型引数は、同じ名前の別名より先に効く。別名は一度だけ展開して使い回す。名前の無いフィールド（`self.0`）は、`impl` の対象の構造体が同じファイルにあるときだけ、その構造体の宣言の何番目かで引く。置き換えた古い値の `Drop` がガードの中で走る（#868）。`with` に渡した閉包リテラルの本体の代入も同じに見る。閉包の最初の引数（`self.event_sink.with(|slot| *slot = ..)` の `slot`）を、`with` の受け手が通ったフィールド（`event_sink`）の場所とみなし、その本体の中の代入は区間の中とみなす。束ねたガードへの書き込みとみなす行き先は、束ねた名前から `-`・`!` 以外の段（フィールド、添字、`*`、括弧、メソッド呼び出し、`?`、`&`）をたどったもの（`*slot.as_mut().unwrap() = s`、`*slots.get_mut(&key)? = s`、#1607）。メソッドの戻り値は、ライフタイムの省略の規則で受け手から借りるとみなす。`'static` や別の引数から借りた参照を返すメソッドでも報告する（誤検出側に倒す）。束ねたガードの行き先のフィールドは、ブロック・`if`・`match` が返すガードではその末尾の式から、同じ名前に別のロックを代入し直したときはその式から読み直す。ガードを借りて別の名前に束ねた参照（`let inner = slot.as_mut().unwrap();`、`let entry = slots.entry(key).or_insert(..);`）は、`with` の区間の引数と同じく、元のガードが通ったフィールドの場所とみなす（#1849）。借りた束縛の欄は、元のガードが通った欄に、ガードから借りた場所までに通った欄（`&mut state.handler` の `handler`）を足したもの。借りた束縛はガードを持つとはみなさない（借用の規則で、ガードより先に終わる）。束ねた名前そのものへの代入（`slot = other.event_sink.lock()`）はガードを付け替えるだけなので報告しない。古い値を `replace`・`take` で取り出してガードや区間の外で落とす形と、`get_or_insert` は報告しない。フィールドは名前で引くが、`self` の上で読むフィールド（`self.sink`）は、`impl` の対象の構造体が同じファイルにあれば、その構造体の宣言だけで引く（#1608）。持ち主の分からない受け手（局所の変数や引数のフィールド）は、同じ名前のフィールドのどれかが当たれば違反とみなす
- **`Runnable` の実行と `Drop`（#2617）**：`Runnable`（`fraktor_actor_port::Runnable`）は型を消した `FnOnce()` で、走らせても落としても、呼んだ側が持たないコードが走る。ガードが生きている区間と、`with` に渡した閉包リテラルの本体の中で、次を報告する
  - 宣言の型が `Runnable` の引数かフィールドへの、引数の無い `run()`（`task.run()`、`self.task.run()`）と、道で書いた `Runnable::run(..)`
  - 宣言の型が `Runnable` を値で持つ引数かフィールドの `drop(..)`（`mem::drop` も）
  - `Runnable` を値で持つフィールドの代入での置き換えと、`with` の区間へ値で持ち込んだ `Runnable` の引数が落ち得る道。どちらも上の閉包の判定が、`Runnable` を `FnOnce` と同じに扱って見る

  `run`・`drop` の判定が見るのは構文だけで、`Runnable` を局所の束縛へ追わない（#1982。生の `syn` の AST の上でデータフローを真似ない）。型は引数とフィールドの宣言から読み、道の最後の名前が `Runnable` かで決める。値で持つとは、`Runnable` そのものか、下の「値で持つ」の入れ物・配列・タプルの中にあることをいい、同じファイルの別名は展開する。参照の先は持つとみなさないので、`&Runnable`・`Vec<&Runnable>`・`Option<&Runnable>` を落としても報告しない。直し方は、ガードの中では取り出すだけにし、ガードを落としてから走らせるか落とすこと
- **型引数の trait の実装**：構文には型が無いので、境界つきの型引数を手がかりにする。境界は `impl` と関数の型引数、`where` 節から読み（同じファイルの trait の親の trait も、代入の判定と同じく指す trait で引いて含める）、`Ord` は `PartialOrd`・`Eq`・`PartialEq` を、`PartialOrd` と `Eq` は `PartialEq` を含むとみなす。型が型引数を「値で持つ」とは、型引数そのものか、参照・スライス・配列・タプルの中か、`Option`・`Result`・`Box`・`Vec`・`VecDeque`・`LinkedList`・`BinaryHeap`・`BTreeMap`・`BTreeSet`・`HashMap`・`HashSet`・`Mutex`・`RwLock`・`RefCell`・`Cell`・`LockCell` の型引数の中にあることをいう。`Arc<T>` やそのほかの型（`Behavior<T>` など）の中の `T` は値で持たない。それを写しても `T` の `Clone` は走らないとみなす
  - `PartialEq`：`==`、`!=`、`eq`、`ne`、`contains` で、受け手か引数（`&`、`*`、括弧を外して）が、`PartialEq` で縛った型引数を値で持つ型の関数の引数であるもの（`message: &T` と `T: PartialEq` の `messages.contains(message)`）
  - `PartialOrd`：`<`、`<=`、`>`、`>=`、`partial_cmp`、`lt`、`le`、`gt`、`ge` で、同じく
  - `Ord`：`cmp`、`binary_search` で、同じく
  - `Clone`：（`Clone` の判定では、別名の既定の型の中の別名は展開しない。既定の型が使う所の型引数を持ち込むのは、前の型引数を通してだけなので、`B = Vec<A>` は読むが `B = Other<A>` の `Other` の中は見ない）`clone`、`cloned`、`clone_from`、`to_vec`、`to_owned` で、受け手に至る道（メソッドの鎖、添字、`?`、`&`、`*`）でファイルの構造体が宣言したフィールドを読むなら、その宣言の型で決める。宣言の型は代入の判定と同じ情報で読む（#1848）。境界は関数と `impl` の型引数に、フィールドを宣言した構造体の型引数（自身の並び・`where` 節・`impl` が与える型）を足し、同じファイルの trait の親の trait（`trait Message: Clone`）も境界に含める。同じファイルの型の別名は先の型で、別名の型引数を使う所の型に置き換えて見る。`self` の上のフィールドは `impl` の対象の構造体の宣言で、名前の無いフィールドは `self` の上でだけ引く。どれかが `Clone` で縛った型引数を値で持てば違反（PR #1258 の `messages: VecDeque<T>` の `front().cloned()`）、どれも持たなければ違反にしない（main に入った直しの `VecDeque<Arc<T>>`、`Option<Behavior<T>>`）。そのフィールドを読まないときは、受け手がその型引数を値で持つ型の関数の引数であるか、関数の戻り値の型がその型引数を値で持つ（`fn head(&self) -> Option<T>`）なら違反

- **利用者のキーの比較と検索（#4077）**：利用者のキーとは、`Hash`・`Eq`・`PartialEq`・`PartialOrd`・`Ord` のどれかで縛った型引数か、型引数なしで利用者の実装へ届くキーの型（`TimerKey`）をいう
  - 比較：上の `PartialEq`・`PartialOrd`・`Ord` の判定は、受け手か引数が `TimerKey` を値で持つ型の関数の引数か、そう宣言した同じファイルの構造体のフィールド（`timer.key == *key`）であるときも当たる（#3916 の `ActorTimers`、#3928 の `StubbedTimerScheduler`）
  - 検索：`get`、`get_mut`、`contains`、`contains_key`、`insert`、`remove`、`remove_entry`、`entry`、`get_key_value`、`retain` で、最初の引数（`&`・`*`・括弧と、引数の無い `clone`・`to_owned`・`borrow`・`as_ref`・`into` を外して）が利用者のキーを値で持つ引数かフィールドであるもの。または、受け手が、キーの型に利用者のキーを値で持つ `HashMap`・`HashSet`・`BTreeMap`・`BTreeSet` と宣言した同じファイルのフィールドであるもの（`modes: Mutex<HashMap<TimerKey, _>>` の `self.modes.lock().get(&local)`、`state.modes.get(&local)`）。見るのは呼び出しの式そのものだけで、受け手が局所の名前（`let guard = self.modes.lock();` の `guard`、`with(|modes| ..)` の `modes`）なら、それがどのフィールドから来たかはたどらず、渡すキーだけで決める（#1982）。フィールドの型は、`Option`・`Box`・`Mutex`・`RwLock`・`RefCell`・`Cell`・`LockCell` と参照だけを通して中の map を見る。`Vec<HashMap<TimerKey, _>>` の `remove(0)` や `HashMap<u32, HashMap<TimerKey, _>>` の `get(&0)` は、外側の入れ物の操作なので当たらない。受け手とフィールドの間には、ロックを取る・包みをはがす・借りるメソッドだけを認めるので、`map.values().next().unwrap().get(0)` は当たらない。`Vec<K>` のような並びの `contains` は、フィールドの宣言では当てず、比べる引数が利用者のキーのときだけ当てる。位置で引く `keys.remove(index)`・`keys.insert(index, key)` も当たらない。`retain` はキーを引数に取らないので受け手だけで決める。落とすキーの `Drop` が区間の中で走る
  - `TimerKey` という名前の型は 3 つある。利用者の `Eq` と `Hash` を呼ぶのは `fraktor-actor-typed` のものだけで、stream のステージの番号（`async_time::TimerKey`）と remote のタイマーの列挙（`fraktor_remote_port::TimerKey`）は利用者のコードを呼ばない。`use` はたどらず（#1982）、書いた構文だけで分ける。`crates/stream/` と `crates/remote/` の下のファイルの `TimerKey` と、道に `async_time` か `fraktor_remote_port` を書いた `TimerKey`（`async_time::TimerKey`）を除き、ほかの `TimerKey` は利用者のキーとみなす（誤検出側に倒す）。この 2 つの群の crate は `fraktor-actor-typed` のキーを使わない。ほかの群から stream か remote のキーをロックの中で引くなら、道をそのモジュールから書く
- **ログとイベントの発行（#4077）**：名前が `publish`、`report_failure`、`report_dispatch_failure` のメソッドと、道の最後がその名前の関数（`EventStream::publish(&stream, event)`）の呼び出し。利用者の購読者・ロガー・報告先へ届き、そこから同じロックを取り直し得る。受け手の型は見ず、名前だけで決める。ロックの中で使う、発行でないメソッドにはこの名前を付けない（`ChangeIndex::record` はそうして名前を変えた）。呼んだ側が予約した枠（#3985 の `LeaseProvider::get_lease` の `slot.get_or_create(..)`）はガードではないので、枠を取ったままのログは報告しない

### 対象外にする本体：`RawLock` の `lock` と `try_lock`

`RawLock`（`fraktor_actor_port::sync::RawLock`）を実装する `impl` の、`lock` と `try_lock` のメソッドの本体だけは見ない。対象外はこの 2 つだけで、同じ `impl` のほかのメソッド、ほかの trait の `lock`、固有の `impl` の `lock` は対象のままである（フィクスチャ `raw_lock.rs`）。

規則の目的は、呼んだ側が持たないコードをガードの下で走らせないことである。`RawLock::lock` と `RawLock::try_lock` の本体は閉区間ロックそのもので、ガードを取って `section` を呼ぶ。`try_lock` は #1380 が足した、待たずに入る同じ区間で、取れなければ `section` を呼ばずに `false` を返すだけである。`section` は `LockCell::with` が渡す閉包で、不変条件 I16（`kernel/sync/lock_cell.rs` の `LockCell` の文書）により、セルの値を出し入れするだけの kernel の閉包である。アクター、参照、ハンドラには届かず、利用者のコードを呼ばない。だから規則の目的がこの本体には当たらない。`section` が利用者のコードを呼ばないことは、`LockCell::with` の閉包を書く側で守る（下の「既知の限界」のとおり、この規則がその閉包の中で見るものは限られる）。

この除外は、オーナーがレビュー経由で #1266 で許可した（2026-12-06）。条件は、範囲を `lock` メソッドの本体に限ること、I16 を根拠としてこの箇所と規則のコードに書くこと。`try_lock` への広げは、オーナーが承認した（2026-12-06、#1287）。範囲をさらに広げるには、改めて許可が要る。main ではこの除外で `fraktor-actor-adaptor-std/src/sync.rs` と `fraktor-actor-kernel/src/kernel/sync/spin_lock_factory.rs` の本体が対象外になる。

### 対象のファイル

試験、ベンチ、example のファイル（`tests/`、`benches/`、`examples/` の下と、`tests.rs`、`*_test.rs`、`*_tests.rs`）は対象外。試験のコードは本番のロックの使い方を縛らない。`tests/ui/` の下は、規則自身のフィクスチャのために対象のまま。

## 既知の限界

構文だけで判定するので、次のものは見えない。誤検出を減らすことを優先し、見逃しは限界としてここに書く。

- **ガードの型は見ない。** 名前で `lock()` などを拾うので、ロックでない型の同名のメソッドもガードとみなす。逆に、別のファイルにあるガードを返す関数（`gated_executor.rs` の `take_permit` など）は、名前が `lock` と `try_lock` でなければ拾えない
- **`LockCell::with` の閉包の中で見ないのは、引数でない閉包の呼び出しである。** 引数の閉包の呼び出し・渡し・値持ち込み `Drop`、代入、`Waker::wake`、型引数の trait の実装、利用者のキーの検索、発行は見る（#4077）。パターンで束ねた閉包（`|hooks| for hook in hooks { hook(); }`）とフィールドが持つ閉包の呼び出しは見ない。受け手が `LockCell` かどうかも見ないので、スレッド局所の変数の `with` も区間とみなす。`try_with` は区間とみなさない。ガードを返さず閉包を渡す形なので、上のガードの区間には当たらない。閉包の中を丸ごとガードの区間とみなすと、kernel が自分で書いた閉包の中の呼び出しまで違反になる。引数の閉包を区間の中で呼ぶ・渡す形は、呼んだ側のコードを区間で走らせるので見る（オーナーが、`I16` の文書で守る形をやめ、区間の外で呼ぶ形に直すと決めた）。値で持ち込んだ閉包がどれかの道で落ち得る形も見る（#1424）。代入は、`.lock()` のガードだけを見ていたときに、#1286 段2 が `lock()` を `with` へ書き換えると見えなくなったので、区間の中も見るようにした
- **代入の腕の条件は見ない。** `if slot.is_none() { *slot = Some(v) }` や `match` の `None` の腕の代入も、古い値は `None` だが違反にする。`get_or_insert` などで書く
- **`with` へ値で持ち込んだ閉包の解析は同じファイルのヘルパまで（#1424）。** 別のファイルにある未知のメソッドへ渡す形は本体が見えないので保守的に落とし得るとみなす。同じファイルのヘルパ追跡は循環呼び出しを検知して打ち切り、深さの上限は 32 段である。型推論は行わず、利用者の任意の型の `Drop` 一般は対象外である
- **型引数の trait の実装は、関数の引数と戻り値の型と、同じファイルの構造体のフィールドの宣言からしか見ない。** 閉包の引数の型は分からないので、`state.items.iter().any(|x| x == y)` で `x` と `y` がどちらも型引数の値でも、`y` が型を書いた関数の引数でなければ見逃す。`String` 同士の比較を `S: PartialEq` の `impl` の中で書いても誤検出しないための線引きである。`Clone` は、フィールドを読まない受け手では戻り値の型で見るので、`T` を値で返す関数の中でロックを持ったまま `Arc` の局所変数を `clone` すると誤検出する。逆に、フィールドの型が値で持たない形から取り出した値の `clone` は見逃す。`Box<dyn Any>` を `downcast_ref::<T>()` してから `cloned()` する形（`test_support/actor_handle.rs:138`、#1285 に手で書いた）や、閉包の中の `value.clone()`（`index_value.rs:270`、#1283 に手で書いた）がこれに当たる。同じ名前のフィールドが別の構造体にもあるときは、どれかが値で持てば違反とみなす
- **代入の型の情報は同じファイルからしか引かない（#1606、#2014）。** 構造体・型の別名・trait の宣言が別のファイルにあると、フィールドの型、別名の先、親の trait が分からず見逃す。持ち主の分からない受け手の名前の無いフィールド（局所のタプルの `pair.0`）は、どのタプルの構造体とも見なさない。タプルはどの型でも `0` という名前を持つので、名前で引くと誤検出が多すぎる。同じファイルの宣言の種類ごとの引き方は次のとおり（`crate::`・`$crate::`・先頭 `::`・glob import・ブロック内の `use` / 宣言による隠蔽は未解決として展開しない）：

  | 宣言の種類 | 引き方 |
  | --- | --- |
  | 構造体（欄の持ち主・型引数） | 書いた所の `mod` から `mod` の道・`self`・`super`・`use` で解く（#2014） |
  | 型の別名 | 書いた所の `mod` から `mod` の道・`self`・`super`・`use` で解く。道で書いた別名（`sinks::Shared`）も先を読む（#2014） |
  | trait（境界の親） | 書いた所の `mod` から `mod` の道・`self`・`super`・`use` で解く（#2007 / #2013） |
  | ガードを返す関数 | 名前で引く |
- **ガードから借りて別の名前に束ねる形は、借りる式の形で決める（#1849）。** `let inner = &mut slot.items;` と、受け手の中を借りて返すメソッド（`as_mut`・`as_deref_mut`・`get_mut`・`deref_mut`・`borrow_mut`・`first_mut`・`last_mut`・`get_or_insert`・`get_or_insert_with`・`or_insert`・`or_insert_with`・`or_default`、後ろの `unwrap`・`expect`・`?` も）だけを借りるとみなす。ほかのメソッドで借りた参照（`iter_mut().next()` など）への書き込みは見逃す。逆に、この名前のメソッドが受け手と関係の無い参照を返す型では誤検出する
- **利用者のキーは、宣言に書いた型からしか見ない（#4077）。** 局所の束縛の型は追わない（#1982）。別のファイルの構造体のフィールド同士の比較（`active.key == message.key()`）や、ロックの中で呼ぶ同じ型のメソッドの先にある比較（`self.timers.lock().position_of(&local)`）は見逃す。map を局所の名前から引き、キーも局所の値である形（`let guard = self.modes.lock(); guard.get(&local)`、`with(|modes| modes.get(&local))`）も見逃す。ガードの下では、引数の名前は閉包やパターンの同じ名前で隠れても引数とみなす（`|(key, ..)| *key == send_key` を、関数が `key: TimerKey` を取るときに報告する）。ガードの無い `with` の区間の中では、隠した名前は引数とみなさない（`with(|value| *value == 0)`）。`TimerKey` のほかに、型引数なしで利用者の実装へ届くキーの型を作ったら、`user_key.rs` の `names_user_key` に足す
- **発行は名前からしか見ない（#4077）。** ロックの中で呼んだ同じファイルや別のファイルのメソッドの中の発行、`log.error(..)` のようなほかの名前のログの呼び出しは見逃す
- **`Debug`、`Display` の実装と、代入で置き換える以外の `Drop` は見ない。** `format!` の中の `Debug`（マクロの中は見ない）は対象外。`Hash` は、上の「利用者のキー」の検索でだけ見る。`Drop` は、`dyn` か閉包の型のフィールドを代入で置き換える形だけを見る。`remove`・`clear`・`truncate` で落とす値、局所変数の型、別のファイルの構造体のフィールドは見ない
- **`Runnable` の `run` と `drop` は、宣言に型を書いた引数とフィールドを直接使う形だけを見る（#2617）。** 束縛や式を通る値は追わない（#1982）。`let`・`if let`・`match`・`for`・閉包の引数で束ねた `Runnable`（`if let Some(task) = tasks.pop_front() { task.run(); }`）、ほかの関数やメソッドが返した値、受け取り手の無い値（`tasks.pop_front();`、`let _ = ..`、`Some(_)` のパターン）、`clear()`・`truncate(..)`、使わずスコープの終わりで落ちるもの、別のファイルの構造体のフィールドと別名は見逃す
- **マクロの中は見ない。** `format!`、`assert!`、`vec!` などの引数の中の呼び出しは対象外
- **`drop(guard)` は同じブロックの文としてだけ見る。** `if` の中など入れ子の中で落としたガードは、ブロックの終わりまで生きているとみなす（誤検出側に倒す）。ガードを別の関数に渡して落とす形、`mem::forget`、別の変数への移動も追わない
- **区間の中で書いた閉包は、その場で呼ばれるとみなす。** 区間の中で作って後で呼ぶために持たせる閉包も、その本体の呼び出しを違反にする（誤検出側に倒す）
- **トレイトのメソッドを経由した呼び出しは見ない。** ガードの下で `self.handler.on_event(..)` のように trait object のメソッドを呼ぶ形は、閉包と同じ危険があるが、型が分からないので対象外
- **`Expr::Path` の閉包の呼び出しは名前で決める。** パターンで束ねた名前と同じ名前の自由関数を呼ぶと、閉包の呼び出しとみなす
