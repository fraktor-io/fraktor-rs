# 利用者の guardian を与えて系を作る口と、systemActorOf に当たる口の設計（#267・#734・#1206）

[English](./issue-267-guardian-and-system-actor.md) | 日本語

状態：設計。systemActorOf に当たる口（#1206）は、この文書と同じ PR で実装する。guardian を与えて系を作る口（#734）は、続きの PR で実装する。

固定の版：fraktor-rs main `89827d88e825`、Pekko v2.0.0 `9fbd2283b1cf`。行番号は、fraktor は `crates/actor/kernel/src/kernel/` からの相対、Pekko は `actor/src/main/scala/org/apache/pekko/actor/` からの相対である。

## 目的

actor-typed の計画（`docs/design/actor-typed-plan.md` §2 の面 2・20、§5.3）は、系の上で動く typed の試験（T1 以降）が、kernel の次の2つの口を待つと見立てた。

1. 利用者の guardian を与えて系を作る口（#267 の問い3、#734 の ActorSystemSpec ケース 19）
2. `systemActorOf` に当たる口（#1206。typed の `TestProbe` と receptionist が使う）

この文書は、#267 の3つの問いに答え、2つの口の形と振る舞いを決める。

## 結論

- **systemActorOf**：`ActorSystem::system_actor_of(props, name)` と `WeakActorSystem::system_actor_of(props, name)` を足す。`/system` の下に名前つきの子を作り、`ActorCreationError` で拒否を返す（§3）。
- **guardian を与える構築子**：`ActorSystem::with_guardian(name, boundary, setup, guardian: Props)` を足す。原典では `ActorSystemImpl` の引数 `guardianProps` に当たり、`private[pekko]` である。typed が別の crate から使うので、fraktor では `pub` にする（運用判断、2026-12-05）。既存のシグネチャは変えない（§4）。
- **guardian を与えた系の `/user`** は、組み込みの擬似の guardian ではなく、与えた Props で作る本物の cell にする。`/user` の handle の識別子は変えない（§4.2）。
- **外からのトップレベルの生成の拒否**：`ActorCreationError` に変種 `UnsupportedOperation(UnsupportedOperationException)` を足す。原典の `UnsupportedOperationException` に一対一に対応する（運用判断の案 A、2026-12-05）。網羅の match を直す（§4.4）。
- **#267 の問い1（実行の場所を渡す口）の実装は #256 に回す**（§2）。
- **#267 の問い2（guardian を読む口）**：`ActorSystem::guardian()` と `system_guardian()` を、原典の `ExtendedActorSystem.guardian`・`systemGuardian`（`ActorSystem.scala:764`、`:769`）に当たる口として #734 の PR で足す。guardian の dispatcher を読む口は原典に公開のものが無いので足さず、#256 で決める（§2）。

## 1. 原典の振る舞い

| 面 | 原典（Pekko v2.0.0） |
|:--|:--|
| guardian を与える | `ActorSystemImpl(name, config, classLoader, defaultExecutionContext, guardianProps: Option[Props], setup)`（`ActorSystem.scala:827-834`）。`@InternalApi private[pekko]`。typed の `ActorSystem.createInternal` が `guardianProps = Some(PropsAdapter(GuardianStartupBehavior(...)))` で呼ぶ |
| `/user` の作り | `LocalActorRefProvider.guardian`（`ActorRefProvider.scala:565-591`）。与えた Props の `LocalActorRef` を、deployer を引かずに直接作る。router にもしない。親は root guardian。dispatcher は、Props が親と同じ（`DispatcherSameAsParent`）を指すときは既定の dispatcher、ほかは Props の dispatcher。mailbox は Props の mailbox |
| 組み込みの `/user` | `Props(classOf[LocalActorRefProvider.Guardian], guardianStrategy)` を internal dispatcher で作る |
| 起動の順 | `_start`（`ActorSystem.scala:1090-1110`）：`provider.init` が root を始め、`/system` に `/user` を watch させ、root に `/system` を watch させる（`ActorRefProvider.scala:620-627`）。このとき `/user` と `/system` が作られる。その後に dead letters の listener、unsubscriber、拡張の順 |
| 外からの生成の拒否 | `actorOf(props)`・`actorOf(props, name)`（`ActorSystem.scala:944-967`）。`guardianProps` があれば `UnsupportedOperationException`。文言は typed の guardian かどうか（`isTypedGuardian`、`:1366-1367`）で変わる |
| guardian の終わり | `/system` は `/user` を watch していて、`Terminated(/user)` で終了の段に入る（`ActorRefProvider.scala:346-377`）。その後に root が止まり系が終わる |
| guardian の失敗 | 親の root guardian の `rootGuardianStrategy` は、どの失敗も Stop にする（`ActorRefProvider.scala:525-529`）。`/user` が止まり、上と同じく系が終わる。`whenTerminated` は失敗にならない（root 自身は失敗していない） |
| `systemActorOf` | `systemGuardian.underlying.attachChild(props, name, systemService = true)`（`ActorSystem.scala:941-942`）。名前は `checkName` で検査する |
| `systemService` | `LocalActorRefProvider.actorOf`（`ActorRefProvider.scala:665-700`）は、引数に受け取るが本体で使わない。deployment は `lookupDeploy` で引く |
| `/system` の監督 | `systemGuardianStrategy = SupervisorStrategy.defaultStrategy`（`ActorRefProvider.scala:539`） |

## 2. #267 の3つの問いへの答え

### 問い1：系へ実行の場所を渡す口

原典は `ActorSystem(name, config, classLoader, defaultExecutionContext)` と `BootstrapSetup.defaultExecutionContext` で、既定の dispatcher が使う `ExecutionContext` を渡す。fraktor では、dispatcher の実行の場所は #256（#234 段5：std のスレッドプールの dispatcher）が決める。今の kernel の dispatcher は manual の dispatcher だけで、外から渡す実行の場所が無い。

答え：**`ActorSystemSetup` に入れる値として渡す**。原典の `BootstrapSetup` は `ActorSystemSetup` の要素であり、fraktor も設定を型つきの setup で渡す（`ActorSystem::with_setup`）。新しい構築子の引数にはしない。値の型と、dispatcher がそれをどう使うかは #256 で決め、実装も #256 で行う。

### 問い2：guardian と、guardian がどの dispatcher で動くかを外から読む口

原典の公開の口は `ExtendedActorSystem.guardian` と `systemGuardian`（`ActorSystem.scala:764`、`:769`）で、どちらも `InternalActorRef` を返す。ActorSystemDispatcherSpec は、guardian の dispatcher を `guardian.asInstanceOf[ActorRefWithCell].underlying.asInstanceOf[ActorCell].dispatcher.id` で読む。これは内部の型への cast で、公開の口ではない。

答え：

- `ActorSystem::guardian() -> ActorRef` と `ActorSystem::system_guardian() -> ActorRef` を足す。原典と一対一に対応する公開の口である。今は `resolve_actor_ref(&root.with_child("user"))` で同じ handle を引けるが、typed の系の `tell` は guardian に送る（`ActorSystemAdapter.tell`）ので、名前のついた口にする。#734 の PR で足す。
- guardian の dispatcher を読む口は足さない。原典に公開の口が無く、試験専用の口は足さない決まりである。ActorSystemDispatcherSpec のそのケースをどう移すかは、dispatcher の識別子を持つ #256 の後に決める。#267 は、この延期と問い1 の #256 への回しを含めて、設計が main に入れば閉じる（運用判断、2026-12-05）。

### 問い3：利用者が guardian を与えて系を作る構築子

答え：`ActorSystem::with_guardian(name: &str, boundary: Arc<dyn ShardBoundary>, setup: ActorSystemSetup, guardian: Props) -> Self`。§4 で振る舞いを決める。

## 3. systemActorOf に当たる口（#1206）

```rust
impl ActorSystem {
  pub fn system_actor_of<'name>(
    &mut self,
    props: Props,
    name: impl ActorNameArg<'name>,
  ) -> Result<ActorRef, ActorCreationError>;
}

impl WeakActorSystem {
  pub fn system_actor_of<'name>(
    &self,
    props: Props,
    name: impl ActorNameArg<'name>,
  ) -> Result<ActorRef, ActorCreationError>;
}
```

- 名前の引数は `actor_of_named` と同じ `ActorNameArg` にする。`None` は原典の `null` の名前に当たり、`actor name must not be null` で拒む。
- 原典は拒否を例外で投げる。fraktor は名前つきの生成の口（`actor_of_named`）と同じく、`ActorCreationError` を返す。
- 口は `actor_system/actor_system_guardians.rs` に置く。`async_drive.rs` と同じく、`actor_system_value` の兄弟のモジュールに `impl ActorSystem` を置く。`actor_system_value.rs` は aislop の行数の上限の近くにあり、子のモジュールを持つと末端でなくなって `pub use` が module-wiring に当たるからである。実装は executor の `try_spawn_system_actor` で、`/system` の handle を親にして、既存の `try_spawn_child_from_weak` を呼ぶ。監督は既定の strategy にする（原典の `systemGuardianStrategy`）。router でない Props には、deployment の mailbox と dispatcher を `/user` の生成と同じ `deployed_props` で当てる。router の Props には deployment を何も当てない（`deployed_props` が引く前に返す）。deployment の router（`FromConfig` など）を生成に使わない差も含め、`/user` の生成と共通の既存の差で、#1168 で直す。
- `try_spawn_child_from_weak` は、これまで `/user` の下の名前だけを tree（`has_child_name`）でも検査していた。`/system` の下の名前も同じく tree で検査する。`/system` の下には、系が自分で作る actor（dead letters の listener など）も並ぶからである。
- 受け手は actor の中から `ActorContext::system()` で `WeakActorSystem` を得て呼べる。typed の `TestProbe` と receptionist はこの形で使う。

試験は `crates/actor/bundle/tests/system_actor_of_test.rs` に置く。確かめるのは、パスが `/system/<name>` になること、名前の検査（使用中・空・不正・`null`）、`/user` と `/system` で名前が別であること、終了した系で拒むこと、終了のときに `/user` の actor の後に止まること、actor の中から weak の handle で呼べること、である。

`/system` が終了の段（hook の返事を待つ間）にあるときの生成は拒まない。原典の `SystemGuardian` は、hook がすべて返事をした後で初めて `context.stop(self)` を呼ぶ（`ActorRefProvider.scala:373-377`）。それまでは子の表が終わりかけにならないので、`attachChild` は生成を受ける（`dungeon/Children.scala` の `makeChild` は `childrenRefs.isTerminating` だけを見る）。fraktor も、`/system` が止まり始める（`system_guardian_down`）まで受ける。

MBT：`system_termination.qnt` の `systemChild` は、`/system` の子の終わりの順を表す。この再生（`system_termination_mbt_test.rs`）の `systemChild` を `system_actor_of` で作るように替え、新しい口で作った子が model の順で止まることを、既存の再生と負の対照で確かめる。生成の口自体は状態を持たないので、新しい .qnt は足さない。

## 4. guardian を与えて系を作る口（#734）

### 4.1 データの形

`/user` の handle を、executor の表（`SharedTables`）が一度だけ決まる値（`spin::Once<ActorRef>`）として持つ。

- 既定の系では、これまでどおり executor の生成のときに、cell を持たない擬似の guardian の handle を入れる。
- guardian を与えた系では、生成のときには入れない。系の起動（`ActorSystem::start`）が setup を据えた後に `install_user_guardian(props)` を呼び、与えた Props の cell を据えて、その mailbox つきの handle を入れる。mailbox の選び方が setup の `DispatchSettings` を読むので、setup の後に据える。
- どちらの系かは、`/user` の handle が mailbox を持つかで分かる（`has_provided_user_guardian`）。別の旗は持たない。
- 擬似の guardian の振る舞いを走らせる分岐は、`builtin_user_guardian()`（既定の系のときだけ `/user` の handle を返す）と、既定の系のときだけ真になる `is_user_guardian` で見分ける。

`ManualExecutor::with_user_guardian` は、既定の系のときだけ `/user` の key を受け取る。tree にも、既定の系のときだけ擬似の guardian を `/user` として入れる。与えた guardian の cell は、`install_actor` が root の下に入れる。

### 4.2 擬似の guardian の振る舞いと、与えた guardian での扱い

`deliver`（`executor/executor_value.rs`）は、宛先の mailbox を先に探し、見つからないときだけ guardian の分岐へ進む。`/user` に cell があれば、`/user` 宛ての普通のメッセージは cell が受け、`handle_guardian_message` には来ない。

| 擬似の guardian の振る舞い | 既定の系 | guardian を与えた系 |
|:--|:--|:--|
| `StopChild`（`ActorSystem::stop` がトップレベルの actor に） | executor が子を止める | 原典どおり普通のメッセージとして cell に届く。原典の `autoReceiveMessage` は `StopChild` を扱わない（`ActorCell.scala:587-601`）ので、cell が扱わなければ unhandled で、子は止まらない |
| `Kill` | guardian の失敗として系を終える | cell の `ActorKilledException`。親の root の strategy が Stop にし、系が終わる |
| `PoisonPill` | guardian を止め、系を終える | cell が止まり、系が終わる |
| `Identify` | executor が答える | cell の普通の `Identify` の扱い |
| watch の配達（`UserGuardianWatchDelivery`） | executor が guardian の hook を走らせる | 使わない。cell の death watch が扱う |
| guardian の watcher への通知 | `/user` の枝が終わったときに executor が知らせる | cell が終わるときに知らせる。`/user` の枝の終わりでは知らせ直さない |
| `user_guardian_*` の旗 | 使う | 系の終わりのためだけに使う。子を拒むかは cell 自身が知っていて、自分の停止を処理するまでは子を作る（`dungeon/Children.scala:313-314`） |
| `stop_user_guardian` | トップレベルの actor を止め、空なら終了を予約する | cell だけに停止を頼む（`dungeon/FaultHandling.scala:188`）。cell は子を止めてから止まり、その終わりが終了を予約する。cell が終わった後なら `/user` の下に何も残っていないので、すぐに終了を予約する |
| guardian の終わり | executor が `guardian_stopped` を呼ぶ | cell の終わり（`finish_terminate`）で `guardian_stopped` を呼び、終了を予約する |
| トップレベルの子の終わりの hook | executor が guardian の hook を走らせる | 走らせない。cell の `ChildTerminated` が扱う |
| `ManualExecutor` の `/user` の番 | guardian 宛ての封筒を順に並べる | `/user` 宛ては mailbox に入るので、封筒の番は使われない |
| `guardian_strategy`（setup の `GuardianSupervisorStrategy`） | トップレベルの子の監督 | 使わない。cell の `supervisor_strategy` が子を監督する |
| 外からの `actor_of`・`actor_of_named`・`try_actor_of` | 受ける | `UnsupportedOperation` で拒む |
| `ActorContext::system().spawn_child(/user, ...)` | 受ける | cell を親にした普通の子として受ける |

### 4.3 生成と起動の順

- cell は deployer を引かずに作り、router の Props も router にしない（原典の `new LocalActorRef` に合わせる）。
- dispatcher は、Props が dispatcher を指していなければ既定の dispatcher にする。fraktor には internal dispatcher が無いので、既定の系と区別できる違いは今は無い。#256 の後に見直す。
- guardian の cell は起動の中で据え、既定の logger と拡張より前に `Create` を積む（`start_user_guardian`）。原典の `provider.init` と同じ順である（`ActorRefProvider.scala:565-591`、`:620-627`）。guardian のメールボックスはその時からメッセージを受け取り、起動に失敗した系の guardian は、ほかの actor と同じように止まる（#2720）。スレッドを持つ dispatcher の上では、`pre_start` は系の生成と並んで走る。そのため、すぐに止まる guardian は、原典と同じく起動を失敗させることがある。呼び手が動かす系では、`with_guardian` が終わってから初めて、呼び手がメールボックスを動かせるようになる（`offer_user_guardian`）。`pre_start` は、利用者が系を最初に動かしたときに走る。どちらの系でも、自分へ送り続ける guardian があっても `with_guardian` は戻る。typed の `GuardianStartupBehavior` は、系ができた後に届く `Start` までどのメッセージも預かり、そこで初めて利用者の Behavior を始める。

### 4.4 外からの生成の拒否

- `ActorCreationError` に `UnsupportedOperation(UnsupportedOperationException)` を足す。`UnsupportedOperationException` は kernel の `actor` に新しく置く。
- 文言は原典の classic の文言にする。名前つきは `cannot create top-level actor [<name>] from the outside on ActorSystem with custom user guardian`、名前なしは `cannot create top-level actor from the outside on ActorSystem with custom user guardian`。
- 原典は guardian の Props のクラス名で typed の guardian かを見分け、typed の文言を出す（`isTypedGuardian`）。fraktor の typed の crate はまだ無いので、**typed の文言は typed の系を作る PR で決める**。そのときの案は、typed の構築子が kernel に「typed の guardian である」ことを渡す口を足すことである。今は classic の文言だけを持つ。
- 名前の検査と拒否の順：原典は `guardianProps` を見てから `attachChild` を呼ぶので、名前の検査より先に拒む。fraktor も、名前を検査する前に拒む。原典の `actorOf(props, null)` は `[null]` を含む文言で拒むので、`actor_of_named(props, None)` も同じ文言で拒む。
- 網羅の match を直したファイルの一覧は、#734 の PR の本文に書く（運用担当の指示）。

### 4.5 終わり方

- `terminate()`：`/user` の cell を止める。cell は子を止めてから止まる。cell の終わりで `/user` を下ろしたとみなし、`/system` の終了の段へ進む。順は既定の系と同じ（`/user` の枝、`/system` の枝、root）。
- guardian が自分で止まる（`context.stop(self)`・`PoisonPill`）：原典では `/system` が `Terminated(/user)` を受けて終了の段に入る。fraktor では、cell の終わりの処理で `/user` の cell だったときに終了を予約する。`/system` はその終わりをメッセージとしても受け取り、それを処理する順番で自分の下の actor を止める。そのため、`/system` の下の actor は、先に送られたものを処理してから止まる。原典の dispatcher を 1 本のスレッドで動かしたときと同じである（#2722）。仕事が残っていなければ待つものが無いので、終わりはすぐに進む。呼び手が動かす系では、このメッセージは shard boundary を通る。boundary が満杯だと（Embassy の boundary には上限がある）メッセージは失われ、終わりはこの順番を待たずに進む。
- guardian の失敗：親の root の strategy は Stop。fraktor の root は擬似の guardian で、cell の親が root のときの失敗は、Stop として扱う。`when_terminated` は `Ok` で終わる。
- `/system` か `/` から始まる終わり（停止・`PoisonPill`・`Kill`、#2686）：原典の root は `/system` を watch していて、その後に止まる（`ActorRefProvider.scala:327`、`:625`）。止まる actor は、自分の子のそれぞれに停止を頼む（`dungeon/FaultHandling.scala:188`）。だから cell にも停止を頼む。fraktor では `system_guardian_ended` が、root を止まるものとして記し、`/system` の watcher に知らせ、`stop_user_guardian` を呼ぶ。メッセージを処理している cell は、それを終えてから止まり、その間は子も作れる。その子は cell とともに止まる。
- `when_terminated` がエラーで終わるのは、root 自身が失敗したときだけである。原典の `whenTerminated` は、このとき完了しない。失敗の後は、root の終わりの知らせを誰も受け取らないためである（`ActorRefProvider.scala:462`、`:482-491`）。この差は #2688 でなくす。`/system` が終わった後の root は止まっているので、その後の `Kill` は受けず（dead letter になる）、失敗の判断もしない（`dungeon/FaultHandling.scala:200-203`）。

### 4.6 MBT

モデルは `crates/actor/bundle/specs/custom_guardian.qnt` である。`system_termination.qnt` は既定の系の終了の段（hook、`/system` の段、失敗の順）を細かく表していて、guardian を与えた系の入力を足すと model が二重になるので、別にした。

- 入力：外からの生成、guardian へのメッセージ、guardian を処理中のままにするメッセージ、その間に作る子、そのメッセージからの戻りか失敗、guardian が自分で止まる、`PoisonPill`、guardian の失敗、`terminate`、そして `/system` と root それぞれへの停止・`PoisonPill`・`Kill`。
- 不変条件：外からの生成はいつも拒まれる。guardian が頼んだ子はすべて作られる。系の終わりは guardian の終わりと同時で、処理中の guardian のほかには何も待たない。guardian が動き続ける間に止まる子は無い。post stop の順は、`/user` が先に終わるなら子、guardian、`/system` の actor で、`/system` が先に終わるなら `/system` の actor、子、guardian である。`when_terminated` がエラーになるのは root が失敗したときだけである。
- 再生：`crates/actor/bundle/tests/custom_guardian_mbt_test.rs` が、`with_guardian` で作った系で model を `quint-connect` でたどり、各段で model と比べる。guardian が処理中にならない手で動かす系と、誰も動かさないスレッドの系の2つで行う。
- 負の対照：壊した段は model の中にある（`brokenStep` と `bug…Test` の run）。再生がそれぞれを、変えた段で退けることを確かめる。
- 決めないこと：root を止めるか `Kill` したとき、原典は `/system` と `/user` に同時に停止を頼む。だから model は、そのときの post stop の順で `/system` の actor がどこに来るかを決めない。

ケース 19 の試験は `crates/actor/bundle/tests/actor_system_spec.rs` に移す（原典 `ActorSystemSpec.scala:394-411`）。振る舞いの試験は `crates/actor/bundle/tests/custom_guardian_test.rs` に置く。

## 5. PR の分け方

| PR | 中身 | 閉じる issue |
|:--|:--|:--|
| 1 | この設計、`system_actor_of`、その試験、`system_termination` の再生の切り替え | #1206、#267 |
| 2 | `with_guardian`、`guardian()`・`system_guardian()`、`UnsupportedOperation`、ケース 19、`custom_guardian.qnt` と再生と負の対照 | #734 |

#267 は、運用判断（2026-12-05）で、設計が main に入れば閉じる。設計の独立レビューの条件は、オーナーの決まり（別立ての独立検証は行わない）で外した（#267 のコメント）。
