// spec-kind: interface

// Which journal and which snapshot store a persistent actor gets, and when they are created.
//
// Pekko v2.0.0 (commit 9fbd2283b1cf701c90a1223bf621942c191db61f). Scala paths are below
// persistence/src/main/scala/org/apache/pekko/persistence/, test paths below the same package of src/test,
// documentation paths below docs/src/main/paradox/. reference.conf is that of the persistence module, and
// ActorSystem.scala is in actor/src/main/scala/org/apache/pekko/actor/. "Code only" marks what the code
// does and no document promises. "On the jar" marks what was also seen on the published jar of 2.0.0.
//
// What the plugins do when they are called is stated in two contracts of their own, one for journals and
// one for snapshot stores.
//
// What another model imports: the module `persistence_plugin_lookup_rules`, and nothing else.
//
//   import persistence_plugin_lookup_rules.* from "./persistence_plugin_lookup_contract"
//
// 1. Carry one more variable, `var s: Contract`, which starts as `fresh(settings)` with the configuration
//    of the actor system.
// 2. Tell it each lookup when it begins (`lookUp`) and when it ends (`findPlugin`, `findAdapters`,
//    `findExtension` or `refuse`), each plugin when it is created (`create`), and the warning (`warn`).
//    There are four kinds of lookups: "extension" is `Persistence(system)`, "adapters" is `adaptersFor`,
//    "journal" and "store" are what a persistent actor does when it starts, the journal first
//    (Eventsourced.scala:267-269). `journalFor` and `snapshotStoreFor` are not public.
//    A plugin is created when its actor gets its name, not when the constructor has run. A restart of that
//    actor creates nothing. A replay that sees only the constructor tells the end of a lookup when the
//    plugin has given its first answer.
//    Pass the paths, plugins and values of your own system, never those that `s` expects.
// 3. Check `contractHolds(s, quiet)`. `quiet` says that your system has no step left by itself.
//
// What Pekko promises:
//
// - `idNamesThePlugin`. An actor is served by the plugins whose paths it names, or by the default ones if
//   it names none: persistence-plugins.md:12-24, persistence.md:891-918, Persistence.scala:75-90. In the
//   code an id of null counts as empty (202-204).
// - `onePluginForEachPath`. All that name one path get the same plugin, also when several ask at once, and
//   it is never replaced, not even after it has stopped (code only, on the jar): Persistence.scala:171 and
//   387-400, ActorSystem.scala:1208-1252.
// - `createdOnDemand`. A plugin is created when an actor needs it, and not when somebody asks for its
//   adapters only: persistence-plugins.md:32, Persistence.scala:170, LoadPluginSpec.scala:67-74.
// - `autoStarted`. The plugins of the two auto-start lists are created together with the extension. An
//   empty id in a list means the default: persistence-plugins.md:32-36, reference.conf:30-31 and 43-44,
//   Persistence.scala:268-279.
// - `mistakesAreRefused`. The lookup fails if there is no default journal, if the configuration does not
//   have the path, if the class is missing or unknown, or if an adapter is bound that is not there. An
//   actor with such a journal or store fails to start: Persistence.scala:186-199 and 403-407,
//   persistence-typed-tests/src/test/scala/org/apache/pekko/persistence/typed/scaladsl/
//   EventSourcedBehaviorSpec.scala:733-765 and 789-808, EndToEndEventAdapterSpec.scala:252-266. If it is
//   about an auto-start list, the extension fails, and with it every lookup from then on (code only, on
//   the jar): ActorSystem.scala:1220 and 1240-1243.
// - `nothingElseIsRefused`. A default is looked at when it is first used, so nobody has to set one that
//   nobody uses: Persistence.scala:230-253, OptionalSnapshotStoreSpec.scala:58-77.
// - `missingStoreIsReported`. Without a default snapshot store, actors that name none work as long as they
//   save nothing: they get `NoSnapshotStore`, and a warning is logged, once: persistence.md:624-626,
//   OptionalSnapshotStoreSpec.scala:59-70, snapshot/NoSnapshotStore.scala.
// - `firstLookupDecides`. A plugin gets the section of its path. A key that is not in there comes from the
//   fallback section for journals or stores: reference.conf:97-98 and 176-177, LoadPluginSpec.scala:61-65,
//   Persistence.scala:446. A caller can bring its own configuration, whose keys go first:
//   persistence.md:920-926, Persistence.scala:128-153. That of the first lookup counts (see below).
// - `everyLookupEnds`. A lookup may wait while another one creates what both need, but not for ever:
//   ActorSystem.scala:1208-1219 (code only). After `creation-timeout`, 20 s by default, it fails with an
//   exception (actor/src/main/resources/reference.conf:125-127). There is no clock here, and
//   `nothingElseIsRefused` does not know that failure: let your system wait longer than any creation takes.
//
// Where the code of Pekko does not do what its document says. The contract follows the code, on the jar:
//
// - "The actor will use the declared Config objects" (persistence.md:925). Only the first lookup of a path
//   decides on its configuration, for all that come later, and a later one that differs is ignored without
//   a word (Persistence.scala:387-400). `adaptersFor` counts as well, and so does a lookup that fails
//   because of the class or an adapter: no later one can repair the path. But each lookup must find the
//   path in the configuration of the system or in its own, or it is refused (310-311, 365-366, 382-383).
// - "Plugins are started on-demand" (persistence-plugins.md:32). A plugin that starts looks for itself
//   among all paths that were ever looked up, and creates the plugins of those before it on the way
//   (Persistence.scala:319-326 and 346-352, journal/WriteJournalBase.scala:24-25,
//   journal/AsyncWriteJournal.scala:44, snapshot/SnapshotStore.scala:36). So the plugin of a path whose
//   adapters somebody has asked for can appear later. The contract allows that and does not demand it.
//
// Where Pekko promises less than one might expect:
//
// - After a path with a wrong class or adapter was looked up, that same search fails in every plugin that
//   is created later. Its lookups succeed, but it has stopped before it could start, and its actors wait
//   in vain until their recovery times out (on the jar). What becomes of a plugin after it was created is
//   not stated here.
// - The default path must be in the configuration of the system. It does not help that the actor brings the
//   section along (Persistence.scala:232-235 and 248-250, on the jar).
// - Adapters are read from the section of the path only, not from the fallback (lines 427-429, on the jar).
// - One path for a journal and for a store gives one actor of the kind that came first (lines 391-394, on
//   the jar). Such a configuration is a mistake that nobody reports. It is left out here.
// - The path is the name of the plugin actor below /system, so it needs the letters of an actor name (lines
//   403 and 424, on the jar).
// - Which adapter serves an event is not stated here: the one that is bound to the most specific class, or
//   none (journal/EventAdapters.scala:38-57). If a class has several, they only read (lines 102-115).
//
// The execution model, by its principles. No shared mutable state: a plugin is a system actor, found by its
// reference, and its constructor runs on its own dispatcher, `plugin-dispatcher` (Persistence.scala:
// 409-424). A lookup runs on the thread of its caller, which can block while another thread creates the
// same path or the extension. Let it crash: an actor without its plugin fails to start, and its supervisor
// decides, by default to stop it (Eventsourced.scala:267-269).
//
// How it was checked. TLC has searched a system with two lookups completely (1,600,259 states, depth 10),
// and Apalache the sizes below up to depth 4. The published jar of 2.0.0 has played 300 walks of
// `settledStep` with up to eight lookups, compared after every step. 18 broken versions, played the same
// way, differ from it in every walk. The other two, a second plugin for one path and a lookup without an
// end, cannot be played. 541 histories of the jar, in which three threads look up plugins at the same time,
// keep `contractHolds`. Every exception in the rules is needed: without it, some of these histories break
// them.
//
// Changed on purpose: nothing that a user can observe. Values in the configuration are small integers. How
// the class of a plugin is found, and that its constructor takes the section, the path or nothing
// (Persistence.scala:410-422), depends on the language and is left out.

// The contract as pure functions. This is the module to import.
module persistence_plugin_lookup_rules {
  // What the configuration has for a path, by a few of its keys. 0 stands for a key that is not set.
  type Section = {
    exists: bool,
    // `class`, the bound adapters, and any other key.
    class: int, adapters: int, property: int,
  }
  pure val NoSection: Section = { exists: false, class: 0, adapters: 0, property: 0 }
  // A class or an adapter that does not exist.
  pure val Wrong = 9

  // The configuration of the actor system. It never changes.
  type Settings = {
    sections: str -> Section,
    // `journal.plugin` and `snapshot-store.plugin`, "" if there is no default.
    journal: str, store: str,
    // `auto-start-journals` and `auto-start-snapshot-stores`.
    autoJournals: List[str], autoStores: List[str],
    // The key `property` in the fallback section for journals and in that for stores.
    journalFallback: int, storeFallback: int,
  }
  // Used if there is no default snapshot store. Its section is in reference.conf.
  pure val NoStore = "pekko.persistence.no-snapshot-store"

  // `kind` is "journal" or "store". A store has no adapters.
  type Plugin = { kind: str, path: str, adapters: int, property: int }
  type Lookup = {
    // "extension", "adapters", "journal" or "store".
    kind: str, id: str,
    // What the caller's own configuration has for the path.
    given: Section,
    // "open", "done" or "failed".
    how: str,
    // What it has found: a plugin by its place in the list, or adapters.
    plugin: int, adapters: int,
    // The lookups that had ended when this one began.
    after: Set[int],
  }

  type Contract = {
    settings: Settings, plugins: List[Plugin], lookups: List[Lookup], warnings: int,
  }
  pure def fresh(settings: Settings): Contract =
    { settings: settings, plugins: List(), lookups: List(), warnings: 0 }

  // What users do. The new lookup is `c.lookups.length()`.
  pure def lookUp(c: Contract, kind: str, id: str, given: Section): Contract = {
    ...c, lookups: c.lookups.append({
      kind: kind, id: id, given: given, how: "open", plugin: -1, adapters: 0,
      after: c.lookups.indices().filter(l => c.lookups[l].how != "open"),
    }),
  }

  // What Pekko shows.
  pure def create(c: Contract, plugin: Plugin): Contract = { ...c, plugins: c.plugins.append(plugin) }
  pure def warn(c: Contract): Contract = { ...c, warnings: c.warnings + 1 }

  pure def endLookup(c: Contract, lookup: int, how: str, plugin: int, adapters: int): Contract =
    { ...c, lookups: c.lookups.replaceAt(lookup,
      { ...c.lookups[lookup], how: how, plugin: plugin, adapters: adapters }) }
  pure def findPlugin(c: Contract, lookup: int, plugin: int): Contract =
    endLookup(c, lookup, "done", plugin, 0)
  pure def findAdapters(c: Contract, lookup: int, adapters: int): Contract =
    endLookup(c, lookup, "done", -1, adapters)
  pure def findExtension(c: Contract, lookup: int): Contract = endLookup(c, lookup, "done", -1, 0)
  pure def refuse(c: Contract, lookup: int): Contract = endLookup(c, lookup, "failed", -1, 0)

  // The path that an id means, "" if there is none.
  pure def pathOf(settings: Settings, kind: str, id: str): str =
    if (id != "") id
    else if (kind != "store") settings.journal
    else if (settings.store != "") settings.store
    else NoStore

  // Both configurations together. The first one goes first, key by key.
  pure def merged(first: Section, second: Section): Section = {
    pure def either(a, b) = if (a != 0) a else b
    {
      exists: first.exists or second.exists, class: either(first.class, second.class),
      adapters: either(first.adapters, second.adapters), property: either(first.property, second.property),
    }
  }
  pure def sectionOf(settings: Settings, path: str): Section =
    if (path.in(settings.sections.keys())) settings.sections.get(path) else NoSection

  // The path is there. A default has to be in the configuration of the system.
  pure def hasPath(settings: Settings, kind: str, id: str, given: Section): bool = {
    val path = pathOf(settings, kind, id)
    path != "" and (sectionOf(settings, path).exists or (id != "" and given.exists))
  }

  // A plugin or its adapters cannot be made from this section.
  pure def isWrongFor(kind: str, section: Section): bool = or {
    section.adapters == Wrong, kind != "adapters" and section.class.in(Set(0, Wrong)),
  }
  pure def pluginFrom(settings: Settings, kind: str, path: str, section: Section): Plugin = {
    val fallback = if (kind == "store") settings.storeFallback else settings.journalFallback
    {
      kind: kind, path: path, adapters: if (kind == "store") 0 else section.adapters,
      property: if (section.property != 0) section.property else fallback,
    }
  }

  // The plugins of the auto-start lists, by kind and id.
  pure def autoStart(settings: Settings): Set[(str, str)] =
    settings.autoJournals.indices().map(i => ("journal", settings.autoJournals[i]))
      .union(settings.autoStores.indices().map(i => ("store", settings.autoStores[i])))
  pure def isAutoStarted(settings: Settings, path: str): bool =
    autoStart(settings).exists(((kind, id)) => pathOf(settings, kind, id) == path)
  pure def extensionWorks(settings: Settings): bool = autoStart(settings).forall(((kind, id)) => and {
    hasPath(settings, kind, id, NoSection),
    not(isWrongFor(kind, sectionOf(settings, pathOf(settings, kind, id)))),
  })

  // The lookup is one of this path, and finds it in the configuration.
  pure def isAbout(c: Contract, lookup: int, path: str): bool = {
    val it = c.lookups[lookup]
    and {
      it.kind != "extension", pathOf(c.settings, it.kind, it.id) == path,
      hasPath(c.settings, it.kind, it.id, it.given),
    }
  }
  // The configurations that the path can have got: that of its first lookup, one of several if the first
  // ones overlap.
  pure def candidates(c: Contract, path: str): Set[Section] = {
    val about = c.lookups.indices().filter(l => isAbout(c, l, path))
    if (isAutoStarted(c.settings, path)) Set(sectionOf(c.settings, path))
    else about.filter(l => about.intersect(c.lookups[l].after) == Set())
      .map(l => merged(c.lookups[l].given, sectionOf(c.settings, path)))
  }

  pure def everyLookup(c: Contract, how: str, keeps: int => bool): bool =
    c.lookups.indices().filter(l => c.lookups[l].how == how).forall(keeps)
  // It has begun a search for the default snapshot store, and there is none.
  pure def needsNoStore(c: Contract, lookup: int): bool = c.settings.store == "" and or {
    c.lookups[lookup].kind == "store" and c.lookups[lookup].id == "",
    ("store", "").in(autoStart(c.settings)),
  }

  // The promises.
  pure def idNamesThePlugin(c: Contract): bool = everyLookup(c, "done", l => {
    val it = c.lookups[l]
    it.kind.in(Set("journal", "store")) implies and {
      it.plugin.in(c.plugins.indices()),
      c.plugins[it.plugin].path == pathOf(c.settings, it.kind, it.id),
    }
  })

  pure def onePluginForEachPath(c: Contract): bool = c.plugins.indices().forall(p =>
    c.plugins.indices().forall(q => c.plugins[p].path == c.plugins[q].path implies p == q))

  pure def createdOnDemand(c: Contract): bool = c.plugins.indices().forall(p => or {
    isAutoStarted(c.settings, c.plugins[p].path) and c.lookups != List(),
    c.lookups.indices().exists(l => isAbout(c, l, c.plugins[p].path) and or {
      c.lookups[l].kind == c.plugins[p].kind,
      // Somebody has asked for the adapters only, and another plugin has started before this one.
      p > 0,
    }),
  })

  pure def autoStarted(c: Contract): bool = everyLookup(c, "done", _ =>
    autoStart(c.settings).forall(((kind, id)) => c.plugins.indices().exists(p =>
      c.plugins[p].path == pathOf(c.settings, kind, id))))

  pure def mistakesAreRefused(c: Contract): bool = everyLookup(c, "done", l => {
    val it = c.lookups[l]
    extensionWorks(c.settings) and (it.kind != "extension" implies and {
      hasPath(c.settings, it.kind, it.id, it.given),
      candidates(c, pathOf(c.settings, it.kind, it.id)).exists(section => not(isWrongFor(it.kind, section))),
    })
  })

  pure def nothingElseIsRefused(c: Contract): bool = everyLookup(c, "failed", l => {
    val it = c.lookups[l]
    extensionWorks(c.settings) implies and {
      it.kind != "extension",
      hasPath(c.settings, it.kind, it.id, it.given) implies
        candidates(c, pathOf(c.settings, it.kind, it.id)).exists(section => isWrongFor(it.kind, section)),
    }
  })

  // One configuration for each path explains its plugin and all its lookups.
  pure def isMadeFrom(c: Contract, path: str, section: Section): bool = and {
    c.plugins.indices().forall(p => c.plugins[p].path == path implies
      c.plugins[p] == pluginFrom(c.settings, c.plugins[p].kind, path, section)),
    c.lookups.indices().filter(l => isAbout(c, l, path) and c.lookups[l].how != "open").forall(l => {
      val it = c.lookups[l]
      if (it.how == "failed") isWrongFor(it.kind, section)
      else not(isWrongFor(it.kind, section)) and
        (it.kind == "adapters" implies it.adapters == section.adapters)
    }),
  }
  pure def firstLookupDecides(c: Contract): bool = extensionWorks(c.settings) implies
    c.lookups.indices().filter(l => c.lookups[l].kind != "extension")
      .map(l => pathOf(c.settings, c.lookups[l].kind, c.lookups[l].id))
      .union(c.plugins.indices().map(p => c.plugins[p].path))
      .forall(path => candidates(c, path) != Set() implies
        candidates(c, path).exists(section => isMadeFrom(c, path, section)))

  pure def missingStoreIsReported(c: Contract): bool = and {
    c.warnings <= 1,
    c.warnings == 1 implies c.lookups.indices().exists(l => needsNoStore(c, l)),
    everyLookup(c, "done", l => needsNoStore(c, l) implies c.warnings == 1),
  }

  pure def everyLookupEnds(c: Contract, quiet: bool): bool =
    quiet implies everyLookup(c, "open", _ => false)

  pure def contractHolds(c: Contract, quiet: bool): bool = and {
    idNamesThePlugin(c),
    onePluginForEachPath(c),
    createdOnDemand(c),
    autoStarted(c),
    mistakesAreRefused(c),
    nothingElseIsRefused(c),
    firstLookupDecides(c),
    missingStoreIsReported(c),
    everyLookupEnds(c, quiet),
  }
}

// The simplest extension that keeps the contract, and callers that ask at any time, also several at once.
module persistence_plugin_lookup_contract {
  import persistence_plugin_lookup_rules.*

  pure val MaxLookups = 5

  pure def having(class: int, adapters: int, property: int): Section =
    { exists: true, class: class, adapters: adapters, property: property }
  pure val Sections: str -> Section = Map(
    "journal" -> having(1, 0, 1), "adapted" -> having(1, 1, 0), "unusable" -> having(Wrong, 1, 0),
    "misbound" -> having(1, Wrong, 0), "store" -> having(1, 0, 0), NoStore -> having(1, 0, 0),
  )
  // The last one of each is not in the configuration of the system.
  pure val JournalIds = Set("", "journal", "adapted", "unusable", "misbound", "elsewhere")
  pure val StoreIds = Set("", "store", "nowhere")
  // What a caller brings along: nothing, a whole section, or one key of it.
  pure val Givens = Set(NoSection, having(1, 2, 3), having(0, 0, 4))

  // What the extension has done: it is not there yet ("no"), works ("yes") or has failed ("failed"). Each
  // path that was looked up has its kind and its configuration.
  type Extension = { works: str, chosen: str -> (str, Section) }

  var s: Contract
  var extension: Extension

  val quiet = s.lookups.indices().forall(l => s.lookups[l].how != "open")
  val invariant = contractHolds(s, quiet)

  action change(after: Contract, now: Extension): bool =
    all { after.lookups.length() <= MaxLookups, s' = after, extension' = now }

  // The first plugin of this path, or -1.
  pure def pluginAt(c: Contract, path: str): int = c.plugins.indices()
    .filter(p => c.plugins[p].path == path).fold(-1, (a, b) => if (a == -1 or b < a) b else a)
  pure def createOnce(c: Contract, kind: str, path: str, section: Section): Contract =
    if (pluginAt(c, path) != -1) c else create(c, pluginFrom(c.settings, kind, path, section))
  pure def warnOnce(c: Contract): Contract = if (c.warnings > 0) c else warn(c)

  // The extension starts, together with the plugins of the lists.
  pure def startPlugins(c: Contract, kind: str, ids: List[str]): Contract = ids.foldl(c, (earlier, id) => {
    val path = pathOf(c.settings, kind, id)
    createOnce(earlier, kind, path, sectionOf(c.settings, path))
  })
  pure def startLists(c: Contract): Contract = {
    val journals = startPlugins(c, "journal", c.settings.autoJournals)
    val started = startPlugins(journals, "store", c.settings.autoStores)
    if (c.settings.store == "" and ("store", "").in(autoStart(c.settings))) warnOnce(started) else started
  }
  pure def startedExtension(settings: Settings): Extension = {
    val chosen = autoStart(settings).map(((kind, id)) => (pathOf(settings, kind, id), kind))
    if (not(extensionWorks(settings))) { works: "failed", chosen: Map() }
    else {
      works: "yes",
      chosen: chosen.map(((path, kind)) => (path, (kind, sectionOf(settings, path)))).setToMap(),
    }
  }

  // The first lookup that gets to a path decides on its configuration.
  pure def choose(now: Extension, c: Contract, lookup: int): Extension = {
    val it = c.lookups[lookup]
    val path = pathOf(c.settings, it.kind, it.id)
    if (now.works != "yes" or not(isAbout(c, lookup, path)) or path.in(now.chosen.keys())) now
    else { ...now, chosen: now.chosen.put(path,
      (if (it.kind == "store") "store" else "journal", merged(it.given, sectionOf(c.settings, path)))) }
  }

  pure def endRightly(c: Contract, now: Extension, lookup: int): Contract = {
    val it = c.lookups[lookup]
    val path = pathOf(c.settings, it.kind, it.id)
    if (now.works == "failed") refuse(c, lookup)
    else if (it.kind == "extension") findExtension(c, lookup)
    else if (not(isAbout(c, lookup, path))) refuse(c, lookup)
    else {
      val section = now.chosen.get(path)._2
      if (isWrongFor(it.kind, section)) refuse(c, lookup)
      else if (it.kind == "adapters") findAdapters(c, lookup, section.adapters)
      else {
        val created = createOnce(c, it.kind, path, section)
        val warned = if (needsNoStore(c, lookup)) warnOnce(created) else created
        findPlugin(warned, lookup, pluginAt(warned, path))
      }
    }
  }

  pure val NotThere: Extension = { works: "no", chosen: Map() }
  pure def settingsWith(journal: str, store: str, autoJournals: List[str],
    autoStores: List[str]): Settings = {
    sections: Sections, journal: journal, store: store, autoJournals: autoJournals, autoStores: autoStores,
    journalFallback: 5, storeFallback: 6,
  }
  action init = {
    nondet journal = Set("", "journal", "elsewhere").oneOf()
    nondet store = Set("", "store", "nowhere").oneOf()
    nondet autoJournals = Set(List(), List("adapted"), List("adapted", ""), List("unusable")).oneOf()
    nondet autoStores = Set(List(), List("")).oneOf()
    all { s' = fresh(settingsWith(journal, store, autoJournals, autoStores)), extension' = NotThere }
  }

  action begins(kind: str, id: str, given: Section): bool = change(lookUp(s, kind, id, given), extension)
  action startsTheExtension = all {
    extension.works == "no", not(quiet),
    change(if (extensionWorks(s.settings)) startLists(s) else s, startedExtension(s.settings)),
  }
  action chooses(lookup: int): bool = all {
    choose(extension, s, lookup) != extension, change(s, choose(extension, s, lookup)),
  }
  action ends(lookup: int): bool = {
    val path = pathOf(s.settings, s.lookups[lookup].kind, s.lookups[lookup].id)
    all {
      extension.works != "no",
      (extension.works == "yes" and isAbout(s, lookup, path)) implies path.in(extension.chosen.keys()),
      change(endRightly(s, extension, lookup), extension),
    }
  }
  // Another plugin starts, and creates this one on its way.
  action createsAnother(path: str): bool = {
    val chosen = extension.chosen.get(path)
    all {
      not(isWrongFor("journal", chosen._2)), pluginAt(s, path) == -1, s.plugins != List(),
      change(createOnce(s, chosen._1, path, chosen._2), extension),
    }
  }

  val open = s.lookups.indices().filter(l => s.lookups[l].how == "open")
  action step = any {
    begins("extension", "", NoSection),
    {
      nondet kind = Set("adapters", "journal").oneOf()
      nondet id = JournalIds.oneOf()
      nondet given = Givens.oneOf()
      begins(kind, id, given)
    },
    { nondet id = StoreIds.oneOf() nondet given = Givens.oneOf() begins("store", id, given) },
    startsTheExtension,
    { nondet lookup = open.oneOf() chooses(lookup) },
    { nondet lookup = open.oneOf() ends(lookup) },
    { nondet path = extension.chosen.keys().oneOf() createsAnother(path) },
  }

  // A lookup in one step. `finish` says how it ends, once the extension is there and the path has its
  // configuration.
  def asked(kind: str, id: str, given: Section): (Contract, Extension) = {
    val c = lookUp(s, kind, id, given)
    val started = if (extension.works == "no" and extensionWorks(s.settings)) startLists(c) else c
    val now = if (extension.works == "no") startedExtension(s.settings) else extension
    (started, choose(now, started, s.lookups.length()))
  }
  action looksUpAs(kind: str, id: str, given: Section, finish: (Contract, Extension) => Contract): bool = {
    val it = asked(kind, id, given)
    change(finish(it._1, it._2), it._2)
  }
  pure def lastEndsRightly(c: Contract, now: Extension): Contract =
    endRightly(c, now, c.lookups.length() - 1)

  // This lookup creates no plugin, or no other path waits for its own or has a mistake in it. Otherwise it
  // is open what the new plugin creates on its way, and whether it can start at all.
  def isClear(kind: str, id: str): bool = {
    val path = pathOf(s.settings, kind, id)
    or {
      kind == "adapters", kind == "extension", pluginAt(s, path) != -1,
      extension.chosen.keys().forall(other => other == path or pluginAt(s, other) != -1),
    }
  }
  action looksUp(kind: str, id: str, given: Section): bool =
    all { isClear(kind, id), looksUpAs(kind, id, given, lastEndsRightly) }

  action usesTheExtension = looksUp("extension", "", NoSection)
  action asksForAdapters(id: str, given: Section): bool = looksUp("adapters", id, given)
  action asksForAJournal(id: str, given: Section): bool = looksUp("journal", id, given)
  action asksForAStore(id: str, given: Section): bool = looksUp("store", id, given)

  // The part of the behavior with one possible outcome, for the replay on a real system.
  action settledStep = any {
    usesTheExtension,
    { nondet id = JournalIds.oneOf() nondet given = Givens.oneOf() asksForAdapters(id, given) },
    { nondet id = JournalIds.oneOf() nondet given = Givens.oneOf() asksForAJournal(id, given) },
    { nondet id = StoreIds.oneOf() nondet given = Givens.oneOf() asksForAStore(id, given) },
  }

  // Broken versions of a lookup. None is part of `step`; each run below names what catches it. One is
  // taken only where it makes a difference.
  action looksUpWrongly(kind: str, ids: Set[str], finish: (Contract, Extension, int) => Contract): bool = {
    nondet id = ids.oneOf()
    nondet given = Givens.oneOf()
    val it = asked(kind, id, given)
    all {
      finish(it._1, it._2, s.lookups.length()) != lastEndsRightly(it._1, it._2),
      isClear(kind, id),
      looksUpAs(kind, id, given, (c, now) => finish(c, now, s.lookups.length())),
    }
  }
  pure def pathFor(c: Contract, lookup: int): str =
    pathOf(c.settings, c.lookups[lookup].kind, c.lookups[lookup].id)
  // What the path of this lookup would get if this lookup were the first.
  pure def ownChoice(c: Contract, lookup: int): Section =
    merged(c.lookups[lookup].given, sectionOf(c.settings, pathFor(c, lookup)))
  // The lookup finds this plugin, which is created if its path has none.
  pure def findMade(c: Contract, lookup: int, plugin: Plugin): Contract = {
    val created = if (pluginAt(c, plugin.path) != -1) c else create(c, plugin)
    findPlugin(created, lookup, pluginAt(created, plugin.path))
  }

  action lookupBugCreatesOneForEach = looksUpWrongly("journal", JournalIds, (c, now, lookup) => {
    val right = endRightly(c, now, lookup)
    if (right.lookups[lookup].how != "done" or right.plugins != c.plugins) right
    else findPlugin(create(c, c.plugins[pluginAt(c, pathFor(c, lookup))]), lookup, c.plugins.length())
  })
  action lookupBugIgnoresTheId = looksUpWrongly("journal", JournalIds, (c, now, lookup) => {
    val right = endRightly(c, now, lookup)
    if (right.lookups[lookup].how != "done" or pluginAt(c, c.settings.journal) == -1) right
    else findPlugin(right, lookup, pluginAt(c, c.settings.journal))
  })
  action lookupBugTakesTheDefault = looksUpWrongly("journal", JournalIds, (c, now, lookup) =>
    if (now.works != "yes" or isAbout(c, lookup, pathFor(c, lookup)) or pluginAt(c, c.settings.journal) == -1)
      endRightly(c, now, lookup)
    else findPlugin(c, lookup, pluginAt(c, c.settings.journal)))
  // It is not found out before the actor uses its journal.
  action lookupBugHidesTheMistake = looksUpWrongly("journal", JournalIds, (c, now, lookup) =>
    if (now.works != "yes" or pathFor(c, lookup) == "") endRightly(c, now, lookup)
    else findMade(c, lookup, pluginFrom(c.settings, "journal", pathFor(c, lookup), ownChoice(c, lookup))))
  action lookupBugNeedsADefaultStore = looksUpWrongly("store", StoreIds, (c, now, lookup) =>
    if (needsNoStore(c, lookup)) refuse(c, lookup) else endRightly(c, now, lookup))
  action lookupBugKeepsSilent = looksUpWrongly("store", StoreIds, (c, now, lookup) =>
    { ...endRightly(c, now, lookup), warnings: c.warnings })
  action lookupBugWarnsEachTime = looksUpWrongly("store", StoreIds, (c, now, lookup) => {
    val right = endRightly(c, now, lookup)
    if (needsNoStore(c, lookup)) { ...right, warnings: c.warnings + 1 } else right
  })
  action adaptersBugCreatesThePlugin = looksUpWrongly("adapters", JournalIds, (c, now, lookup) => {
    val right = endRightly(c, now, lookup)
    if (right.lookups[lookup].how != "done" or isWrongFor("journal", ownChoice(c, lookup))) right
    else createOnce(right, "journal", pathFor(c, lookup), now.chosen.get(pathFor(c, lookup))._2)
  })
  // Every caller gets what its own configuration says.
  action adaptersBugFollowsTheLast = looksUpWrongly("adapters", JournalIds, (c, now, lookup) => {
    val right = endRightly(c, now, lookup)
    if (right.lookups[lookup].how != "done") right
    else findAdapters(c, lookup, ownChoice(c, lookup).adapters)
  })
  action lookupBugIgnoresTheCaller = looksUpWrongly("journal", JournalIds, (c, now, lookup) => {
    val path = pathFor(c, lookup)
    val right = endRightly(c, now, lookup)
    if (right.lookups[lookup].how != "done" or right.plugins == c.plugins) right
    else if (not(sectionOf(c.settings, path).exists)) refuse(c, lookup)
    else findMade(c, lookup, pluginFrom(c.settings, "journal", path, sectionOf(c.settings, path)))
  })
  action lookupBugMissesTheFallback = looksUpWrongly("journal", JournalIds, (c, now, lookup) => {
    val right = endRightly(c, now, lookup)
    if (right.lookups[lookup].how != "done" or right.plugins == c.plugins) right
    else {
      val section = now.chosen.get(pathFor(c, lookup))._2
      findMade(c, lookup, { ...pluginFrom(c.settings, "journal", pathFor(c, lookup), section),
        property: section.property })
    }
  })
  action lookupBugTakesTheOtherFallback = looksUpWrongly("store", StoreIds, (c, now, lookup) => {
    val right = endRightly(c, now, lookup)
    if (right.lookups[lookup].how != "done" or right.plugins == c.plugins) right
    else {
      val made = right.plugins[right.lookups[lookup].plugin]
      { ...right, plugins: right.plugins.replaceAt(right.lookups[lookup].plugin,
        if (made.property == c.settings.storeFallback) { ...made, property: c.settings.journalFallback }
        else made) }
    }
  })
  // It forgets that the path had a mistake, and tries again with the configuration of the next caller.
  action lookupBugTriesAgain = looksUpWrongly("journal", JournalIds, (c, now, lookup) => {
    val right = endRightly(c, now, lookup)
    if (right.lookups[lookup].how == "done" or not(isAbout(c, lookup, pathFor(c, lookup)))
        or isWrongFor("journal", ownChoice(c, lookup)) or now.works != "yes") right
    else findMade(c, lookup, pluginFrom(c.settings, "journal", pathFor(c, lookup), ownChoice(c, lookup)))
  })
  // A default whose section only the caller has.
  action lookupBugCompletesTheDefault = looksUpWrongly("journal", Set(""), (c, now, lookup) =>
    if (now.works != "yes" or pathFor(c, lookup) == "" or isWrongFor("journal", ownChoice(c, lookup)))
      endRightly(c, now, lookup)
    else findMade(c, lookup, pluginFrom(c.settings, "journal", pathFor(c, lookup), ownChoice(c, lookup))))
  // The plugin is created, but the caller hears nothing.
  action lookupBugNeverEnds = looksUpWrongly("journal", JournalIds, (c, now, lookup) =>
    { ...endRightly(c, now, lookup), lookups: c.lookups })

  // Broken versions of the start of the extension.
  action startsWrongly(applies: bool, now: Extension, finish: Contract => Contract): bool = {
    val right = asked("extension", "", NoSection)
    val wrong = finish(lookUp(s, "extension", "", NoSection))
    all {
      applies, extension.works == "no", wrong != lastEndsRightly(right._1, right._2), change(wrong, now),
    }
  }
  action extensionBugForgetsTheLists = startsWrongly(
    extensionWorks(s.settings), startedExtension(s.settings),
    c => findExtension(c, s.lookups.length()))
  action extensionBugStartsAll = startsWrongly(
    extensionWorks(s.settings), startedExtension(s.settings),
    c => findExtension(createOnce(createOnce(startLists(c), "journal", "journal", Sections.get("journal")),
      "journal", "adapted", Sections.get("adapted")), s.lookups.length()))
  action extensionBugNeedsADefault = startsWrongly(
    extensionWorks(s.settings) and s.settings.journal == "", { works: "failed", chosen: Map() },
    c => refuse(c, s.lookups.length()))
  action extensionBugForgivesTheLists = startsWrongly(
    not(extensionWorks(s.settings)), { works: "yes", chosen: Map() },
    c => findExtension(c, s.lookups.length()))

  // Two that ask at once find nothing, and each one creates the plugin.
  action lookupBugCreatesASecond(lookup: int): bool = {
    val path = pathFor(s, lookup)
    all {
      extension.works == "yes", path.in(extension.chosen.keys()), pluginAt(s, path) != -1,
      not(s.lookups[lookup].after.exists(l => s.lookups[l].how == "done" and pathFor(s, l) == path)),
      change(findPlugin(create(s, s.plugins[pluginAt(s, path)]), lookup, s.plugins.length()), extension),
    }
  }

  // What the runs below ask for.
  action starts(journal: str, store: str, autoJournals: List[str], autoStores: List[str]): bool =
    all { s' = fresh(settingsWith(journal, store, autoJournals, autoStores)), extension' = NotThere }
  def found(lookup: int): bool = s.lookups[lookup].how == "done"
  def refused(lookup: int): bool = s.lookups[lookup].how == "failed"
  def pluginOf(lookup: int): Plugin = s.plugins[s.lookups[lookup].plugin]
  // A whole section, and one key of it.
  pure val Whole = having(1, 2, 3)
  pure val OneKey = having(0, 0, 4)

  run defaultServesAllWhoNameNoneTest =
    starts("journal", "store", List(), List())
      .then(asksForAJournal("", NoSection)).then(asksForAStore("", NoSection))
      .then(asksForAJournal("journal", NoSection)).then(asksForAStore("store", NoSection))
      .expect(invariant and s.plugins.length() == 2 and pluginOf(0) == pluginOf(2)
        and pluginOf(1) == pluginOf(3) and pluginOf(0).path == "journal" and pluginOf(1).path == "store")

  // Nobody has to set a default, only those who use it need one. Without a store nothing fails yet.
  run noDefaultIsNeededTest =
    starts("", "", List(), List())
      .then(usesTheExtension).then(asksForAJournal("adapted", NoSection)).expect(found(0) and found(1))
      .then(asksForAJournal("", NoSection)).expect(invariant and refused(2))
      .then(asksForAStore("", NoSection)).then(asksForAStore("", NoSection))
      .expect(invariant and pluginOf(3).path == NoStore and s.lookups[4].plugin == s.lookups[3].plugin
        and s.warnings == 1)

  run adaptersCreateNoPluginTest =
    starts("journal", "", List(), List()).then(asksForAdapters("adapted", NoSection))
      .expect(invariant and s.lookups[0].adapters == 1 and s.plugins == List())
      .then(asksForAJournal("adapted", NoSection))
      .expect(invariant and s.plugins.length() == 1 and pluginOf(1).adapters == 1)

  run anotherJournalCreatesItTest =
    starts("journal", "", List(), List()).then(asksForAdapters("adapted", NoSection))
      .then(begins("journal", "", NoSection)).then(chooses(1)).then(ends(1)).then(createsAnother("adapted"))
      .expect(invariant and quiet and s.plugins.length() == 2)

  // The second one gets to the path first, so its configuration counts for all three.
  run severalAskAtOnceTest =
    starts("", "", List(), List())
      .then(begins("adapters", "adapted", NoSection)).then(begins("journal", "adapted", Whole))
      .then(begins("journal", "adapted", OneKey)).then(startsTheExtension).then(chooses(1))
      .then(ends(2)).then(ends(0)).then(ends(1))
      .expect(invariant and quiet and s.plugins.length() == 1 and s.lookups[1].plugin == s.lookups[2].plugin
        and pluginOf(2).property == 3 and s.lookups[0].adapters == 2)

  run firstOfTwoConfigurationsCountsTest =
    starts("journal", "", List(), List()).then(asksForAdapters("journal", NoSection))
      .then(asksForAJournal("journal", Whole))
      .expect(invariant and pluginOf(1).property == 1 and pluginOf(1).adapters == 0)

  // Its own section goes first, then that of the system, then the fallback.
  run configurationIsMergedTest =
    starts("journal", "", List(), List())
      .then(asksForAJournal("journal", OneKey)).then(asksForAJournal("adapted", NoSection))
      .expect(invariant and pluginOf(0).property == 4 and pluginOf(1).property == 5
        and pluginOf(1).adapters == 1)

  run pathIsOnlyThereAtRuntimeTest =
    starts("elsewhere", "", List(), List())
      .then(asksForAJournal("elsewhere", Whole)).then(asksForAJournal("elsewhere", OneKey))
      .then(asksForAJournal("elsewhere", NoSection)).then(asksForAJournal("", Whole))
      .expect(invariant and found(0) and pluginOf(1).property == 3 and refused(2) and refused(3))

  // The path has a mistake, and no later caller can repair it. The adapters are not concerned.
  run mistakeStaysTest =
    starts("journal", "", List(), List())
      .then(asksForAJournal("unusable", NoSection)).then(asksForAJournal("unusable", Whole))
      .then(asksForAdapters("unusable", NoSection)).then(asksForAdapters("misbound", NoSection))
      .expect(invariant and refused(0) and refused(1) and found(2) and refused(3))

  run listsAreStartedWithTheExtensionTest =
    starts("journal", "", List("adapted", ""), List("")).then(usesTheExtension)
      .expect(invariant and s.plugins.length() == 3 and s.warnings == 1)

  run mistakeInAListFailsAllTest =
    starts("journal", "store", List("unusable"), List())
      .then(asksForAJournal("journal", NoSection)).then(asksForAStore("store", NoSection))
      .then(usesTheExtension)
      .expect(invariant and refused(0) and refused(1) and refused(2))

  // One that asks for the default first, so that its plugin is there.
  action defaultIsThere = starts("journal", "", List(), List()).then(asksForAJournal("", NoSection))

  run lookupBugCreatesOneForEachTest =
    defaultIsThere.then(lookupBugCreatesOneForEach)
      .expect(idNamesThePlugin(s) and not(onePluginForEachPath(s)))

  run lookupBugCreatesASecondTest =
    starts("journal", "", List(), List())
      .then(begins("journal", "", NoSection)).then(begins("journal", "journal", NoSection))
      .then(startsTheExtension).then(chooses(0)).then(ends(0)).then(lookupBugCreatesASecond(1))
      .expect(idNamesThePlugin(s) and not(onePluginForEachPath(s)))

  run lookupBugIgnoresTheIdTest =
    defaultIsThere.then(lookupBugIgnoresTheId)
      .expect(onePluginForEachPath(s) and not(idNamesThePlugin(s)))

  run lookupBugTakesTheDefaultTest =
    defaultIsThere.then(lookupBugTakesTheDefault)
      .expect(onePluginForEachPath(s) and not(mistakesAreRefused(s)))

  run lookupBugHidesTheMistakeTest =
    starts("journal", "", List(), List()).then(lookupBugHidesTheMistake)
      .expect(idNamesThePlugin(s) and not(mistakesAreRefused(s)))

  run lookupBugCompletesTheDefaultTest =
    starts("elsewhere", "", List(), List()).then(lookupBugCompletesTheDefault)
      .expect(idNamesThePlugin(s) and not(mistakesAreRefused(s)))

  run lookupBugNeedsADefaultStoreTest =
    starts("journal", "", List(), List()).then(lookupBugNeedsADefaultStore)
      .expect(missingStoreIsReported(s) and not(nothingElseIsRefused(s)))

  run lookupBugKeepsSilentTest =
    starts("journal", "", List(), List()).then(lookupBugKeepsSilent)
      .expect(nothingElseIsRefused(s) and not(missingStoreIsReported(s)))

  run lookupBugWarnsEachTimeTest =
    starts("journal", "", List(), List()).then(asksForAStore("", NoSection)).then(lookupBugWarnsEachTime)
      .expect(nothingElseIsRefused(s) and not(missingStoreIsReported(s)))

  run adaptersBugCreatesThePluginTest =
    starts("journal", "", List(), List()).then(adaptersBugCreatesThePlugin)
      .expect(firstLookupDecides(s) and not(createdOnDemand(s)))

  run adaptersBugFollowsTheLastTest =
    starts("journal", "", List(), List()).then(asksForAdapters("adapted", NoSection))
      .then(adaptersBugFollowsTheLast)
      .expect(mistakesAreRefused(s) and not(firstLookupDecides(s)))

  run lookupBugIgnoresTheCallerTest =
    starts("journal", "", List(), List()).then(lookupBugIgnoresTheCaller)
      .expect(mistakesAreRefused(s) and not(firstLookupDecides(s)))

  run lookupBugMissesTheFallbackTest =
    starts("journal", "", List(), List()).then(lookupBugMissesTheFallback)
      .expect(mistakesAreRefused(s) and not(firstLookupDecides(s)))

  run lookupBugTakesTheOtherFallbackTest =
    starts("journal", "", List(), List()).then(lookupBugTakesTheOtherFallback)
      .expect(mistakesAreRefused(s) and not(firstLookupDecides(s)))

  run lookupBugTriesAgainTest =
    starts("journal", "", List(), List()).then(asksForAJournal("unusable", NoSection))
      .then(lookupBugTriesAgain)
      .expect(idNamesThePlugin(s) and not(firstLookupDecides(s)))

  run lookupBugNeverEndsTest =
    starts("journal", "", List(), List()).then(lookupBugNeverEnds)
      .expect(createdOnDemand(s) and not(everyLookupEnds(s, true)))

  run extensionBugForgetsTheListsTest =
    starts("journal", "", List("adapted"), List()).then(extensionBugForgetsTheLists)
      .expect(mistakesAreRefused(s) and not(autoStarted(s)))

  run extensionBugStartsAllTest =
    starts("journal", "", List(), List()).then(extensionBugStartsAll)
      .expect(autoStarted(s) and not(createdOnDemand(s)))

  run extensionBugNeedsADefaultTest =
    starts("", "", List(), List()).then(extensionBugNeedsADefault)
      .expect(mistakesAreRefused(s) and not(nothingElseIsRefused(s)))

  run extensionBugForgivesTheListsTest =
    starts("journal", "", List("unusable"), List()).then(extensionBugForgivesTheLists)
      .expect(nothingElseIsRefused(s) and not(mistakesAreRefused(s)))
}
