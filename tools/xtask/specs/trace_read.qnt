// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
module trace_read {
  var route: str
  var same: bool
  var accepted: bool

  pure val outerReads = Set("nestedBuild", "elseOuter", "forOuter", "ifOuter", "whileOuter", "nestedSource", "nestedPath", "localCall", "declared")
  pure val shadowed = Set("localBuild", "maskedSource", "maskedPath", "closureCall", "nestedCall", "paramCall", "hidden",
                          "closureRebound")
  pure val rebindings = Set("tuplePath", "elsePath", "structPath", "tupleSource", "elseSource", "structSource")
  // A read that no path from the test runs: a known-false branch or cfg, a closure never
  // mentioned again, or a statement after return or panic (#1329).
  pure val deadCode = Set("ifFalse", "elseOfTrue", "whileFalse", "cfgAny", "cfgNotAll", "cfgMacro", "cfgHelper",
                          "cfgArm", "uncalledClosure", "statementClosure", "afterReturn", "afterPanic", "deadHelper",
                          "closureHelper", "deadRunTest", "fixtureIfFalse", "fixtureAfterReturn", "fixtureClosure",
                          "fixtureCfg", "cfgTry", "wildClosure", "parenClosure",
                          "deadWrapper", "panicUnshadowed", "panicStdImport", "panicStdQualified",
                          "panicShadowedStd", "cfgUnshadowed", "panicSiblingMacro", "panicChildMacro",
                          "panicLateMacro", "panicBlockExited", "cfgSiblingMacro", "cfgDisabledPanicModule",
                          "cfgDisabledPanicFn", "cfgDisabledPanicBlock", "cfgDisabledUseModule")
  // A runner name the test file defines or renames itself, so the call is not the support runner (#1329).
  pure val localRunners = Set("moduleRunner", "moduleRunTest", "moduleNamed", "renamedRunner", "staticRunner",
                              "nestedOther", "stubRunTest", "callbackShadow")
  // The live forms next to each dead one: they still read the trace.
  pure val liveTwins = Set("calledClosure", "passedClosure", "argumentClosure", "guardedReturn", "cfgTest",
                           "cfgNotAny", "ifTrue", "importedRunner", "beforeReturn", "fixtureCalled", "closureCaptured",
                           "cfgReturn", "tailClosure", "qualifiedNamed", "macroPatternClosure", "cfgDeadReturn",
                           "wrapperRunner", "localRejected", "cfgAttrPanic", "manyClosures",
                           "panicShadowed", "panicShadowedBody", "panicImport", "panicUnresolved",
                           "panicNestedBlock", "cfgShadowed", "cfgImport", "includeUnshadowed",
                           "includeSiblingMacro", "cfgDisabledIncludeModule", "cfgEnabledPanicMacro")
  // A built-in macro shadowed by a local definition or import must not credit a fixture read.
  pure val shadowedMacros = Set("includeShadowed", "includeImport")

  // An owned copy of the spec string names the same spec as the string itself (#1426).
  pure val ownedConversions = Set("owned", "ownedImported")

  // A helper parameter carries the spec its caller passes: the registered test must pass the registered spec
  // to the parameter the config reads, which the helper does not rebind. Every parameter and argument of
  // the call must be compiled unconditionally, and the parameter must not be `mut` (#1427).
  pure val helperLive = Set("helperParam", "helperBuilt", "helperImported")
  pure val helperBroken = Set("helperSwapped", "helperRebound", "helperOtherParam", "helperDisabledArgument",
                              "helperDisabledParam", "helperMutParam")

  // A path joined to the built-in `env!("CARGO_MANIFEST_DIR")` names the file it would name relative to the
  // manifest directory, also when a helper returns it (#1428).
  pure val manifestLive = Set("manifestJoin", "manifestHelper")
  pure val manifestBroken = Set("manifestShadowedEnv", "manifestOtherVariable", "manifestBuilderGlob")

  pure val importedLive = Set("importedConfig", "importedErr", "importedHelper", "activeArgument", "liveAfterIf",
                             "andRightRuns", "orRightRuns", "trueMatchGuard", "matchLiveArm", "matchOpenArm",
                             "selfGroupAbsolute", "armCfgRemovedFirst", "armGuardedWild", "armNoneThenWild",
                             "cfgAndRuns", "cfgMatchLive", "itemAllConst", "itemAllBuilder", "armTupleOpen",
                             "matchReturnSome", "globSibling", "macroGlobSibling", "stdMacroStatement")
  pure val importedBroken = Set("importedDiscarded", "importedUnchecked", "importedPropagated", "importedLocalRunner",
                                "importedForeign", "importedShadow", "importedStub", "importedRebound",
                                "importedWrongKind", "importedNested", "importedFakeModule",
                                "importedAsync", "importedCfgAttr", "importedAsyncHelper", "importedIgnoredClosure",
                                "disabledSpec", "disabledGenerator", "conditionalRebound", "disabledArgument",
                                "aliasedModule", "earlyReturn", "earlyElse", "bothReturn", "disabledHelper",
                                "andRightSkipped", "orRightSkipped", "falseMatchGuard", "matchSkippedArm",
                                "matchSettledArm", "selfGroupRelative", "armCfgAttr", "armWildSettled", "cfgAndSkipped",
                                "cfgMatchSkipped", "itemCfgConst", "itemCfgBuilder", "armUnitSettled",
                                "armTupleSettled", "matchReturnBefore", "globSpec", "globRunner", "macroGlob", "macroUseModShadow",
                                "parentMacroShadow", "macroUseExternCrate", "helperGlobFollow", "helperMacroFollow",
                                "builderGlobBody", "unitStructSpec", "qualifiedMacroCall", "useImportShadow", "useRenameShadow")

  pure def reachable(r: str): bool =
    outerReads.contains(r) or r == "direct" or r == "helper" or r == "constant" or r == "static" or
    r == "config" or r == "quoted" or r == "returned" or r == "restored" or r == "innerSpec" or
    r == "attribute" or r == "mutant" or r == "callback" or r == "into" or r == "fixtureHelper" or
    r == "named" or r == "local" or r == "runner" or r == "argument" or liveTwins.contains(r) or
    manifestLive.contains(r) or helperLive.contains(r) or ownedConversions.contains(r) or importedLive.contains(r)

  action inspect(r: str, matches: bool): bool = all {
    route' = r,
    same' = matches,
    accepted' = (matches and reachable(r)),
  }

  action init = inspect("unused", true)
  action step = {
    nondet r = Set("direct", "helper", "constant", "static", "unused", "ambiguous",
                   "attribute", "mutant", "callback", "into", "fixtureHelper", "unrelated", "positiveCopy", "notDriver",
                   "config", "quoted", "returned", "unusedConfig", "wrongField", "nonConst", "wrongType",
                   "unusedNamed", "shadowSpec", "loopShadow", "tupleShadow", "closureShadow",
                   "restored", "innerSpec", "named", "local", "text", "sibling", "stringify", "runner", "argument", "outside").union(rebindings).union(outerReads).union(shadowed)
                   .union(deadCode).union(localRunners).union(liveTwins).union(shadowedMacros).union(importedLive)
                   .union(importedBroken).union(ownedConversions)
                   .union(helperLive).union(helperBroken).union(manifestLive).union(manifestBroken).oneOf()
    nondet matches = Bool.oneOf()
    inspect(r, matches)
  }

  val invariant = accepted == (same and not(Set(
    "unusedNamed", "shadowSpec", "loopShadow", "tupleShadow", "closureShadow",
    "unused", "ambiguous", "text", "sibling", "stringify", "outside",
    "unusedConfig", "wrongField", "nonConst", "wrongType", "unrelated", "positiveCopy", "notDriver")
    .union(rebindings).union(shadowed).union(deadCode).union(localRunners).union(shadowedMacros)
    .union(importedBroken).union(helperBroken).union(manifestBroken).contains(route)))

  run fixtureTest = init
    .then(inspect("constant", true)).then(inspect("static", true))
    .then(inspect("local", true)).then(inspect("helper", true))
    .then(inspect("direct", true))
    .then(inspect("constant", false)).then(inspect("ambiguous", true))
    .then(inspect("text", true)).then(inspect("sibling", true))
    .then(inspect("stringify", true))
    .expect(invariant and not(accepted))

  run specTest = init
    .then(inspect("runner", true))
    .then(inspect("named", true)).then(inspect("named", false))
    .then(inspect("argument", true)).then(inspect("argument", false))
    .then(inspect("config", true)).then(inspect("config", false))
    .then(inspect("quoted", true))
    .then(inspect("returned", true)).then(inspect("returned", false))
    .then(inspect("unusedConfig", true)).then(inspect("wrongField", true))
    .then(inspect("nonConst", true)).then(inspect("wrongType", true))
    .then(inspect("attribute", true)).then(inspect("attribute", false))
    .then(inspect("mutant", true)).then(inspect("mutant", false))
    .then(inspect("callback", true)).then(inspect("callback", false))
    .then(inspect("into", true)).then(inspect("into", false))
    .then(inspect("fixtureHelper", true)).then(inspect("fixtureHelper", false))
    .then(inspect("unrelated", true)).then(inspect("positiveCopy", true))
    .then(inspect("notDriver", true))
    .then(inspect("unusedNamed", true)).then(inspect("shadowSpec", true))
    .then(inspect("loopShadow", true)).then(inspect("tupleShadow", true))
    .then(inspect("closureShadow", true))
    .then(inspect("restored", true)).then(inspect("innerSpec", true))
    .then(inspect("outside", true))
    .then(inspect("tuplePath", true)).then(inspect("elsePath", true))
    .then(inspect("structPath", true))
    .then(inspect("tupleSource", true)).then(inspect("elseSource", true))
    .then(inspect("structSource", true))
    .then(inspect("elseOuter", true))
    .then(inspect("forOuter", true))
    .then(inspect("ifOuter", true))
    .then(inspect("whileOuter", true))
    .then(inspect("nestedSource", true))
    .then(inspect("nestedPath", true))
    .then(inspect("localCall", true))
    .then(inspect("declared", true))
    .then(inspect("localBuild", true))
    .then(inspect("maskedSource", true))
    .then(inspect("maskedPath", true))
    .then(inspect("closureCall", true))
    .then(inspect("nestedCall", true))
    .then(inspect("paramCall", true))
    .then(inspect("hidden", true))
    .then(inspect("nestedBuild", true)).then(inspect("nestedBuild", false))
    .expect(invariant and not(accepted))

  // Kept apart from specTest: one longer chain nests past the evaluator's JSON depth limit.
  run reachTest = init
    .then(inspect("calledClosure", true)).then(inspect("calledClosure", false))
    .then(inspect("passedClosure", true)).then(inspect("argumentClosure", true))
    .then(inspect("guardedReturn", true)).then(inspect("beforeReturn", true))
    .then(inspect("fixtureCalled", true)).then(inspect("fixtureCalled", false))
    .then(inspect("cfgTest", true)).then(inspect("cfgNotAny", true)).then(inspect("cfgNotAny", false))
    .then(inspect("ifTrue", true)).then(inspect("importedRunner", true)).then(inspect("importedRunner", false))
    .then(inspect("ifFalse", true)).then(inspect("elseOfTrue", true)).then(inspect("whileFalse", true))
    .then(inspect("cfgAny", true)).then(inspect("cfgNotAll", true)).then(inspect("cfgMacro", true))
    .then(inspect("cfgHelper", true)).then(inspect("cfgArm", true))
    .then(inspect("uncalledClosure", true)).then(inspect("statementClosure", true))
    .then(inspect("fixtureIfFalse", true)).then(inspect("fixtureAfterReturn", true))
    .then(inspect("fixtureClosure", true)).then(inspect("fixtureCfg", true))
    .then(inspect("afterReturn", true)).then(inspect("afterPanic", true))
    .then(inspect("deadHelper", true)).then(inspect("closureHelper", true)).then(inspect("deadRunTest", true))
    .then(inspect("moduleRunner", true)).then(inspect("moduleRunTest", true)).then(inspect("moduleNamed", true))
    .then(inspect("renamedRunner", true)).then(inspect("staticRunner", true))
    .then(inspect("nestedOther", true)).then(inspect("stubRunTest", true)).then(inspect("callbackShadow", true))
    .then(inspect("closureCaptured", true)).then(inspect("cfgReturn", true))
    .then(inspect("closureRebound", true)).then(inspect("cfgTry", true))
    .then(inspect("tailClosure", true)).then(inspect("qualifiedNamed", true))
    .then(inspect("macroPatternClosure", true)).then(inspect("cfgDeadReturn", true))
    .then(inspect("wrapperRunner", true)).then(inspect("wrapperRunner", false))
    .then(inspect("wildClosure", true)).then(inspect("parenClosure", true))
    .then(inspect("localRejected", true)).then(inspect("cfgAttrPanic", true)).then(inspect("manyClosures", true))
    .then(inspect("deadWrapper", true))
    .expect(invariant and not(accepted))

  run macroTest = init
    .then(inspect("panicShadowed", true)).then(inspect("panicShadowedBody", true))
    .then(inspect("panicImport", true)).then(inspect("panicUnshadowed", true))
    .then(inspect("panicStdImport", true))
    .then(inspect("cfgShadowed", true)).then(inspect("cfgImport", true))
    .then(inspect("cfgUnshadowed", true))
    .then(inspect("includeUnshadowed", true)).then(inspect("includeShadowed", true))
    .then(inspect("includeImport", true))
    .then(inspect("panicUnresolved", true))
    .then(inspect("panicStdQualified", true)).then(inspect("panicShadowedStd", true))
    .then(inspect("panicSiblingMacro", true)).then(inspect("panicChildMacro", true))
    .then(inspect("panicLateMacro", true)).then(inspect("panicBlockExited", true))
    .then(inspect("panicNestedBlock", true))
    .then(inspect("cfgSiblingMacro", true))
    .then(inspect("includeSiblingMacro", true))
    .then(inspect("cfgDisabledPanicModule", true))
    .then(inspect("cfgDisabledIncludeModule", true))
    .then(inspect("cfgDisabledPanicFn", true)).then(inspect("cfgDisabledPanicBlock", true))
    .then(inspect("cfgEnabledPanicMacro", true)).then(inspect("cfgDisabledUseModule", true))
    .expect(invariant and not(accepted))

  run importTest = init
    .then(inspect("importedConfig", true)).then(inspect("importedConfig", false))
    .then(inspect("importedErr", true)).then(inspect("importedErr", false))
    .then(inspect("importedDiscarded", true)).then(inspect("importedUnchecked", true))
    .then(inspect("importedPropagated", true))
    .then(inspect("importedLocalRunner", true)).then(inspect("importedForeign", true))
    .then(inspect("importedHelper", true)).then(inspect("importedHelper", false))
    .then(inspect("importedShadow", true)).then(inspect("importedStub", true))
    .then(inspect("importedRebound", true)).then(inspect("importedWrongKind", true))
    .then(inspect("importedNested", true)).then(inspect("importedFakeModule", true))
    .then(inspect("importedAsync", true)).then(inspect("importedCfgAttr", true))
    .then(inspect("importedAsyncHelper", true)).then(inspect("importedIgnoredClosure", true))
    .then(inspect("disabledSpec", true)).then(inspect("disabledGenerator", true))
    .then(inspect("conditionalRebound", true)).then(inspect("disabledArgument", true))
    .then(inspect("activeArgument", true)).then(inspect("aliasedModule", true))
    .then(inspect("earlyReturn", true)).then(inspect("earlyElse", true))
    .then(inspect("bothReturn", true)).then(inspect("liveAfterIf", true))
    .then(inspect("mutant", true)).then(inspect("mutant", false))
    .then(inspect("unrelated", true)).then(inspect("positiveCopy", true))
    .then(inspect("disabledHelper", true))
    .then(inspect("andRightRuns", true)).then(inspect("andRightSkipped", true))
    .then(inspect("orRightRuns", true)).then(inspect("orRightSkipped", true))
    .then(inspect("trueMatchGuard", true)).then(inspect("falseMatchGuard", true))
    .then(inspect("matchLiveArm", true)).then(inspect("matchSkippedArm", true))
    .then(inspect("matchOpenArm", true)).then(inspect("matchSettledArm", true))
    .then(inspect("selfGroupAbsolute", true)).then(inspect("selfGroupRelative", true))
    .expect(invariant and not(accepted))

  // A match arm runs like a statement: its `cfg` and the arms before it decide, whatever the scrutinee,
  // and `cfg!` decides a condition like a literal (#1435). A glob import, or any statement the scan
  // cannot read such as a macro call that may expand to one, hides every outer name, so the imported route
  // reads no name it could hide.
  run armTest = init
    .then(inspect("armCfgAttr", true)).then(inspect("armCfgRemovedFirst", true))
    .then(inspect("armWildSettled", true)).then(inspect("armGuardedWild", true))
    .then(inspect("armNoneThenWild", true))
    .then(inspect("cfgAndSkipped", true)).then(inspect("cfgAndRuns", true))
    .then(inspect("itemAllConst", true)).then(inspect("itemCfgConst", true))
    .then(inspect("itemAllBuilder", true)).then(inspect("itemCfgBuilder", true))
    .then(inspect("armTupleOpen", true)).then(inspect("armUnitSettled", true)).then(inspect("armTupleSettled", true))
    .then(inspect("matchReturnSome", true)).then(inspect("matchReturnBefore", true))
    .then(inspect("globSibling", true)).then(inspect("globSpec", true)).then(inspect("globRunner", true))
    .then(inspect("macroGlobSibling", true)).then(inspect("stdMacroStatement", true)).then(inspect("macroGlob", true))
    .then(inspect("macroUseModShadow", true)).then(inspect("parentMacroShadow", true))
    .then(inspect("macroUseExternCrate", true))
    .then(inspect("helperGlobFollow", true)).then(inspect("helperMacroFollow", true))
    .then(inspect("builderGlobBody", true)).then(inspect("unitStructSpec", true)).then(inspect("qualifiedMacroCall", true))
    .then(inspect("useImportShadow", true)).then(inspect("useRenameShadow", true))
    .then(inspect("cfgMatchLive", true)).then(inspect("cfgMatchSkipped", true))
    .expect(invariant and not(accepted))

  run ownedTest = init
    .then(inspect("owned", true)).then(inspect("owned", false))
    .then(inspect("ownedImported", true)).then(inspect("ownedImported", false))
    .expect(invariant and not(accepted))

  run helperTest = init
    .then(inspect("helperParam", true)).then(inspect("helperParam", false))
    .then(inspect("helperBuilt", true)).then(inspect("helperBuilt", false))
    .then(inspect("helperImported", true)).then(inspect("helperImported", false))
    .then(inspect("helperSwapped", true)).then(inspect("helperRebound", true))
    .then(inspect("helperOtherParam", true))
    .then(inspect("helperDisabledArgument", true)).then(inspect("helperDisabledParam", true))
    .then(inspect("helperMutParam", true))
    .expect(invariant and not(accepted))

  run manifestTest = init
    .then(inspect("manifestJoin", true)).then(inspect("manifestJoin", false))
    .then(inspect("manifestHelper", true)).then(inspect("manifestHelper", false))
    .then(inspect("manifestShadowedEnv", true)).then(inspect("manifestOtherVariable", true))
    .then(inspect("manifestBuilderGlob", true))
    .expect(invariant and not(accepted))
}
