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

  // A runner name defined in the test file reads a trace only when it forwards to a runner the file does not
  // stub: not to a same-file stub, not to itself through `self::` or `crate::`, and not around a cycle. The
  // same holds for a stub called through `self::` or `crate::`. A name the wrapper itself binds (a nested `fn`, a
  // `let`, a parameter) is not the module's runner, `super::` never names the test's module, and a raw
  // identifier names the same item as the plain one. A path through a module or type this file defines, or
  // straight through `crate::` to a name, is never a runner either (#1825).
  pure val forwardLive = Set("wrapperChain", "selfQualifiedSupport", "selfWrapperLive", "wrapperSelfForwardLive",
                             "rawConfigPathLive", "wrapperLaterLetLive", "wrapperLaterModuleLetLive",
                             "wrapperClosureParamLive", "wrapperInBodyUseLive", "wrapperSelfQualifiedLive",
                             "leadingColonImportLive", "leadingColonGlobLive", "letRunnerModuleCallLive",
                             "wrapperSelfRealLocalModLive", "wrapperLocalModSelfReimportLive",
                             "wrapperForeignRenameNoGlobLive")
  pure val forwardBroken = Set("wrapperToStub", "wrapperSelf", "wrapperCrateSelf", "wrapperCycle",
                               "selfQualifiedStub", "selfQualifiedConst", "crateQualifiedStub", "wrapperNestedFn",
                               "wrapperLetClosure", "wrapperParamShadow", "superStub", "rawStub", "wrapperModStub",
                               "modStubCall", "modStubImport", "assocStub", "crateStub", "rawConstShadow",
                               "rawRenamedStub", "globSelfStub", "globCrateStub", "superGlobStub",
                               "useOrderStub", "useOrderStubReversed", "rawStaticShadow", "rawStaticShadow2",
                               "tupleStructStub", "wrapperUseOrderStub", "wrapperUseOrderStubReversed",
                               "wrapperSelfGroupStub", "wrapperSelfGroupStubReversed",
                               "superSelfAliasDirectStub", "superSelfAliasReimportStub",
                               "nestedModCrateStub", "wrapperAliasVsCrateStub",
                               "wrapperUseStubGlobStub", "wrapperUseSuperGlobStub",
                               "wrapperBareLocalModStub", "wrapperFnRenameStub",
                               "wrapperSelfUnderModGlobStub", "wrapperCrateUnderModGlobStub",
                               "wrapperSelfUseUnderModGlobStub")

  pure def reachable(r: str): bool =
    outerReads.contains(r) or r == "direct" or r == "helper" or r == "constant" or r == "static" or
    r == "config" or r == "quoted" or r == "returned" or r == "restored" or r == "innerSpec" or
    r == "attribute" or r == "mutant" or r == "callback" or r == "into" or r == "fixtureHelper" or
    r == "named" or r == "local" or r == "runner" or r == "argument" or liveTwins.contains(r) or
    forwardLive.contains(r)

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
                   .union(deadCode).union(localRunners).union(liveTwins).union(shadowedMacros)
                   .union(forwardLive).union(forwardBroken).oneOf()
    nondet matches = Bool.oneOf()
    inspect(r, matches)
  }

  val invariant = accepted == (same and not(Set(
    "unusedNamed", "shadowSpec", "loopShadow", "tupleShadow", "closureShadow",
    "unused", "ambiguous", "text", "sibling", "stringify", "outside",
    "unusedConfig", "wrongField", "nonConst", "wrongType", "unrelated", "positiveCopy", "notDriver")
    .union(rebindings).union(shadowed).union(deadCode).union(localRunners).union(shadowedMacros)
    .union(forwardBroken).contains(route)))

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

  run forwardTest = init
    .then(inspect("wrapperChain", true)).then(inspect("wrapperChain", false))
    .then(inspect("selfQualifiedSupport", true)).then(inspect("selfQualifiedSupport", false))
    .then(inspect("selfWrapperLive", true)).then(inspect("selfWrapperLive", false))
    .then(inspect("wrapperSelfForwardLive", true)).then(inspect("wrapperSelfForwardLive", false))
    .then(inspect("wrapperToStub", true)).then(inspect("wrapperSelf", true))
    .then(inspect("wrapperCrateSelf", true)).then(inspect("wrapperCycle", true))
    .then(inspect("selfQualifiedStub", true)).then(inspect("selfQualifiedConst", true))
    .then(inspect("crateQualifiedStub", true))
    .then(inspect("wrapperNestedFn", true)).then(inspect("wrapperLetClosure", true))
    .then(inspect("wrapperParamShadow", true)).then(inspect("superStub", true)).then(inspect("rawStub", true))
    .then(inspect("wrapperModStub", true)).then(inspect("modStubCall", true)).then(inspect("modStubImport", true))
    .then(inspect("assocStub", true)).then(inspect("crateStub", true))
    .then(inspect("rawConfigPathLive", true)).then(inspect("wrapperLaterLetLive", true))
    .then(inspect("wrapperLaterModuleLetLive", true)).then(inspect("wrapperClosureParamLive", true))
    .then(inspect("wrapperInBodyUseLive", true)).then(inspect("wrapperSelfQualifiedLive", true))
    .then(inspect("leadingColonImportLive", true))
    .then(inspect("leadingColonGlobLive", true))
    .then(inspect("rawConstShadow", true)).then(inspect("rawRenamedStub", true))
    .then(inspect("globSelfStub", true)).then(inspect("globCrateStub", true))
    .then(inspect("superGlobStub", true)).then(inspect("useOrderStub", true))
    .then(inspect("useOrderStubReversed", true))
    .then(inspect("rawStaticShadow", true)).then(inspect("rawStaticShadow2", true))
    .then(inspect("tupleStructStub", true))
    .then(inspect("wrapperUseOrderStub", true)).then(inspect("wrapperUseOrderStubReversed", true))
    .expect(invariant and not(accepted))

  // Kept apart from forwardTest: one longer chain nests past the evaluator's JSON depth limit.
  run forwardGlobTest = init
    .then(inspect("letRunnerModuleCallLive", true)).then(inspect("wrapperSelfRealLocalModLive", true))
    .then(inspect("wrapperLocalModSelfReimportLive", true)).then(inspect("wrapperForeignRenameNoGlobLive", true))
    .then(inspect("wrapperSelfGroupStub", true)).then(inspect("wrapperSelfGroupStubReversed", true))
    .then(inspect("superSelfAliasDirectStub", true)).then(inspect("superSelfAliasReimportStub", true))
    .then(inspect("nestedModCrateStub", true)).then(inspect("wrapperAliasVsCrateStub", true))
    .then(inspect("wrapperUseStubGlobStub", true)).then(inspect("wrapperUseSuperGlobStub", true))
    .then(inspect("wrapperBareLocalModStub", true)).then(inspect("wrapperFnRenameStub", true))
    .then(inspect("wrapperSelfUnderModGlobStub", true)).then(inspect("wrapperCrateUnderModGlobStub", true))
    .then(inspect("wrapperSelfUseUnderModGlobStub", true))
    .expect(invariant and not(accepted))
}
