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

  // A runner name reads a trace only when every step of its path resolves: through `use` items, aliases,
  // globs, `self::`, `super::` and `crate::` to the module files of the crate, and through the crates the
  // target's `Cargo.toml` depends on. It must end at the runner name itself in a crate outside the workspace,
  // or at a function of the workspace that reaches one (a support `named_mbt_config` only builds its config
  // from its first argument). A wrapper in the test file forwards to such a runner, not to a same-file stub,
  // to itself or around a cycle, and a name it binds itself (a nested `fn`, a `let`, a parameter, a type
  // parameter, a glob in its body) is not the module's runner. Never read a trace: a bare name the module
  // does not define or import, a crate the manifest does not declare, a step that does not resolve (an item
  // macro, `extern crate self`, a glob of a missing module file, a foreign `extern` function), a block that
  // invokes a macro other than a standard expression macro as a statement, a stub in another module, a
  // closure a support function never passes on, a call `stringify!` only quotes, a type's associated
  // function, and a rename, raw or not (#1825).
  pure val forwardLive = Set("wrapperChain", "selfQualifiedSupport", "selfWrapperLive", "wrapperSelfForwardLive",
                             "globSelfLive", "crateDeepLive", "crateImportLive", "crateConfigLive", "superGlobLive",
                             "crateAliasLive", "workspaceLive")
  pure val forwardBroken = Set("wrapperToStub", "wrapperSelf", "wrapperCrateSelf", "wrapperCycle",
                               "selfQualifiedStub", "selfQualifiedConst", "crateQualifiedStub", "wrapperNestedFn",
                               "wrapperLetClosure", "wrapperParamShadow", "superStub", "rawStub", "wrapperModStub",
                               "modStubCall", "modStubImport", "assocStub", "crateStub", "globSelfStub",
                               "bodyGlobStub", "wrapperGlobStub", "aliasStub", "qselfStub", "rawRename",
                               "crateDeepCall", "crateDeepImport", "crateDeepWrapper", "crateAliasStub",
                               "crateConfigStub", "superGlobStub", "macroStub", "externSelfStub",
                               "crateDeadClosure", "modRenameExtern", "globRenameExtern", "foreignFn",
                               "missingGlob", "crateRenamedExtern")
  pure val unresolvedBroken = Set("bareMissing", "undeclaredCrate", "workspaceStub", "macroStmtTest",
                                  "macroStmtWrapper", "crateMacroStmt", "primitiveTrait", "typeParamWrapper",
                                  "crateStringify", "rawBlockConst", "rawMacroRename", "crateUnreadableMacro",
                                  "coreAliasMacro", "crateMacroArgument", "toolchainPath", "toolchainType",
                                  "stdRenamedCrate", "nestedCoreImport", "inlinePathModule", "inlinePathMacro",
                                  "inlinePathEntry", "coreSelfImport", "nestedSelfImport", "fileInnerPath",
                                  "inlineInnerPath", "inlineNestedPath", "cfgAttrPath")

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
                   .union(forwardLive).union(forwardBroken).union(unresolvedBroken).oneOf()
    nondet matches = Bool.oneOf()
    inspect(r, matches)
  }

  val invariant = accepted == (same and not(Set(
    "unusedNamed", "shadowSpec", "loopShadow", "tupleShadow", "closureShadow",
    "unused", "ambiguous", "text", "sibling", "stringify", "outside",
    "unusedConfig", "wrongField", "nonConst", "wrongType", "unrelated", "positiveCopy", "notDriver")
    .union(rebindings).union(shadowed).union(deadCode).union(localRunners).union(shadowedMacros)
    .union(forwardBroken).union(unresolvedBroken).contains(route)))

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
    .then(inspect("globSelfLive", true)).then(inspect("globSelfLive", false))
    .then(inspect("crateDeepLive", true)).then(inspect("crateDeepLive", false))
    .then(inspect("crateImportLive", true)).then(inspect("crateImportLive", false))
    .then(inspect("crateConfigLive", true)).then(inspect("crateConfigLive", false))
    .then(inspect("superGlobLive", true)).then(inspect("superGlobLive", false))
    .then(inspect("globSelfStub", true)).then(inspect("bodyGlobStub", true)).then(inspect("wrapperGlobStub", true))
    .then(inspect("aliasStub", true)).then(inspect("qselfStub", true)).then(inspect("rawRename", true))
    .then(inspect("crateDeepCall", true)).then(inspect("crateDeepImport", true))
    .then(inspect("crateDeepWrapper", true)).then(inspect("crateAliasStub", true))
    .then(inspect("crateConfigStub", true)).then(inspect("superGlobStub", true))
    .then(inspect("macroStub", true)).then(inspect("externSelfStub", true)).then(inspect("crateDeadClosure", true))
    .then(inspect("crateAliasLive", true)).then(inspect("crateAliasLive", false))
    .then(inspect("modRenameExtern", true)).then(inspect("globRenameExtern", true)).then(inspect("foreignFn", true))
    .then(inspect("missingGlob", true)).then(inspect("crateRenamedExtern", true))
    .expect(invariant and not(accepted))

  // Names that do not resolve, macros that may define names, and crates of the workspace (#1825).
  run unresolvedTest = init
    .then(inspect("workspaceLive", true)).then(inspect("workspaceLive", false))
    .then(inspect("bareMissing", true)).then(inspect("undeclaredCrate", true)).then(inspect("workspaceStub", true))
    .then(inspect("macroStmtTest", true)).then(inspect("macroStmtWrapper", true)).then(inspect("crateMacroStmt", true))
    .then(inspect("primitiveTrait", true)).then(inspect("typeParamWrapper", true))
    .then(inspect("crateStringify", true)).then(inspect("rawBlockConst", true))
    .then(inspect("rawMacroRename", true)).then(inspect("crateUnreadableMacro", true))
    .then(inspect("coreAliasMacro", true)).then(inspect("crateMacroArgument", true))
    .then(inspect("toolchainPath", true)).then(inspect("toolchainType", true))
    .then(inspect("stdRenamedCrate", true)).then(inspect("nestedCoreImport", true))
    .then(inspect("inlinePathModule", true)).then(inspect("inlinePathMacro", true))
    .then(inspect("inlinePathEntry", true)).then(inspect("coreSelfImport", true))
    .then(inspect("nestedSelfImport", true)).then(inspect("fileInnerPath", true))
    .then(inspect("inlineInnerPath", true)).then(inspect("inlineNestedPath", true)).then(inspect("cfgAttrPath", true))
    .expect(invariant and not(accepted))
}
