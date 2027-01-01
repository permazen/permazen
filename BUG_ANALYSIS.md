# Permazen Bug & Problem Analysis Report

- **Project:** Permazen `5.3.0` (`HEAD` commit `07d08fc554`)
- **Scope:** Root POM / build configuration, all 29 active Maven sub-modules in `pom.xml`, and 5 unlisted/inactive module directories
- **Total Verified Findings:** **397** (from 400 candidates audited across the codebase)

## Executive Summary

| Severity | Count |
| :--- | ---: |
| **Critical** | 24 |
| **High** | 123 |
| **Medium** | 160 |
| **Low** | 82 |
| **Info** | 8 |
| **Total** | **397** |

### Critical Findings Overview (24)

- **`permazen-core`** — Layout.deleteObjectData() deletes all database metadata instead of the object schema index ([`Layout.java:276-290`](permazen-core/src/main/java/io/permazen/core/Layout.java#L276-L290))
- **`permazen-core`** — MapField.copy() and SetField.copy() silently wipe out field contents when copying an object to itself with a non-empty objectIdMap ([`MapField.java:202-245`](permazen-core/src/main/java/io/permazen/core/MapField.java#L202-L245))
- **`permazen-core`** — Schema.initialize() keys deleteActionKeyRanges by ReferenceField identity, disabling ObjType filtering for DeleteAction and causing wrong cascade deletes/exceptions ([`Schema.java:97-125`](permazen-core/src/main/java/io/permazen/core/Schema.java#L97-L125))
- **`permazen-core`** — Transaction.migrateSchema() permanently corrupts composite indexes when narrowing a ReferenceField's allowed types resets the field ([`Transaction.java:1645-1845`](permazen-core/src/main/java/io/permazen/core/Transaction.java#L1645-L1845))
- **`permazen-core`** — Transaction.migrateSchema() permanently corrupts MapKeyIndex when key becomes indexed while value reference types narrow ([`Transaction.java:1767-1787`](permazen-core/src/main/java/io/permazen/core/Transaction.java#L1767-L1787))
- **`permazen-core`** — XMLObjectSerializer.write() fails to emit generated:TYPE: IDs for ReferenceField values when includeStorageIds is false (default) ([`XMLObjectSerializer.java:815-829,878-901,1003-1006,1130`](permazen-core/src/main/java/io/permazen/core/util/XMLObjectSerializer.java#L815-L829))
- **`permazen-core`** — XXE vulnerability in XMLObjectSerializer.read(InputStream, boolean) via unhardened XMLInputFactory ([`XMLObjectSerializer.java:389-397`](permazen-core/src/main/java/io/permazen/core/util/XMLObjectSerializer.java#L389-L397))
- **`permazen-core`** — XXE vulnerability in SchemaModel.fromXML(InputStream) via unhardened XMLInputFactory ([`SchemaModel.java:209-221`](permazen-core/src/main/java/io/permazen/schema/SchemaModel.java#L209-L221))
- **`permazen-core`** — SchemaObjectType.schemaEpoch is omitted from XML serialization/deserialization, corrupting database schema metadata on reload ([`SchemaObjectType.java:42-81,179-238,280-281`](permazen-core/src/main/java/io/permazen/schema/SchemaObjectType.java#L42-L81))
- **`permazen-jsck`** — Multi-schema object validation scans object types repeatedly and validates objects against the wrong schema version ([`Jsck.java:267-362`](permazen-jsck/src/main/java/io/permazen/jsck/Jsck.java#L267-L362))
- **`permazen-jsck`** — Repairing invalid object flags or trailing meta-data overwrites object meta-data with schema index 0 ([`Jsck.java:338-347`](permazen-jsck/src/main/java/io/permazen/jsck/Jsck.java#L338-L347))
- **`permazen-kv`** — MutableView.RangeIterator fails to reopen underlying iterator after rebase when kviter is null, silently missing keys ([`MutableView.java:498-505`](permazen-kv/src/main/java/io/permazen/kv/mvcc/MutableView.java#L498-L505))
- **`permazen-kv`** — AbstractKVNavigableSet.pollFirst()/pollLast() bypass remove() and directly delete raw KVStore keys ([`AbstractKVNavigableSet.java:199-219`](permazen-kv/src/main/java/io/permazen/kv/util/AbstractKVNavigableSet.java#L199-L219))
- **`permazen-kv`** — PrefixKVStore does not override apply(Mutations), applying unprefixed mutations to the containing KVStore ([`PrefixKVStore.java:20-114`](permazen-kv/src/main/java/io/permazen/kv/util/PrefixKVStore.java#L20-L114))
- **`permazen-kv`** — XXE vulnerability in XMLSerializer.read(InputStream) ([`XMLSerializer.java:85-88`](permazen-kv/src/main/java/io/permazen/kv/util/XMLSerializer.java#L85-L88))
- **`permazen-kv-array`** — Trivial compaction truncates WAL after releasing writeLock, losing concurrent committed writes ([`AtomicArrayKVStore.java:1212-1234`](permazen-kv-array/src/main/java/io/permazen/kv/array/AtomicArrayKVStore.java#L1212-L1234))
- **`permazen-kv-array`** — Trailing partial write in modsFile is not truncated on recovery, losing or corrupting later commits ([`AtomicArrayKVStore.java:526-545`](permazen-kv-array/src/main/java/io/permazen/kv/array/AtomicArrayKVStore.java#L526-L545))
- **`permazen-kv-mssql`** — MSSQLKVTransaction fails to override updateBatch() for 4-param MERGE PUT, causing data corruption, IndexOutOfBoundsException, and AssertionError ([`MSSQLKVTransaction.java:38-49`](permazen-kv-mssql/src/main/java/io/permazen/kv/mssql/MSSQLKVTransaction.java#L38-L49))
- **`permazen-kv-mvstore`** — MVStoreAtomicKVStore.apply() commits after each individual mutation (non-atomic) and ignores `sync` ([`MVStoreAtomicKVStore.java:78-95, 105-136`](permazen-kv-mvstore/src/main/java/io/permazen/kv/mvstore/MVStoreAtomicKVStore.java#L78-L95))
- **`permazen-kv-raft`** — LeaderRole.updateLeaseTimeout() uses wrong majority index ((length + 1) / 2), causing minority/isolated leases, NPE, and AIOOBE ([`LeaderRole.java:315-345`](permazen-kv-raft/src/main/java/io/permazen/kv/raft/LeaderRole.java#L315-L345))
- **`permazen-kv-raft`** — Role.advanceReadyTransaction() prematurely disables rebasing for read-only linearizable transactions, skipping conflict checks and committing stale reads ([`Role.java:378-394`](permazen-kv-raft/src/main/java/io/permazen/kv/raft/Role.java#L378-L394))
- **`permazen-kv-raft`** — Role.applyCommittedLogEntries() always passes sync=false to AtomicKVStore.apply() due to pre-increment index check ([`Role.java:147-207`](permazen-kv-raft/src/main/java/io/permazen/kv/raft/Role.java#L147-L207))
- **`permazen-kv-simple`** — Non-unique Lock comparators in TreeSet drop concurrent read locks and remove wrong owners' locks ([`Lock.java:28-38`](permazen-kv-simple/src/main/java/io/permazen/kv/simple/Lock.java#L28-L38))
- **`permazen-kv-simple`** — LockManager timeout calculation breaks holdTimeout=0 (1ms timeout), waitTimeout=0 (infinite wait), and multi-holder waits ([`LockManager.java:163-175, 272-277, 335-341`](permazen-kv-simple/src/main/java/io/permazen/kv/simple/LockManager.java#L163-L175))

## Summary by Maven Sub-Module

| Module | Status | Critical | High | Medium | Low | Info | Total |
| :--- | :--- | ---: | ---: | ---: | ---: | ---: | ---: |
| [`root`](#root-root-pom--build-configuration) | Root POM | 0 | 0 | 0 | 2 | 1 | **3** |
| [`permazen-ant`](#permazen-ant) | Active | 0 | 2 | 0 | 1 | 0 | **3** |
| [`permazen-cli`](#permazen-cli) | Active | 0 | 7 | 9 | 3 | 0 | **19** |
| [`permazen-cliapp`](#permazen-cliapp) | Active | 0 | 0 | 0 | 1 | 0 | **1** |
| [`permazen-core`](#permazen-core) | Active | 9 | 15 | 20 | 10 | 0 | **54** |
| [`permazen-encoding`](#permazen-encoding) | Active | 0 | 7 | 11 | 4 | 0 | **22** |
| [`permazen-jsck`](#permazen-jsck) | Active | 2 | 5 | 5 | 2 | 0 | **14** |
| [`permazen-kv`](#permazen-kv) | Active | 4 | 14 | 18 | 6 | 0 | **42** |
| [`permazen-kv-array`](#permazen-kv-array) | Active | 2 | 4 | 4 | 5 | 0 | **15** |
| [`permazen-kv-bdb`](#permazen-kv-bdb) | Active | 0 | 3 | 2 | 1 | 0 | **6** |
| [`permazen-kv-caching`](#permazen-kv-caching) | Active | 0 | 5 | 8 | 5 | 0 | **18** |
| [`permazen-kv-cockroach`](#permazen-kv-cockroach) | Active | 0 | 0 | 2 | 1 | 0 | **3** |
| [`permazen-kv-fdb`](#permazen-kv-fdb) | Active | 0 | 4 | 2 | 1 | 0 | **7** |
| [`permazen-kv-leveldb`](#permazen-kv-leveldb) | Active | 0 | 1 | 2 | 2 | 0 | **5** |
| [`permazen-kv-lmdb`](#permazen-kv-lmdb) | Active | 0 | 1 | 2 | 1 | 0 | **4** |
| [`permazen-kv-mssql`](#permazen-kv-mssql) | Active | 1 | 1 | 2 | 0 | 0 | **4** |
| [`permazen-kv-mvstore`](#permazen-kv-mvstore) | Active | 1 | 2 | 0 | 1 | 0 | **4** |
| [`permazen-kv-mysql`](#permazen-kv-mysql) | Active | 0 | 0 | 1 | 1 | 0 | **2** |
| [`permazen-kv-raft`](#permazen-kv-raft) | Active | 3 | 12 | 10 | 9 | 0 | **34** |
| [`permazen-kv-simple`](#permazen-kv-simple) | Active | 2 | 4 | 3 | 0 | 0 | **9** |
| [`permazen-kv-spanner`](#permazen-kv-spanner) | Active | 0 | 3 | 2 | 3 | 0 | **8** |
| [`permazen-kv-sql`](#permazen-kv-sql) | Active | 0 | 2 | 3 | 3 | 1 | **9** |
| [`permazen-kv-sqlite`](#permazen-kv-sqlite) | Active | 0 | 1 | 1 | 2 | 0 | **4** |
| [`permazen-kv-test`](#permazen-kv-test) | Active | 0 | 0 | 3 | 1 | 0 | **4** |
| [`permazen-kv-xodus`](#permazen-kv-xodus) | Active | 0 | 1 | 4 | 2 | 0 | **7** |
| [`permazen-main`](#permazen-main) | Active | 0 | 13 | 20 | 6 | 0 | **39** |
| [`permazen-maven-plugin`](#permazen-maven-plugin) | Active | 0 | 0 | 3 | 0 | 1 | **4** |
| [`permazen-spring`](#permazen-spring) | Active | 0 | 3 | 4 | 2 | 0 | **9** |
| [`permazen-test`](#permazen-test) | Active | 0 | 0 | 0 | 0 | 0 | **0** |
| [`permazen-util`](#permazen-util) | Active | 0 | 13 | 12 | 3 | 0 | **28** |
| [`permazen-app`](#permazen-app) | Unlisted/Inactive | 0 | 0 | 0 | 0 | 1 | **1** |
| [`permazen-demo`](#permazen-demo) | Unlisted/Inactive | 0 | 0 | 1 | 0 | 1 | **2** |
| [`permazen-guiapp`](#permazen-guiapp) | Unlisted/Inactive | 0 | 0 | 2 | 2 | 1 | **5** |
| [`permazen-kv-muxable`](#permazen-kv-muxable) | Unlisted/Inactive | 0 | 0 | 0 | 0 | 1 | **1** |
| [`permazen-vaadin`](#permazen-vaadin) | Unlisted/Inactive | 0 | 0 | 4 | 2 | 1 | **7** |

---

## Root Build Configuration

### root (Root POM & Build Configuration)

#### 1. [Low] Root POM SCM URLs use deprecated and disabled git:// protocol

- **Severity:** Low
- **Category:** Build/POM Issue
- **Location:** [`pom.xml:69-73`](pom.xml#L69-L73) (`pom.xml`)
- **Description:** Both <connection> and <developerConnection> in root pom.xml use the unauthenticated git:// protocol (scm:git:git://github.com/permazen/permazen.git). GitHub permanently disabled git:// in March 2022, and git:// was never pushable for <developerConnection>. Any Maven SCM/release/wagon-scm operation using these URLs will fail to connect.
- **Suggested Fix:** Change <connection> to scm:git:https://github.com/permazen/permazen.git and <developerConnection> to scm:git:ssh://git@github.com/permazen/permazen.git (or https://).

#### 2. [Low] Release profile central omits java.version.upper.bound override referenced by enforcer rule and comment

- **Severity:** Low
- **Category:** Build/POM Issue
- **Location:** [`pom.xml:84-85, 299-301, 639-674`](pom.xml#L84-L85) (`pom.xml`)
- **Description:** Root pom.xml line 85 defines <java.version.upper.bound/><!-- Overridden by "sign" profile (see below) --> for maven-enforcer-plugin's requireJavaVersion rule [${java.version},${java.version.upper.bound}] (line 300). However, there is no "sign" profile—it was replaced by the "central" profile (lines 639-674), which does not set java.version.upper.bound. As a result, java.version.upper.bound remains empty (making the range [17,]) and mvn -P central deploy no longer enforces an upper Java version bound.
- **Suggested Fix:** Restore <properties><java.version.upper.bound>${java.version}.99999</java.version.upper.bound></properties> in the central profile and update the comment on line 85 (or remove java.version.upper.bound if upper-bound enforcement is no longer desired).

#### 3. [Info] Stale Maven site index.apt with dead RawGit URL and removed/renamed modules

- **Severity:** Info
- **Category:** Build/POM Issue
- **Location:** [`index.apt:84, 96-117`](src/site/apt/index.apt#L84) (`src/site/apt/index.apt`)
- **Description:** src/site/apt/index.apt contains dead links and stale module listings: line 84 links to https://cdn.rawgit.com/permazen/permazen/master/permazen-language-driven.pdf (RawGit shut down in 2019), lines 96-117 list removed/renamed modules (permazen-coreapi instead of permazen-core, removed permazen-parse) and inactive modules (permazen-vaadin, permazen-guiapp), omit active modules (permazen-encoding, permazen-jsck, permazen-util, permazen-ant, permazen-maven-plugin, permazen-test), and contain a malformed duplicate table separator on lines 100-101.
- **Suggested Fix:** Replace the dead RawGit PDF URL with a valid GitHub URL and update the artifact table to reflect active Permazen 5.3.0 modules.

---

## Active Maven Sub-Modules

### permazen-ant

_3 finding(s): 2 High, 1 Low_

#### 1. [High] SchemaGeneratorTask breaks when scanning multiple packages or when classes/packages has leading whitespace

- **Severity:** High
- **Category:** Logic Bug / Classpath Scanning
- **Location:** [`SchemaGeneratorTask.java:253-259, 348-368`](permazen-ant/src/main/java/io/permazen/ant/SchemaGeneratorTask.java#L253-L259) (`permazen-ant/src/main/java/io/permazen/ant/SchemaGeneratorTask.java`)
- **Description:** SchemaGeneratorTask splits the packages attribute into this.packages (line 258), then joins all package names back into a single space-separated String (lines 351-357) and passes that single string to new PermazenClassScanner().scanForClasses(packageNames) (line 361). AnnotatedClassScanner.scanForClasses(String...) does NOT split on whitespace; it passes each argument directly to Spring's findCandidateComponents(), resulting in a bogus resource path like "classpath*:com/foo com/bar/**/*.class" that matches zero classes whenever more than one package is configured. Additionally, setClasses() (line 254) and setPackages() (line 258) call split("[\\s,]+") without trimming first; any leading whitespace or comma (e.g., multiline XML attributes) produces a leading empty string "", causing Class.forName("") to fail with ClassNotFoundException for classes or injecting an empty package name for packages.
- **Suggested Fix:** Pass this.packages.toArray(new String[0]) to scanForClasses(...) instead of the joined string, and trim/skip empty tokens in setClasses() and setPackages().

#### 2. [High] SchemaGeneratorTask <oldschemas> conflict check never checks against the current schema because Permazen.initialize() is never called

- **Severity:** High
- **Category:** Logic Bug / Schema Verification
- **Location:** [`SchemaGeneratorTask.java:407-420, 458-480`](permazen-ant/src/main/java/io/permazen/ant/SchemaGeneratorTask.java#L407-L420) (`permazen-ant/src/main/java/io/permazen/ant/SchemaGeneratorTask.java`)
- **Description:** SchemaGeneratorTask builds a Permazen instance with default initializeOnCreation=false and calls config.newPermazen().getSchemaModel(false) (line 416). Because Permazen.getSchemaModel(false) does NOT call initialize(), the generated schema is never registered in the in-memory Database db (db remains completely empty). Consequently, when lines 458-480 check <oldschemas> files for conflicts against db, the current schema is not present in db at all, so conflicts between the current schema and old schemas are NEVER detected. Furthermore, line 473 calls db.createTransaction(txConfig).commit() instead of .rollback() (unlike SchemaUtilityImpl.java:221), so each old schema is permanently committed into db and checked against previously committed old schemas instead of independently against the current schema.
- **Suggested Fix:** Initialize the Permazen instance (via pdb.initialize() or PermazenConfig.Builder.initializeOnCreation(true)) so the current schema is registered in db and fully validated, and call .rollback() instead of .commit() on each old-schema verification transaction at line 473.

#### 3. [Low] SchemaGeneratorTask setter setEncodingRegistryClass does not match documented attribute name encodingRegistry

- **Severity:** Low
- **Category:** Configuration / API Mismatch
- **Location:** [`SchemaGeneratorTask.java:176, 294-296`](permazen-ant/src/main/java/io/permazen/ant/SchemaGeneratorTask.java#L176) (`permazen-ant/src/main/java/io/permazen/ant/SchemaGeneratorTask.java`)
- **Description:** SchemaGeneratorTask's supported-attributes table documents the custom EncodingRegistry attribute as "encodingRegistry" (line 176), but the Ant setter method is named setEncodingRegistryClass(String) (line 294), which Ant binds to the attribute "encodingRegistryClass". Any Ant build script following the documentation fails with an unsupported attribute error.
- **Suggested Fix:** Either rename/alias the setter to setEncodingRegistry (keeping setEncodingRegistryClass if backwards compatibility is needed) or update the documented attribute name to encodingRegistryClass.

### permazen-cli

_19 finding(s): 7 High, 9 Medium, 3 Low_

#### 1. [High] Session.performSessionAction() fails to associate newly opened PermazenTransaction with current thread

- **Severity:** High
- **Category:** Transaction / API Contract Bug
- **Location:** [`Session.java:645-657`](permazen-cli/src/main/java/io/permazen/cli/Session.java#L645-L657) (`permazen-cli/src/main/java/io/permazen/cli/Session.java`)
- **Description:** In `Session.performSessionAction(Action)`, when a transaction is already open (`info != null`, line 608), `info.runWithTx(this, action)` is used to bind `PermazenTransaction.setCurrent(this.ptx)` for the duration of the action. When no transaction is open (`info == null`, lines 645-657), `openTransaction(...)` creates a transaction (without calling `PermazenTransaction.setCurrent`) and `action.run(this)` is invoked directly instead of `info.runWithTx(this, action)`. This violates `performSessionAction`'s Javadoc contract ("associated with the current thread while action executes") and causes `PermazenTransaction.getCurrent()` in `PERMAZEN` mode actions to throw `IllegalStateException` (or read an unrelated transaction).
- **Suggested Fix:** Capture the `TxInfo` returned by `this.openTransaction(...)` and execute `info.runWithTx(this, action)` instead of `action.run(this)`.

#### 2. [High] Session.openBranchedTransaction() never calls open() on BranchedKVTransaction in KEY_VALUE and CORE_API modes

- **Severity:** High
- **Category:** Transaction Lifecycle Bug
- **Location:** [`Session.java:708-714`](permazen-cli/src/main/java/io/permazen/cli/Session.java#L708-L714) (`permazen-cli/src/main/java/io/permazen/cli/Session.java`)
- **Description:** In `Session.openBranchedTransaction(SessionMode, Map<String, ?>, Map<String, ?>)`, the `KEY_VALUE` and `CORE_API` suppliers construct `new BranchedKVTransaction(this.kvdb, openOptions, syncOptions)` without calling `open()`. `BranchedKVTransaction` starts in `State.INITIAL` and requires `open()` before any operation; otherwise `checkState(State.OPEN)` throws `IllegalStateException` (immediately during `db.createTransaction(...)` in `CORE_API` mode, or on the first KV operation / `setReadOnly` / `commit` in `KEY_VALUE` mode). Only `PERMAZEN` mode works because `Permazen.createBranchedTransaction` invokes `kvt.open()`.
- **Suggested Fix:** Call `kvt.open()` (and roll back `kvt` if `db.createTransaction` fails) in the `KEY_VALUE` and `CORE_API` creators, matching `Permazen.createBranchedTransaction`.

#### 3. [High] NullPointerException when parsing `limit:int?` in KVGetCommand (and `verbose:boolean` in SetVerboseCommand) in KEY_VALUE mode

- **Severity:** High
- **Category:** Null handling bug
- **Location:** [`KVGetCommand.java:26,53-55`](permazen-cli/src/main/java/io/permazen/cli/cmd/KVGetCommand.java#L26) (`permazen-cli/src/main/java/io/permazen/cli/cmd/KVGetCommand.java`)
- **Description:** KVGetCommand explicitly supports SessionMode.KEY_VALUE (`getSessionModes()` returns `EnumSet.allOf(SessionMode.class)`), and declares `limit:int?`. `AbstractKVCommand.getParser("int")` delegates to `AbstractCommand.getParser("int")`, which returns `EncodingParser.getEncodingParser("int")`. When a Session is created in KEY_VALUE mode (`new Session(consoleSession, kvdb)`), `session.getDatabase()` is null (`Session.java:154,219-221`), so `EncodingParser.parse()` (`EncodingParser.java:48-49`) dereferences `session.getDatabase().getEncodingRegistry()` and throws a NullPointerException whenever `limit` is provided in KEY_VALUE mode. The same NPE occurs for `SetVerboseCommand` (`verbose:boolean`, which also omits `SessionMode.KEY_VALUE` from `getSessionModes()`).
- **Suggested Fix:** Fall back to `DefaultEncodingRegistry` (or handle built-in types) in `EncodingParser.parse()` / `AbstractCommand.getParser()` when `session.getDatabase()` is null, and override `getSessionModes()` in `SetVerboseCommand` to return `EnumSet.allOf(SessionMode.class)`.

#### 4. [High] Inverted --plain flag in SaveCommand

- **Severity:** High
- **Category:** Logic bug
- **Location:** [`SaveCommand.java:55,108`](permazen-cli/src/main/java/io/permazen/cli/cmd/SaveCommand.java#L55) (`permazen-cli/src/main/java/io/permazen/cli/cmd/SaveCommand.java`)
- **Description:** In SaveCommand.getAction(), the --plain flag is negated (`final boolean plain = !params.containsKey("plain");`) and then negated a second time in SaveAction.run() (`.elementsAsNames(!this.plain)`). Because `elementsAsNames(true)` produces the custom element-name format and `elementsAsNames(false)` produces the plain `<object>/<field>` format (XMLObjectSerializer.java:784,1078,1164), omitting `--plain` writes plain XML while passing `--plain` writes custom XML, the exact opposite of what getHelpDetail() documents.
- **Suggested Fix:** Change line 55 to `final boolean plain = params.containsKey("plain");` so omitting `--plain` sets `elementsAsNames(true)` (custom format) and passing `--plain` sets `elementsAsNames(false)` (plain format).

#### 5. [High] PermazenJShellShellSession commit()/rollback()/branch() leave stale PermazenTransaction bound to current thread

- **Severity:** High
- **Category:** Transaction / Thread-Local Bug
- **Location:** [`PermazenJShellShellSession.java:146-220`](permazen-cli/src/main/java/io/permazen/cli/jshell/PermazenJShellShellSession.java#L146-L220) (`permazen-cli/src/main/java/io/permazen/cli/jshell/PermazenJShellShellSession.java`)
- **Description:** `commit()`, `rollback()`, and `branch(Map<String, ?>, Map<String, ?>)` close the old transaction and open a new transaction on `this.session`, but never update the thread-local `PermazenTransaction.setCurrent(...)` to point to the newly opened transaction. Any remaining code in the same JShell snippet (and expression return value formatting in `LocalContextExecutionControl.valueStringWithContext`) calling `PermazenTransaction.getCurrent()` continues to observe the closed previous transaction.
- **Suggested Fix:** Update `PermazenTransaction.setCurrent(...)` (e.g. via a helper that sets current tx when `txInfo.getMode().hasPermazen()`, or clears it otherwise) immediately after opening the new transaction in `commit()`, `rollback()`, and `branch()`.

#### 6. [High] PermazenJShellShellSession.leaveTransaction() crashes with IllegalStateException and masks errors when commit/branch fails

- **Severity:** High
- **Category:** Exception Handling / Thread-Local Leak
- **Location:** [`PermazenJShellShellSession.java:251-280`](permazen-cli/src/main/java/io/permazen/cli/jshell/PermazenJShellShellSession.java#L251-L280) (`permazen-cli/src/main/java/io/permazen/cli/jshell/PermazenJShellShellSession.java`)
- **Description:** In `leaveTransaction(boolean)`, `disassociateTransactionFromCurrentThread()` is invoked before checking `if (!this.session.hasTransaction())`. `disassociateTransactionFromCurrentThread()` calls `Optional.of(this.session).map(Session::getTxInfo)`, which throws `IllegalStateException` whenever `this.session.txInfo` is null (e.g. when `commit()` or `branch()` threw an exception after `Session.closeTransaction` cleared `txInfo` in its `finally` block). As a result, `leaveContext` throws `IllegalStateException` from `finally`, masking the original commit/branch exception and skipping both `PermazenTransaction.setCurrent(null)` and restoring `Thread.currentThread().setContextClassLoader(this.previousContextLoader)`.
- **Suggested Fix:** Check `this.session.hasTransaction()` (or guard against null/missing transaction) and unconditionally clear/restore `PermazenTransaction.setCurrent(...)` and `Thread.currentThread().setContextClassLoader(this.previousContextLoader)` in a `finally` block inside `disassociateTransactionFromCurrentThread()`.

#### 7. [High] TypeTokenParser.parse(String) parses a separate ParseContext and always rejects non-empty input

- **Severity:** High
- **Category:** Logic Bug
- **Location:** [`TypeTokenParser.java:55-62`](permazen-cli/src/main/java/io/permazen/cli/parse/util/TypeTokenParser.java#L55-L62) (`permazen-cli/src/main/java/io/permazen/cli/parse/util/TypeTokenParser.java`)
- **Description:** TypeTokenParser.parse(String) allocates `ctx = new ParseContext(string)` (line 56), but then calls `this.parse(new ParseContext(string))` (line 57) instead of `this.parse(ctx)`. Because `ctx` is never advanced, `ctx.skipWhitespace()` and `if (!ctx.isEOF())` fail with `IllegalArgumentException: string contains trailing garbage at index 0` for every non-empty, non-whitespace input.
- **Suggested Fix:** Pass `ctx` rather than `new ParseContext(string)` to `this.parse(ctx)` on line 57.

#### 8. [Medium] Session.performSessionAction() has a check-then-act race on txInfo despite @ThreadSafe contract

- **Severity:** Medium
- **Category:** Concurrency / Race Condition
- **Location:** [`Session.java:597-667`](permazen-cli/src/main/java/io/permazen/cli/Session.java#L597-L667) (`permazen-cli/src/main/java/io/permazen/cli/Session.java`)
- **Description:** `Session` is annotated `@ThreadSafe` and documented as thread-safe, yet `performSessionAction(Action)` reads `this.txInfo` under `synchronized (this)` (lines 599-601) and then releases the lock before running `info.runWithTx(...)` or `openTransaction(...)`/`action.run(...)`/`closeTransaction(...)`. Concurrent `performSessionAction` calls (or a concurrent `closeTransaction`) race on `this.txInfo`, causing spurious `"a transaction is already associated with this session"` failures or closing an active transaction while another thread is still executing inside it.
- **Suggested Fix:** Coordinate transaction ownership/lifecycle across `performSessionAction` and `closeTransaction` (or document single-threaded usage per session if locking across user actions is undesirable).

#### 9. [Medium] AbstractCommand.execute() does not enforce Command.getSessionModes()

- **Severity:** Medium
- **Category:** API contract / validation bug
- **Location:** [`AbstractCommand.java:112-114,124-141`](permazen-cli/src/main/java/io/permazen/cli/cmd/AbstractCommand.java#L112-L114) (`permazen-cli/src/main/java/io/permazen/cli/cmd/AbstractCommand.java`)
- **Description:** `AbstractCommand.execute()` never checks whether `this.getSessionModes().contains(session.getMode())` (nor do `SimpleCommandWrapper.execute()` or `Session.performSessionAction()`). Because `KVAction.getTransactionMode()` returns `SessionMode.KEY_VALUE` which compares `<=` `CORE_API` and `PERMAZEN` in `Session.performSessionAction()` (`Session.java:592`), destructive commands restricted to `KEY_VALUE` via `getSessionModes()` (`KVPutCommand`, `KVRemoveCommand`, `KVLoadCommand`) are permitted to execute in `CORE_API` and `PERMAZEN` modes and can corrupt the Permazen database.
- **Suggested Fix:** Verify `this.getSessionModes().contains(session.getMode())` in `AbstractCommand.execute()` before parsing/running the action and throw an `IllegalArgumentException` if the current session mode is unsupported.

#### 10. [Medium] DecodeKeyCommand fails to decode indexed null ReferenceField keys

- **Severity:** Medium
- **Category:** Null handling bug
- **Location:** [`DecodeKeyCommand.java:355-356,367-376`](permazen-cli/src/main/java/io/permazen/cli/cmd/DecodeKeyCommand.java#L355-L356) (`permazen-cli/src/main/java/io/permazen/cli/cmd/DecodeKeyCommand.java`)
- **Description:** In `DecodeKeyCommand.Decodes.add(String, SimpleField<T>, ByteData.Reader)`, `if (encoding instanceof ReferenceEncoding)` is checked before `else if (value == null)`. Because `ReferenceEncoding` extends `NullSafeEncoding<ObjId>` and supports null references (`0xff`, returning `null` from `read()`), decoding a simple or composite index key for an indexed reference field whose value is null passes `(ObjId)null` to `Decodes.add(String, ObjId)`, which calls `Preconditions.checkArgument(id != null, "null id")` (line 356). The resulting `IllegalArgumentException` is caught at line 284 and stops decoding, causing the null value byte and the rest of the key (such as the owning `ObjId`) to be dumped as "Trailing garbage".
- **Suggested Fix:** Check `if (value == null)` before `else if (encoding instanceof ReferenceEncoding)` in `Decodes.add(String, SimpleField<T>, ByteData.Reader)`.

#### 11. [Medium] KVGetCommand -range throws IllegalArgumentException on all-0xff prefix keys

- **Severity:** Medium
- **Category:** Broken edge case
- **Location:** [`KVGetCommand.java:84-85`](permazen-cli/src/main/java/io/permazen/cli/cmd/KVGetCommand.java#L84-L85) (`permazen-cli/src/main/java/io/permazen/cli/cmd/KVGetCommand.java`)
- **Description:** In `KVGetCommand.GetAction`, when `-range` is used with a prefix `key` and no `maxKey`, `this.maxKey` is computed as `!key.isEmpty() ? ByteUtil.getKeyAfterPrefix(key) : null`. If `key` consists solely of `0xff` bytes (e.g., `kvget -range ff`), `ByteUtil.getKeyAfterPrefix(key)` throws `IllegalArgumentException("prefix contains only 0xff bytes")` instead of using `null` (no upper bound).
- **Suggested Fix:** Use `KeyRange.forPrefix(key).getMax()` (or catch `IllegalArgumentException` from `ByteUtil.getKeyAfterPrefix(key)` and treat `maxKey` as `null`).

#### 12. [Medium] FileOutputStream leak on Windows error and swallowed close() IOException in KVSaveCommand

- **Severity:** Medium
- **Category:** Resource leak / error handling
- **Location:** [`KVSaveCommand.java:92-116`](permazen-cli/src/main/java/io/permazen/cli/cmd/KVSaveCommand.java#L92-L116) (`permazen-cli/src/main/java/io/permazen/cli/cmd/KVSaveCommand.java`)
- **Description:** In `KVSaveCommand.SaveAction.run()`: (1) when `isWindows()` is true, `updateOutput` is a plain `FileOutputStream`; if an exception occurs inside the `try` block (`success == false`), `finally` only handles `AtomicUpdateFileOutputStream.cancel()` and never closes `output`/`updateOutput`, leaking the open file descriptor. (2) When `success == true`, `output.close()` catches and ignores `IOException`, silently swallowing failures during `AtomicUpdateFileOutputStream.close()` (where the atomic rename of the temp file to `this.file` occurs) while still reporting `"Wrote ... key/value pairs"`.
- **Suggested Fix:** Do not swallow `IOException` on `output.close()` when `success == true`, and always close `output`/`updateOutput` in the failure path when `updateOutput` is not an `AtomicUpdateFileOutputStream`.

#### 13. [Medium] FileOutputStream leak on Windows error and swallowed close() IOException in SaveCommand

- **Severity:** Medium
- **Category:** Resource leak / error handling
- **Location:** [`SaveCommand.java:98-122`](permazen-cli/src/main/java/io/permazen/cli/cmd/SaveCommand.java#L98-L122) (`permazen-cli/src/main/java/io/permazen/cli/cmd/SaveCommand.java`)
- **Description:** In `SaveCommand.SaveAction.run()`: (1) when `isWindows()` is true, `updateOutput` is a plain `FileOutputStream` rather than `AtomicUpdateFileOutputStream`; if an exception occurs inside the `try` block (`success == false`), the `finally` block checks `else if (updateOutput instanceof AtomicUpdateFileOutputStream)` and never closes `output` or `updateOutput`, leaking the open file descriptor. (2) When `success == true`, `output.close()` catches and ignores `IOException`, silently swallowing flush errors on `BufferedOutputStream` or atomic rename failures in `AtomicUpdateFileOutputStream.close()` while still printing `"Wrote ... objects"`.
- **Suggested Fix:** Do not swallow `IOException` on `output.close()` when `success == true`, and always close `output`/`updateOutput` in the failure path when `updateOutput` is not an `AtomicUpdateFileOutputStream`.

#### 14. [Medium] PermazenCliConfig.startupDatabase() rejects --schema-file in CORE_API mode and leaks started KVDatabase on error

- **Severity:** Medium
- **Category:** CLI Option / Resource Leak Bug
- **Location:** [`PermazenCliConfig.java:122-149`](permazen-cli/src/main/java/io/permazen/cli/config/PermazenCliConfig.java#L122-L149) (`permazen-cli/src/main/java/io/permazen/cli/config/PermazenCliConfig.java`)
- **Description:** `PermazenCliConfig.startupDatabase(OptionSet)` starts the underlying `KVDatabase` via `super.startupDatabase(options)` (line 124) and then unconditionally checks `explicitSchemaModel.getSchemaId().equals(permazenSchemaModel.getSchemaId())` (line 138) even when `this.sessionMode != SessionMode.PERMAZEN` and `this.modelClasses.isEmpty()`. Passing `--session-mode CORE_API --schema-file <file>` without Java model classes therefore fails with a conflict against an empty `permazenSchemaModel`, and throwing `IllegalArgumentException` at line 141 leaves the already-started `KVDatabase` running without calling `shutdownDatabase()`.
- **Suggested Fix:** Only enforce consistency with `permazenSchemaModel` when `this.sessionMode == SessionMode.PERMAZEN` or `!this.modelClasses.isEmpty()`, and clean up via `shutdownDatabase()` if `startupDatabase()` fails after `super.startupDatabase(options)`.

#### 15. [Medium] BasicCliMain.run() drops interrupted message, leaks database/terminal shutdown, and removes jshell on null hook

- **Severity:** Medium
- **Category:** CLI / Resource Leak / Logic Bug
- **Location:** [`BasicCliMain.java:68-126`](permazen-cli/src/main/java/io/permazen/cli/main/BasicCliMain.java#L68-L126) (`permazen-cli/src/main/java/io/permazen/cli/main/BasicCliMain.java`)
- **Description:** In `BasicCliMain.run(String[])`: (1) line 123 calls `String.format("%s: ", this.getErrorPrefix(), "interrupted")`, omitting the second `%s` format specifier so `"interrupted"` is silently dropped; (2) `config.startup(...)` starts the database and `TerminalBuilder.builder()...build()` opens a `Terminal`, but neither `config.shutdownDatabase()` nor `terminal.close()` is ever called in a `finally` block on normal exit or error paths; (3) line 85 uses `bundle.computeIfPresent("jshell", (name, value) -> this.buildJShellCommand())`, which removes the `"jshell"` command instead of preserving the default if a subclass overrides `buildJShellCommand()` to return `null` as documented at line 151.
- **Suggested Fix:** Fix the format string on line 123 to `"%s: %s"`, close `terminal` and call `config.shutdownDatabase()` in `finally` blocks, and only replace `"jshell"` in `commandBundles` when `this.buildJShellCommand()` returns non-null.

#### 16. [Medium] TypeTokenParser.parse(ParseContext) includes trailing whitespace in class name

- **Severity:** Medium
- **Category:** Logic Bug
- **Location:** [`TypeTokenParser.java:73-83`](permazen-cli/src/main/java/io/permazen/cli/parse/util/TypeTokenParser.java#L73-L83) (`permazen-cli/src/main/java/io/permazen/cli/parse/util/TypeTokenParser.java`)
- **Description:** TypeTokenParser.parse(ParseContext) uses `ctx.matchPrefix("[^,<>]+")` (line 75), which consumes trailing whitespace (e.g. before `<`, `,`, `>`, or end-of-string). It then passes the whitespace-padded `className` to `this.loader.loadClass(className)` (line 77), causing `ClassNotFoundException` and rendering the subsequent `ctx.skipWhitespace()` calls (lines 79, 82) ineffective.
- **Suggested Fix:** Match `"[^\\s,<>]+"` instead of `"[^,<>]+"` in `ctx.matchPrefix(...)` on line 75 so trailing whitespace is left for `ctx.skipWhitespace()`.

#### 17. [Low] PermazenShellSession and PermazenExecSession/PermazenExec ignore Session supplied by PermazenShellRequest/PermazenExecRequest

- **Severity:** Low
- **Category:** API Contract Bug
- **Location:** [`PermazenShellSession.java:28-31`](permazen-cli/src/main/java/io/permazen/cli/PermazenShellSession.java#L28-L31) (`permazen-cli/src/main/java/io/permazen/cli/PermazenShellSession.java`)
- **Description:** `PermazenShellRequest` and `PermazenExecRequest` exist to supply a pre-existing `Session` via `HasPermazenSession.getPermazenSession()`, but `PermazenShellSession` (line 30) and `PermazenExecSession` (line 26) leave extraction commented out (`// Maybe: ...`), and `PermazenExec.newExecSession(ExecRequest, FoundCommand)` (lines 71-76) unconditionally overwrites `execSession.setPermazenSession(this.createSession(execSession))`. Requests carrying an existing `Session` are therefore silently ignored and replaced with a new `Session`.
- **Suggested Fix:** If `request instanceof HasPermazenSession`, initialize `this.session` from `((HasPermazenSession)request).getPermazenSession()` in `PermazenShellSession`/`PermazenExecSession` and only call `createSession(...)` in `PermazenExec.newExecSession` when `execSession.getPermazenSession() == null`.

#### 18. [Low] KVGetCommand.dumpRange() reads one extra KVPair past limit

- **Severity:** Low
- **Category:** Off-by-one error
- **Location:** [`KVGetCommand.java:140-143`](permazen-cli/src/main/java/io/permazen/cli/cmd/KVGetCommand.java#L140-L143) (`permazen-cli/src/main/java/io/permazen/cli/cmd/KVGetCommand.java`)
- **Description:** In `KVGetCommand.dumpRange()`, the loop condition checks `while (iter.hasNext())` and calls `iter.next()` before checking `if (count >= limit) break;`. This reads one extra `KVPair` past `limit` from the underlying KV iterator (including reading 1 pair when `limit == 0`).
- **Suggested Fix:** Change the loop condition to `while (count < limit && iter.hasNext())` and remove the `if (count >= limit) break;` check after `iter.next()`.

#### 19. [Low] LoadCommand -R fails with ReferencedObjectException when DeleteAction.EXCEPTION references exist

- **Severity:** Low
- **Category:** Broken edge case
- **Location:** [`LoadCommand.java:76-83`](permazen-cli/src/main/java/io/permazen/cli/cmd/LoadCommand.java#L76-L83) (`permazen-cli/src/main/java/io/permazen/cli/cmd/LoadCommand.java`)
- **Description:** In `LoadCommand.LoadAction.run()`, the `-R` (`--reset`) option deletes existing objects by iterating `tx.getAll()` and calling `tx.delete(id)` in `ObjId` order. If any object with a higher `ObjId` references an object with a lower `ObjId` through a `ReferenceField` configured with `DeleteAction.EXCEPTION` (or if a cycle of such references exists), `tx.delete(id)` throws `ReferencedObjectException` and aborts the database wipe.
- **Suggested Fix:** Clear reference fields or retry/handle `ReferencedObjectException` when wiping all objects under `-R` (or remove objects in dependency-safe passes).

### permazen-cliapp

_1 finding(s): 1 Low_

#### 1. [Low] maven-shade-plugin drops Automatic-Module-Name and implementation manifest entries from permazen-cliapp JAR

- **Severity:** Low
- **Category:** Build/POM Issue
- **Location:** [`pom.xml:23,178-183,215`](permazen-cliapp/pom.xml#L23) (`permazen-cliapp/pom.xml`)
- **Description:** permazen-cliapp/pom.xml defines <automatic.module.name>io.permazen.cliapp</automatic.module.name> (line 23), but its maven-shade-plugin configuration excludes META-INF/MANIFEST.MF for <artifact>*:*</artifact> (line 215) before ManifestResourceTransformer runs (lines 178-183), and ManifestResourceTransformer only sets Main-Class and Multi-Release. Consequently, Automatic-Module-Name: io.permazen.cliapp and default Implementation-* manifest entries from maven-jar-plugin are dropped from the shaded JAR.
- **Suggested Fix:** Add <Automatic-Module-Name>${automatic.module.name}</Automatic-Module-Name> (and any needed Implementation-* entries) to ManifestResourceTransformer's <manifestEntries>.

### permazen-core

_54 finding(s): 9 Critical, 15 High, 20 Medium, 10 Low_

#### 1. [Critical] Layout.deleteObjectData() deletes all database metadata instead of the object schema index

- **Severity:** Critical
- **Category:** Logic Bug
- **Location:** [`Layout.java:276-290`](permazen-core/src/main/java/io/permazen/core/Layout.java#L276-L290) (`permazen-core/src/main/java/io/permazen/core/Layout.java`)
- **Description:** Layout.deleteObjectData(KVStore) is documented to delete all object and index data (including the object schema index) while preserving database meta-data. After removing keys outside metaDataRange (lines 284-285), lines 288-289 execute `kv.removeRange(metaDataRange.getMin(), schemaIndexRange.getMin())` and `kv.removeRange(schemaIndexRange.getMax(), metaDataRange.getMax())` — copy-pasted from Layout.copyMetaData() (lines 310-311). This removes the exact complement of schemaIndexRange inside metaDataRange: it destroys the format version key (0x00 0x00), schema table (0x00 0x01), storage ID table (0x00 0x02), and all user meta-data (0x00 0xff), while leaving the entire object schema index (0x00 0x80) untouched. Because DetachedTransaction.reset() calls Layout.deleteObjectData(this.kvt) (DetachedTransaction.java:71), calling reset() wipes all schema/format/user metadata while leaving stale ObjIds in the schema index, corrupting the store and causing subsequent opens to fail with InconsistentDatabaseException.
- **Suggested Fix:** Replace lines 288-289 with `kv.removeRange(schemaIndexRange.getMin(), schemaIndexRange.getMax());` so only the object schema index within metaDataRange is deleted.

#### 2. [Critical] MapField.copy() and SetField.copy() silently wipe out field contents when copying an object to itself with a non-empty objectIdMap

- **Severity:** Critical
- **Category:** Logic Bug
- **Location:** [`MapField.java:202-245`](permazen-core/src/main/java/io/permazen/core/MapField.java#L202-L245) (`permazen-core/src/main/java/io/permazen/core/MapField.java`)
- **Description:** Transaction.copy() supports copying within the same transaction (`dest == this`) with a non-empty `objectIdMap` (for example, remapping referenced objects `B -> B2` while keeping `source` at its own ObjId, so `srcId.equals(dstId)` and `srcTx == dstTx`). Because `objectIdMap != null`, Transaction.doCopyFields() (line 1372) takes the field-by-field copy path and calls `field.copy(srcId, dstId, srcTx, dstTx, objectIdMap)`. In MapField.copy() (lines 202-203, 238-244) and identically in SetField.copy() (lines 116, 150-152), whenever `objectIdMap` is non-empty and the map key/value or set element is a ReferenceField, the `else` branch calls `dst.clear()` BEFORE iterating `si` (`src.entrySet().iterator()` / `src.iterator()`). When `srcTx == dstTx && srcId.equals(dstId)`, `src` and `dst` alias the exact same KV key range in the same transaction, so `dst.clear()` deletes all entries from `tx.kvt` before `si` reads them, silently losing all (or all but one prefetched) entries in the map or set—even if `objectIdMap` does not remap any of the referenced objects stored in that field.
- **Suggested Fix:** In both MapField.copy() (lines 238-244) and SetField.copy() (lines 150-152), collect the remapped entries/elements from `si` into a temporary in-memory list before calling `dst.clear()` (at least when `srcTx == dstTx && srcId.equals(dstId)`), then insert the collected entries into `dst`.

#### 3. [Critical] Schema.initialize() keys deleteActionKeyRanges by ReferenceField identity, disabling ObjType filtering for DeleteAction and causing wrong cascade deletes/exceptions

- **Severity:** Critical
- **Category:** Logic Bug
- **Location:** [`Schema.java:97-125`](permazen-core/src/main/java/io/permazen/core/Schema.java#L97-L125) (`permazen-core/src/main/java/io/permazen/core/Schema.java`)
- **Description:** In Schema.initialize(), allObjTypesKeyRangesMap and fieldKeyRanges use ReferenceField as the HashMap key. However, ReferenceField (and its superclasses SimpleField, Field, and SchemaItem) does not override equals() or hashCode(), and each ObjType creates its own distinct ReferenceField instances. As a result, allObjTypesKeyRangesMap never merges KeyRanges across different ObjTypes that share the same field storage ID: every ReferenceField maps to a single-ObjType KeyRanges, and fieldKeyRanges maps that same ReferenceField to the exact same single-ObjType KeyRanges. Consequently, line 119 (`entry.getValue().equals(allObjTypesKeyRangesMap.get(entry.getKey()))`) is unconditionally true for every entry, and line 120 sets EVERY entry's KeyRanges value to null. During Transaction.delete(), Transaction.findReferrers() (lines 3470-3503) therefore always sees keyRanges == null and never filters referrers by ObjType. Whenever two ObjTypes in the same schema have a reference field with the same name (hence the same SchemaId and storageId) configured with different DeleteActions (e.g., TypeA.ref = NULLIFY/IGNORE and TypeB.ref = DELETE/EXCEPTION), deleting an object referenced solely by TypeA erroneously applies TypeB's DeleteAction to TypeA, causing unintended cascade-deletion of TypeA objects (silent data loss) or spurious ReferencedObjectExceptions. Additionally, in Transaction.findReferrers() line 3502, when multipleSchemas is false, `result.put(fieldStorageId, referrers)` would overwrite earlier ObjTypes' referrer sets if multiple ObjTypes in the same schema share fieldStorageId and keyRanges were non-null.
- **Suggested Fix:** Key allObjTypesKeyRangesMap by field.storageId (Integer) rather than ReferenceField identity, and aggregate KeyRanges in deleteActionKeyRanges by fieldStorageId (or keep per-ObjType entries only when unioning referrers per fieldStorageId in Transaction.findReferrers() and comparing against allObjTypesKeyRangesMap.get(field.storageId)). Also ensure target-type filtering in Transaction.findReferrers() accounts for unioned objectTypes across all ObjTypes sharing that storageId and DeleteAction.

#### 4. [Critical] Transaction.migrateSchema() permanently corrupts composite indexes when narrowing a ReferenceField's allowed types resets the field

- **Severity:** Critical
- **Category:** Transaction/MVCC Bug
- **Location:** [`Transaction.java:1645-1845`](permazen-core/src/main/java/io/permazen/core/Transaction.java#L1645-L1845) (`permazen-core/src/main/java/io/permazen/core/Transaction.java`)
- **Description:** ReferenceSchemaField.writeSchemaIdHashData(..., false) excludes objectTypes, so narrowing a ReferenceField's allowed objectTypes in a new schema does not change the SchemaId of either the ReferenceField or any CompositeIndex containing it. In Transaction.migrateSchema(): (1) lines 1645-1649 only remove old composite index entries if `newIndex == null || !newIndex.getSchemaId().equals(oldIndex.getSchemaId())`, so the existing composite index entry `(idx, oldRef, ..., id)` is NOT removed; (2) lines 1712-1755 detect that the field currently references a newly disallowed type, mark the field incompatible (`entry.setValue(null)` / `newFieldsToReset.add(newField)`), clear the field key, and update only its simple index without updating any composite indexes; (3) lines 1841-1845 only add new composite index entries if `oldIndex == null || !oldIndex.getSchemaId().equals(newIndex.getSchemaId())`, so the new entry `(idx, null, ..., id)` is NOT added. This leaves every composite index containing the reset reference field permanently corrupted with a stale entry pointing to the old reference value and missing the null entry; subsequent updates or deletion of the object fail to remove the stale entry, leaving orphaned zombie entries forever.
- **Suggested Fix:** Determine whether any ReferenceField will be reset due to removed allowed types BEFORE removing/re-adding composite index entries (or track reset ReferenceFields and remove their old composite index entries before resetting the field values and add their updated composite index entries afterward).

#### 5. [Critical] Transaction.migrateSchema() permanently corrupts MapKeyIndex when key becomes indexed while value reference types narrow

- **Severity:** Critical
- **Category:** Transaction/MVCC Bug
- **Location:** [`Transaction.java:1767-1787`](permazen-core/src/main/java/io/permazen/core/Transaction.java#L1767-L1787) (`permazen-core/src/main/java/io/permazen/core/Transaction.java`)
- **Description:** Neither SimpleSchemaField.indexed nor ReferenceSchemaField.objectTypes is included in a MapField's SchemaId, so when a schema migration simultaneously changes a MapField's key sub-field from unindexed to indexed AND narrows its ReferenceField value sub-field's allowed objectTypes, oldField and newField are treated as compatible (`reset == false`). In Transaction.migrateSchema() lines 1767-1787, the loop iterates sub-fields in order [keyField, valueField]: on i = 0 (keyField), line 1786 calls `newField.addIndexEntries(this, id, newKeyField)`, creating MapKeyIndex entries for ALL existing map entries—including entries whose values reference newly disallowed object types. Then on i = 1 (valueField), line 1779 calls `oldField.unreferenceRemovedTypes(this, id, oldValueField, xtypes)`, which removes those disallowed entries through `oldField.getValueInternal(tx, id)` (a JSMap holding oldField). Because `oldField.keyField.indexed` is false, JSMap.doRemove() does NOT remove the newly added MapKeyIndex entries from i = 0, leaving orphaned zombie entries in the MapKeyIndex forever.
- **Suggested Fix:** Split the sub-field loop in migrateSchema()'s caseComplexField() into two sequential loops: first run `oldField.unreferenceRemovedTypes(...)` for all ReferenceField sub-fields (while KV indexes still match oldField's indexed flags), and only then add/remove sub-field index entries in a second pass.

#### 6. [Critical] XXE vulnerability in XMLObjectSerializer.read(InputStream, boolean) via unhardened XMLInputFactory

- **Severity:** Critical
- **Category:** Security
- **Location:** [`XMLObjectSerializer.java:389-397`](permazen-core/src/main/java/io/permazen/core/util/XMLObjectSerializer.java#L389-L397) (`permazen-core/src/main/java/io/permazen/core/util/XMLObjectSerializer.java`)
- **Description:** XMLObjectSerializer.read(InputStream, boolean) calls XMLInputFactory.newFactory().createXMLStreamReader(input) without disabling DTD processing (XMLInputFactory.SUPPORT_DTD) or external entity resolution (XMLInputFactory.IS_SUPPORTING_EXTERNAL_ENTITIES). Parsing untrusted XML input allows XML External Entity (XXE) injection (arbitrary local file disclosure, SSRF) and DTD entity expansion (Billion Laughs DoS). Additionally, the created XMLStreamReader is not closed after reading.
- **Suggested Fix:** Configure the XMLInputFactory with factory.setProperty(XMLInputFactory.SUPPORT_DTD, false) and factory.setProperty(XMLInputFactory.IS_SUPPORTING_EXTERNAL_ENTITIES, false), and close the XMLStreamReader in a finally block.

#### 7. [Critical] XMLObjectSerializer.write() fails to emit generated:TYPE: IDs for ReferenceField values when includeStorageIds is false (default)

- **Severity:** Critical
- **Category:** Logic Bug
- **Location:** [`XMLObjectSerializer.java:815-829,878-901,1003-1006,1130`](permazen-core/src/main/java/io/permazen/core/util/XMLObjectSerializer.java#L815-L829) (`permazen-core/src/main/java/io/permazen/core/util/XMLObjectSerializer.java`)
- **Description:** XMLObjectSerializer.OutputOptions defaults includeStorageIds to false (line 1130), meaning write(OutputStream) and write(Writer) produce portable XML without storage IDs by default. While writeOpenTag() (lines 1003-1006) properly rewrites object id attributes as "generated:<TypeName>:<ObjId>" when !options.isIncludeStorageIds(), writeSimpleFieldText() (lines 891-901) — used for simple fields (line 824), collection elements (line 845 -> 882), and map keys/values (lines 851-852 -> 882) — does not take OutputOptions and never checks whether field is a ReferenceField. It always outputs raw hex ObjId values via encoding.toString(...). Consequently, exporting any database containing non-null reference fields with default options produces XML where object definitions use generated IDs (creating new random ObjIds on import) while reference field values still contain old raw hex ObjIds. Re-importing the XML via read() immediately fails with DeletedObjectException ("unresolved reference(s) remain") on an empty database, or silently links newly imported objects to wrong pre-existing objects during a merge into a database where those raw IDs exist.
- **Suggested Fix:** Pass OutputOptions into writeSimpleTag() and writeSimpleFieldText(). When !options.isIncludeStorageIds() && field instanceof ReferenceField, format the non-null ObjId value as String.format("%s:%s:%s", GENERATED_PREFIX, this.tx.getSchemaBundle().getObjectTypeName(refId.getStorageId()), refId) before applying truncation/writing characters.

#### 8. [Critical] XXE vulnerability in SchemaModel.fromXML(InputStream) via unhardened XMLInputFactory

- **Severity:** Critical
- **Category:** Security
- **Location:** [`SchemaModel.java:209-221`](permazen-core/src/main/java/io/permazen/schema/SchemaModel.java#L209-L221) (`permazen-core/src/main/java/io/permazen/schema/SchemaModel.java`)
- **Description:** SchemaModel.fromXML(InputStream) calls XMLInputFactory.newInstance().createXMLStreamReader(input) without disabling DTD processing (XMLInputFactory.SUPPORT_DTD) or external entity resolution (XMLInputFactory.IS_SUPPORTING_EXTERNAL_ENTITIES). Parsing untrusted schema XML allows XML External Entity (XXE) injection (arbitrary local file disclosure, SSRF) and DTD entity expansion DoS. Additionally, the created XMLStreamReader is not closed.
- **Suggested Fix:** Configure the XMLInputFactory with factory.setProperty(XMLInputFactory.SUPPORT_DTD, false) and factory.setProperty(XMLInputFactory.IS_SUPPORTING_EXTERNAL_ENTITIES, false), and close the XMLStreamReader in a finally block.

#### 9. [Critical] SchemaObjectType.schemaEpoch is omitted from XML serialization/deserialization, corrupting database schema metadata on reload

- **Severity:** Critical
- **Category:** Logic Bug
- **Location:** [`SchemaObjectType.java:42-81,179-238,280-281`](permazen-core/src/main/java/io/permazen/schema/SchemaObjectType.java#L42-L81) (`permazen-core/src/main/java/io/permazen/schema/SchemaObjectType.java`)
- **Description:** SchemaObjectType defines a schemaEpoch property (populated from @PermazenType(schemaEpoch = ...) in PermazenClass.java:521) and includes non-zero schemaEpoch values in writeSchemaIdHashData() (lines 280-281), differencesFrom() (lines 292-293), equals() (line 382), and hashCode() (line 390). However, SchemaObjectType never overrides readAttributes() or writeAttributes(), and XMLConstants has no attribute for schemaEpoch. Because Permazen persists schemas in the database KVStore via Layout.encodeSchema() -> SchemaModel.toXML() and reloads them via Layout.decodeSchema() -> SchemaModel.fromXML(), any non-zero schemaEpoch is silently dropped during serialization and always decoded back as 0. When a user bumps schemaEpoch on an existing database (the documented purpose of PermazenType.schemaEpoch()), the new SchemaModel gets a new SchemaId and is written at a new schema index without schemaEpoch; when SchemaBundle decodes the schema table, both the old and new schema table entries decode with schemaEpoch == 0 to the exact same SchemaId, triggering InconsistentDatabaseException ("schema ... is recorded at multiple schema indexes") in SchemaBundle.java:154-162 and corrupting the database schema table. XML export/import via XMLObjectSerializer also breaks because <objects schema="..."> references the SchemaId computed with schemaEpoch != 0 while the re-read <Schema> gets a different SchemaId.
- **Suggested Fix:** Add SCHEMA_EPOCH_ATTRIBUTE = new QName("schemaEpoch") to XMLConstants, and override readAttributes() and writeAttributes() in SchemaObjectType to read/write schemaEpoch (writing the attribute whenever this.schemaEpoch != 0).

#### 10. [High] EncodingsFilter.seekLower() violates KeyFilter contract (returns empty ByteData instead of null, drops trailing bytes, and skips valid keys on tight filters)

- **Severity:** High
- **Category:** API Contract Violation
- **Location:** [`EncodingsFilter.java:202-267`](permazen-core/src/main/java/io/permazen/core/EncodingsFilter.java#L202-L267) (`permazen-core/src/main/java/io/permazen/core/EncodingsFilter.java`)
- **Description:** EncodingsFilter.seekLower(ByteData key) violates the KeyFilter.seekLower() contract in three ways: (1) When `this.prefix` is empty (as constructed by Index2View.asTuple2Index1View(), Index3View.asTuple*(), and Index4View.asTuple*() via `new EncodingsFilter(null, ...)`) and `i == 0` gets `next == null` from `filter.seekLower(fieldValue)` (line 252), it executes `break` and returns `writer.toByteData()` = `ByteData.empty()` instead of `null`. Per KeyFilter.seekLower(), `ByteData.empty()` denotes +infinity (greater than all keys) and must never be returned for a non-empty `key`; this trips `assert !next.isEmpty() || key.isEmpty()` in KeyFilterUtil.seek() and AbstractKVNavigableSet.seekLower(), and with assertions disabled causes KeyFilterUtil/AbstractKVNavigableSet to treat an empty lower range as +infinity. (2) When all fields decode and pass their filters, the loop terminates without appending unread trailing bytes from `reader`, returning `prefix | fields` instead of `key`. Because EncodingsFilter.contains() accepts keys with trailing bytes (seekHigher returns `key`), returning `prefix | fields` skips all contained keys `< key` that share the same field prefix and smaller trailing bytes; this also causes `next` in IndexKeyFilter.seekLower() to never exceed `suffixPrefix`, rendering IndexKeyFilter.seekLower()'s suffix KVPairIterator search completely dead. (3) Line 250 calls `filter.seekLower(fieldValue)` without first checking `filter.contains(fieldValue)`. If a custom KeyFilter (passed via public AbstractCoreIndex.filter()) implements a tight `seekLower()` returning `null` or `< fieldValue` when `fieldValue` is the minimum contained value, EncodingsFilter breaks early and skips valid keys having that `fieldValue` with smaller subsequent fields/suffixes.
- **Suggested Fix:** In EncodingsFilter.seekLower(): (1) when `decodeOK` is true and `filter != null`, if `(i < this.encodings.length - 1 || reader.remain() > 0)` and `filter.contains(fieldValue)`, write `fieldValue` and continue; otherwise call `next = filter.seekLower(fieldValue)`, returning `null` if `next == null && i == 0`, else breaking if `next == null` or writing `next` and breaking; (2) if the loop completes without breaking, return `key` (preserving trailing bytes); (3) never return `ByteData.empty()` for a non-empty `key` (return `null` if `writer.size() == 0`).

#### 11. [High] Index2View.asIndex1View() (and Index3View/Index4View prefix views) silently drop filters on truncated fields

- **Severity:** High
- **Category:** Logic Bug
- **Location:** [`Index2View.java:112-127`](permazen-core/src/main/java/io/permazen/core/Index2View.java#L112-L127) (`permazen-core/src/main/java/io/permazen/core/Index2View.java`)
- **Description:** Index2View.asIndex1View() (lines 112-127), Index3View.asIndex2View() (Index3View.java:162-183), and Index4View.asIndex3View() (Index4View.java:219-243) construct a prefix index view (`prefixMode = true`) by copying only the filters for the retained prefix fields and silently discarding all filters on the truncated trailing field(s) (including the target filter). Consequently: (1) Calling `coreIndex2.withTargetBounds(bounds).asIndex1()` (or `coreIndex3.withTargetBounds(...).asIndex2()/asIndex1()`, `coreIndex4.*.asIndex3()/asIndex2()/asIndex1()`) completely ignores the target/suffix bounds. (2) In the Permazen high-level API, `PermazenTransaction.queryCompositeIndex(SubType.class, "idx", V1.class, V2.class)` applies `SubType`'s ObjId KeyRanges as the target filter (filter index 2 via IndexQuery.applyFilters()); calling `.asIndex1()` drops that type filter and returns `(V1, V2)` pairs belonging to other object types sharing the composite index. Similarly, `queryMapValueIndex(T.class, "map", V.class, SubKey.class).asIndex1()` drops the `SubKey` filter on the map key.
- **Suggested Fix:** Retain truncated trailing encodings and their KeyFilters in AbstractIndexView (e.g., separating visible field count from total filtered field count) so that CoreIndex*.asSet()/asMap() pass the full encodings/filters array with the smaller `prefixLen` to IndexKeyFilter, filtering prefix entries by existence of matching suffix entries just as IndexMap already does. Apply the same fix to Index3View.asIndex2View() (lines 162-183) and Index4View.asIndex3View() (lines 219-243).

#### 12. [High] IndexKeyFilter.seekLower() crashes on prefixes ending in 0xff / short keys and reads suffixPrefix from key instead of next

- **Severity:** High
- **Category:** Logic Bug
- **Location:** [`IndexKeyFilter.java:144-175`](permazen-core/src/main/java/io/permazen/core/IndexKeyFilter.java#L144-L175) (`permazen-core/src/main/java/io/permazen/core/IndexKeyFilter.java`)
- **Description:** In IndexKeyFilter.seekLower(ByteData key) (lines 144-175), after obtaining `next = this.prefixFilter.seekLower(key)`, line 160 executes `final ByteData.Reader reader = key.newReader(this.prefix.size());` outside the `try` block and reads from `key` instead of `next` (contradicting the comment on line 159). This causes two bugs: (1) Reliable crash with `IllegalArgumentException: invalid offset` whenever `key.size() < this.prefix.size()`. This is triggered on normal filtered IndexMap queries (where `prefixLen < encodings.length`) whenever `this.prefix` ends in byte `0xff` (e.g., storage ID 503 = `[0xf9, 0xff]`, or any sub-index map from `CoreIndex2.asMapOfIndex1().get(v1).asMap()` where encoded `v1` ends in `0xff`, including `null` which encodes as `0xff` and 1 in 256 int/long/ObjId values): `KeyRange.forPrefix(prefix).getMax()` is shorter than `prefix`, and `AbstractKVNavigableSet.initialBounds()` passes it to `keyFilter.seekLower()`, immediately crashing `firstKey()`, `lastKey()`, `firstEntry()`, `lastEntry()`, `isEmpty()`, etc. It also crashes whenever `seekLower(ByteData.empty())` is called per the KeyFilter contract. (2) When `key.size() >= prefix.size()` and `prefixFilter.seekLower(key)` skipped downward so `next < suffixPrefix`, deriving `suffixPrefix` from `key` instead of `next` sets `KeyRange.forPrefix(suffixPrefix)` above `next`, causing the suffix KVPairIterator to find nothing and line 173 to return `suffixPrefix` (> `next`), discarding the prefix skip.
- **Suggested Fix:** After checking `if (next == null) return null;` and `if (this.prefixLen == this.encodings.length) return next;`, check `if (!next.startsWith(this.prefix)) return next;`, create the reader from `next` (not `key`) inside the try block, and if `next.equals(suffixPrefix)` (no suffix bytes remain in `next`) return `next` directly instead of searching below `suffixPrefix`.

#### 13. [High] JSList.Iter.remove() fails to reposition underlying KV iterator after shifting, skipping elements

- **Severity:** High
- **Category:** API Contract Violation
- **Location:** [`JSList.java:341-384`](permazen-core/src/main/java/io/permazen/core/JSList.java#L341-L384) (`permazen-core/src/main/java/io/permazen/core/JSList.java`)
- **Description:** JSList.Iter backs List.iterator() with `this.i = JSList.this.tx.kvt.getRange(KeyRange.forPrefix(JSList.this.contentPrefix))`. In Iter.remove() (lines 379-383), it calls `JSList.this.removeRange(this.removeIndex, this.removeIndex + 1)` without closing and repositioning `this.i`. Because `removeRange` shifts all elements at indices `> removeIndex` left by 1 (moving the next element from `removeIndex + 1` into key `removeIndex`), while `this.i` has already advanced past key `removeIndex`, the next `this.i.next()` reads key `removeIndex + 1` (originally at `removeIndex + 2`), completely skipping the element that shifted into `removeIndex` (or terminating early on a 2-element list). On KV stores with snapshot-based getRange() iterators, `removeIndex` also becomes stale after the first removal, deleting wrong elements or throwing IndexOutOfBoundsException. This breaks Iterator.remove(), Collection.removeIf(), removeAll(), retainAll(), and CollectionField.unreferenceRemovedTypes() (CollectionField.java:98-102), which uses iterator().remove() during schema migration and therefore leaves adjacent disallowed references in ListFields.
- **Suggested Fix:** In JSList.Iter.remove(), after calling `JSList.this.removeRange(this.removeIndex, this.removeIndex + 1)`, close the old `this.i` and reopen it starting at `JSList.this.buildKey(this.removeIndex)` up to `ByteUtil.getKeyAfterPrefix(JSList.this.contentPrefix)` (and reset `this.finished = false`).

#### 14. [High] Layout.decodeSchema() rejects valid compressed schemas crossing a 512-byte InflaterInputStream buffer boundary

- **Severity:** High
- **Category:** Logic Bug
- **Location:** [`Layout.java:228-244`](permazen-core/src/main/java/io/permazen/core/Layout.java#L228-L244) (`permazen-core/src/main/java/io/permazen/core/Layout.java`)
- **Description:** Layout.decodeSchema(ByteData) wraps schemaData.newReader() in an InflaterInputStream (default 512-byte input buffer), calls SchemaModel.fromXML(input), and immediately checks `if (reader.remain() > 0) throw new InvalidSchemaException("compressed schema XML contains trailing garbage")` (lines 234-240). However, SchemaModel.fromXML() -> SchemaModel.readXML() returns as soon as the closing `</Schema>` END_ELEMENT is parsed without draining `input` to EOF. Because InflaterInputStream fills its 512-byte buffer in 512-byte chunks and returns from read() as soon as inflate() yields >0 uncompressed bytes, any valid schema encoded by Layout.encodeSchema() whose compressed size lands just past a 512-byte boundary with `</Schema>` already decompressed in the preceding chunk (leaving the 1-5 trailing zlib/Adler-32 bytes unread in `reader`) has `reader.remain() > 0` and reliably throws InvalidSchemaException — preventing such valid schemas from being registered in Database.verifySchemaBundle() or preventing stores containing them from being opened. Conversely, real trailing garbage appended to a <512-byte compressed schema is buffered into InflaterInputStream's 512-byte buffer on the first read, leaving `reader.remain() == 0` and going undetected (and the zlib Adler-32 checksum is never verified if EOF is not reached).
- **Suggested Fix:** Create an explicit Inflater (ended in a finally block), wrap it in InflaterInputStream, and after SchemaModel.fromXML(input) returns, drain `input` until EOF (verifying any trailing uncompressed bytes are absent or whitespace and that `inflater.finished()` is true), then check `if (reader.remain() > 0 || inflater.getRemaining() > 0)` to accurately detect trailing garbage while accepting all valid schemas of any size.

#### 15. [High] ListElementIndex.unreference() skips adjacent duplicate references under DeleteAction.REMOVE

- **Severity:** High
- **Category:** Logic Bug
- **Location:** [`ListElementIndex.java:65-76`](permazen-core/src/main/java/io/permazen/core/ListElementIndex.java#L65-L76) (`permazen-core/src/main/java/io/permazen/core/ListElementIndex.java`)
- **Description:** When DeleteAction.REMOVE is triggered for a reference list element field, ListElementIndex.unreference() iterates forward over matching index entries using `new KVPairIterator(tx.kvt, prefix)` and calls `list.remove(listIndex)`. When the deleted target appears at two adjacent list indices (e.g., `[target, target]` at indices 0 and 1), the first `i.next()` returns key `prefix | encode(0)` and KVPairIterator advances its internal `nextKey` to `ByteUtil.getNextKey(prefix | encode(0))` (`prefix | 0x00 | 0x00`). `list.remove(0)` then shifts the second `target` from index 1 down to index 0, moving its index entry from `prefix | encode(1)` to `prefix | encode(0)`. On the next iteration, `i.hasNext()` seeks `getAtLeast(prefix | 0x00 | 0x00, ...)`, which skips past the shifted entry at `prefix | 0x00` and terminates. Thus half of any run of adjacent references to the deleted object are left behind in the list as dangling references, violating DeleteAction.REMOVE referential integrity.
- **Suggested Fix:** When `remove` is true, iterate in reverse order (`new KVPairIterator(tx.kvt, prefix, true)`) so elements are removed from highest index to lowest without shifting earlier unvisited indices (and also wrap the KVPairIterator in a try-with-resources block).

#### 16. [High] Deleting an object present as both key and value in a Map<Ref, Ref> with DeleteAction.NULLIFY crashes with DeletedObjectException

- **Severity:** High
- **Category:** Transaction/MVCC Bug
- **Location:** [`MapKeyIndex.java:48-53`](permazen-core/src/main/java/io/permazen/core/MapKeyIndex.java#L48-L53) (`permazen-core/src/main/java/io/permazen/core/MapKeyIndex.java`)
- **Description:** In Transaction.delete(), `this.deleteObjectData(info)` (line 1123) deletes `target` from the KV store before inverse `NULLIFY`/`REMOVE`/`DELETE` actions run (lines 1127-1139). If another object `referrer` contains a `MapField<Ref, Ref>` with an entry `{ target -> target }` where either `map.key` or `map.value` has `DeleteAction.NULLIFY` (with default `allowDeleted = false`): if MapKeyIndex.unreference(remove = false) runs first, `map.remove(target)` returns `value = target` (already deleted) and `map.put(null, target)` invokes `JSMap.doPut()` -> `tx.checkDeletedAssignment(referrer, valueField, target)`, throwing `DeletedObjectException`. If MapValueIndex.unreference(remove = false) runs first, `fieldMap.put(target, null)` invokes `JSMap.doPut()` -> `tx.checkDeletedAssignment(referrer, keyField, target)`, also throwing `DeletedObjectException`. This occurs whenever both sub-fields are `NULLIFY`, or one is `NULLIFY` and the other is `REMOVE` or `DELETE` (since `NULLIFY` runs before `REMOVE` and `DELETE`), and leaves the transaction partially mutated (`target` already deleted and possibly the map entry removed).
- **Suggested Fix:** Handle self-paired `{ target -> target }` entries during deletion: either suppress `checkDeletedAssignment` specifically for the currently-being-deleted `target` during `Transaction.delete()`'s unreference phase (since `target`'s remaining references will be cleaned up immediately in the same delete pass), or check in MapKeyIndex.unreference() and MapValueIndex.unreference() whether the sibling key/value is also `target` and handle both sub-fields' DeleteActions together. Also apply the corresponding fix in MapValueIndex.java lines 70-81.

#### 17. [High] MapKeyIndex/MapValueIndex.readAllNonNull() uses a single parentRepresentative storage ID, silently missing references from other ObjTypes with different sibling map encodings

- **Severity:** High
- **Category:** Logic Bug
- **Location:** [`MapKeyIndex.java:56-61`](permazen-core/src/main/java/io/permazen/core/MapKeyIndex.java#L56-L61) (`permazen-core/src/main/java/io/permazen/core/MapKeyIndex.java`)
- **Description:** SimpleSchemaField.writeSchemaIdHashData() for a map sub-field hashes only the parent's ItemType (MAP_FIELD) and parent name, NOT the sibling sub-field's encoding. Thus if TypeA has `Map<Ref, String> map` (parent storage ID 10) and TypeB has `Map<Ref, Integer> map` (parent storage ID 20), `TypeA.map.key` and `TypeB.map.key` share the same SchemaId and storage ID (e.g., 11); symmetrically, `Map<String, Ref> map` and `Map<Integer, Ref> map` share `map.value`'s storage ID. However, MapKeyIndex.readAllNonNull() (line 57) and MapValueIndex.readAllNonNull() (MapValueIndex.java lines 84-89) read via `this.parentRepresentative.getValueInternal(tx, target)`, which always uses the single representative MapField's parent storage ID (e.g., 10). When Transaction.traverseReference() traverses forward from a TypeB object (whose map is stored under storage ID 20), readAllNonNull() queries storage ID 10 and silently returns empty, missing all references from TypeB in followReferencePath() and inverse monitorNotify(). Additionally, in MapValueIndex.getValueIndex() (MapValueIndex.java lines 48-51), `this.keyFieldEncoding` is taken from the single representative MapField, causing decoding errors or corrupted results when the shared map-value index contains entries from both TypeA (String keys) and TypeB (Integer keys) or when querying TypeA using TypeB's representative.
- **Suggested Fix:** In MapKeyIndex.readAllNonNull() and MapValueIndex.readAllNonNull(), resolve the target object's actual MapField (if the object exists and has a MapField with name `this.parentRepresentative.name`) instead of assuming `this.parentRepresentative`'s storage ID. For MapValueIndex.getValueIndex(), include the map key sub-field's encoding in MapValueIndex's SchemaId (or key-encoding-aware validation) so incompatible key encodings cannot share the same MapValueIndex storage ID.

#### 18. [High] SchemaBundle.registerSchemaItemForSchemaId() overwrites indexed SimpleField with unindexed one, breaking querySimpleIndex() and unique validation

- **Severity:** High
- **Category:** Logic Bug
- **Location:** [`SchemaBundle.java:562-564`](permazen-core/src/main/java/io/permazen/core/SchemaBundle.java#L562-L564) (`permazen-core/src/main/java/io/permazen/core/SchemaBundle.java`)
- **Description:** SimpleSchemaField.writeSchemaIdHashData(..., false) omits the `indexed` flag, so two ObjTypes (in the same schema or across schemas) having a simple field with the same name and encoding where one is indexed (`indexed = true`) and the other is unindexed (`indexed = false`) share the same SchemaId and storage ID (e.g., `Account.name` indexed and `Product.name` unindexed). During SchemaBundle initialization, `ObjType.initialize()` processes ObjTypes in sorted name order and calls `SchemaBundle.registerSchemaItemForSchemaId(field)`, which unconditionally executes `this.schemaItemsBySchemaId.put(item.getSchemaId(), item)`. Because `Product` sorts after `Account`, the unindexed `Product.name` (`index == null`) overwrites the indexed `Account.name` in `schemaItemsBySchemaId`. Any subsequent call to `Transaction.querySimpleIndex(storageId)` (as well as `PermazenTransaction.querySimpleIndex()`, `queryListElementIndex()`, `queryMapValueIndex()`, and uniqueness validation in `PermazenTransaction.validateUnique()`) fetches the unindexed representative and crashes with `UnknownIndexException: there is no index on field "name"`.
- **Suggested Fix:** In SchemaBundle.registerSchemaItemForSchemaId(), never allow an unindexed SimpleField to overwrite an already-registered indexed SimpleField (or maintain a separate map for SimpleIndex representatives registered when indexes are linked).

#### 19. [High] SimpleFieldIndex.readAllNonNull() throws DeletedObjectException or UnknownFieldException during reference path traversal and inverse monitor notification

- **Severity:** High
- **Category:** Logic Bug
- **Location:** [`SimpleFieldIndex.java:57-61`](permazen-core/src/main/java/io/permazen/core/SimpleFieldIndex.java#L57-L61) (`permazen-core/src/main/java/io/permazen/core/SimpleFieldIndex.java`)
- **Description:** Unlike CollectionElementIndex, MapKeyIndex, and MapValueIndex (which read directly from KV storage and tolerate missing objects or fields), SimpleFieldIndex.readAllNonNull() invokes `tx.readSimpleField(target, this.name, false)`. Its sole caller is Transaction.traverseReference() (line 3274), used by followReferencePath(), invertReferencePath(), and monitorNotify() (when backtracking an inverse path step `-storageId`). If the traversed object set contains a deleted object (e.g., reached via an `allowDeleted = true` reference or in a DetachedTransaction) or an object whose ObjType or older schema does not contain that reference field (e.g., polymorphic reference traversal without restrictive filters, or multi-schema databases), SimpleFieldIndex.readAllNonNull() crashes with `DeletedObjectException` or `UnknownFieldException` instead of simply producing no outgoing references.
- **Suggested Fix:** Read the encoded field bytes directly from `tx.kvt.get(Field.buildKey(target, this.storageId))` (like ComplexSubFieldIndex reads directly via storage ID), and if non-null, decode with `this.getEncoding().read(...)` and apply `filter`. Since readAllNonNull() is used for ReferenceFields whose default value is null, a missing KV entry cleanly handles null values, deleted objects, and objects lacking the field.

#### 20. [High] Transaction.copy() fast path silently skips CreateListener notifications when creating a new object

- **Severity:** High
- **Category:** API Contract Violation
- **Location:** [`Transaction.java:1372-1434`](permazen-core/src/main/java/io/permazen/core/Transaction.java#L1372-L1434) (`permazen-core/src/main/java/io/permazen/core/Transaction.java`)
- **Description:** Transaction.copy() documents that "`CreateListener`s in the destination transaction will be notified if the target object must be created... These notifications may be disabled by setting `notifyListeners` to false." However, Transaction.doCopyFields() (lines 1372-1375) only checks `!dstTx.disableListenerNotifications && dstTx.hasFieldMonitor(dstType)` when deciding whether to take the slow path (which calls `dstTx.createObjectData()`, the only place `createListeners` are invoked). When a new object (`!existed`) is copied with `notifyListeners = true`, `objectIdMap == null`, and matching schemas/SchemaBundle, and `dstTx` has a `CreateListener` (e.g., `@OnCreate`) on `dstType` but no `FieldMonitor` on `dstType`, `doCopyFields()` takes the fast `else` branch (lines 1384-1434) and silently skips all `CreateListener` notifications.
- **Suggested Fix:** Include `(!existed && !dstTx.disableListenerNotifications && dstTx.hasCreateListener(dstType))` in the condition at lines 1372-1375 (or notify matching `createListeners` when `!existed && !dstTx.disableListenerNotifications` in the fast path).

#### 21. [High] Transaction.monitorNotify() unions referrers across monitors with different KeyRanges filters, breaking filter isolation

- **Severity:** High
- **Category:** Logic Bug
- **Location:** [`Transaction.java:3101-3115`](permazen-core/src/main/java/io/permazen/core/Transaction.java#L3101-L3115) (`permazen-core/src/main/java/io/permazen/core/Transaction.java`)
- **Description:** In Transaction.monitorNotify(), unfinished monitors are grouped in `remainingMonitorsMap` solely by `monitor.getStorageId(step)` (line 3102), ignoring each monitor's `monitor.getFilter(step + 1)`. Lines 3110-3114 then iterate all monitors in the group, accumulate all of their filtered `traverseReference` results into a single `refsList`, and recursively pass `NavigableSets.union(refsList)` to ALL monitors in that group. When two listeners watch the same field or deletion through the same reference field storage ID with different `filters` (for example, two model classes with @OnChange/@OnDelete paths sharing a reference field name or explicit KeyRanges filters), each monitor receives referrers matching the other monitor's filter and is invoked even when zero objects match its own filter (e.g., firing static @OnChange handlers on unrelated types or violating intermediate filters on multi-hop paths). In addition, N monitors with identical `(storageId, filter)` redundantly execute `traverseReference` N times and union N identical sets.
- **Suggested Fix:** Group `remainingMonitorsMap` by both `(monitor.getStorageId(step), monitor.getFilter(step + 1))` (e.g., using a `Tuple2<Integer, KeyRanges>` key) and invoke `this.traverseReference(objects, -storageId, filter)` once per unique `(storageId, filter)` group before recursing on that group's monitors.

#### 22. [High] Transaction.queryIndex() always throws UnknownIndexException for all simple indexes

- **Severity:** High
- **Category:** API Contract Violation
- **Location:** [`Transaction.java:3309-3311, 3418-3430`](permazen-core/src/main/java/io/permazen/core/Transaction.java#L3309-L3311) (`permazen-core/src/main/java/io/permazen/core/Transaction.java`)
- **Description:** Transaction.queryIndex(int storageId) is documented to "Query any simple or composite index", and calls `this.findIndex(storageId, Index.class)`. Inside findIndex() (line 3421), the check `SimpleIndex.class.isAssignableFrom(indexType)` is ALWAYS false when `indexType` is `Index.class` (because `Index` is the superclass of `SimpleIndex`). It therefore calls `this.schemaBundle.getSchemaItem(storageId, Index.class)`. Because SchemaItem's constructor (line 36) intentionally omits `SimpleIndex` instances from `schemaItemsBySchemaId` (storing the `SimpleField` instead), `queryIndex(storageId)` unconditionally throws `UnknownIndexException` for every simple field index, set/list element index, and map key/value index. Additionally, for `querySimpleIndex()`, `queryListElementIndex()`, and `queryMapValueIndex()`, calling `getSchemaItem(storageId, SimpleField.class)` throws `UnknownFieldException` instead of the documented `UnknownIndexException` when `storageId` is unknown or refers to a non-simple-field item such as a composite index.
- **Suggested Fix:** In findIndex(), look up the SchemaItem generically (e.g., `SchemaItem.class`), if it is a `SimpleField` extract `((SimpleField<?>)item).getIndex()`, and if it is an `Index` use it directly; throw `UnknownIndexException` whenever no item is found or the resulting object is not an instance of `indexType`.

#### 23. [High] Transaction.commit() invokes Callback.afterCompletion(true) even when kvt.commit() throws an exception

- **Severity:** High
- **Category:** Transaction/MVCC Bug
- **Location:** [`Transaction.java:511-530`](permazen-core/src/main/java/io/permazen/core/Transaction.java#L511-L530) (`permazen-core/src/main/java/io/permazen/core/Transaction.java`)
- **Description:** In Transaction.commit(), lines 511-530 wrap `this.kvt.commit()` and `afterCommit()` callbacks in a try/finally block whose finally clause unconditionally executes `this.triggerAfterCompletion(true)` (line 529). If `this.kvt.commit()` fails and throws an exception (such as RetryKVTransactionException on optimistic MVCC conflict, KVTransactionTimeoutException, or StaleKVTransactionException), every registered Transaction.Callback is invoked with `afterCompletion(true)`, falsely notifying listeners/caches/synchronizations that the transaction committed when it actually failed.
- **Suggested Fix:** Track `boolean committed = false;` before the try block, set `committed = true;` immediately after `this.kvt.commit()` succeeds, and invoke `this.triggerAfterCompletion(committed);` in the finally block.

#### 24. [High] CoreUtil.getKeyRange() crashes with IllegalArgumentException on valid empty Bounds such as (x, x)

- **Severity:** High
- **Category:** Logic Bug
- **Location:** [`CoreUtil.java:34-74`](permazen-core/src/main/java/io/permazen/core/util/CoreUtil.java#L34-L74) (`permazen-core/src/main/java/io/permazen/core/util/CoreUtil.java`)
- **Description:** CoreUtil.getKeyRange(Encoding<T>, Bounds<? extends T>) computes lowerBound = ByteUtil.getNextKey(encode(lower)) for an exclusive lower bound and upperBound = encode(upper) for an exclusive upper bound, then unconditionally calls new KeyRange(lowerBound, upperBound) at line 73. For a valid empty open interval such as Bounds(5, EXCLUSIVE, 5, EXCLUSIVE) — or any empty/inverted Bounds where lowerBound > upperBound (which Bounds.isEmpty(Comparator) explicitly models) — lowerBound is strictly greater than upperBound, causing KeyRange's constructor to throw IllegalArgumentException ("min = ... > max = ..."). This breaks AbstractCoreIndex.filter() and CoreIndex1..4.withValue*Bounds() whenever given an empty open interval (x, x) or inverted bounds.
- **Suggested Fix:** Before constructing new KeyRange(lowerBound, upperBound), check if (KeyRange.compare(lowerBound, upperBound) >= 0) return KeyRange.empty(ByteData.empty());.

#### 25. [Medium] Database.verifySchemaBundle() discards cached previousMatchingSchema and re-parses SchemaBundle on every transaction

- **Severity:** Medium
- **Category:** Performance Bug
- **Location:** [`Database.java:473-522`](permazen-core/src/main/java/io/permazen/core/Database.java#L473-L522) (`permazen-core/src/main/java/io/permazen/core/Database.java`)
- **Description:** Database.verifySchemaBundle() maintains `this.schemaCache` to avoid reconstructing `SchemaBundle` and `Schema` when the database's encoded schema metadata and transaction configuration have not changed (lines 473-478, 598-628). On a cache hit, line 477 retrieves `previousMatchingSchema = this.schemaCache.getSchema()`. However, lines 515-516 unconditionally execute `final SchemaBundle schemaBundle = bundleState.getSchemaBundle(); final Schema schema = emptySchema ? new Schema(schemaBundle) : schemaBundle.getSchema(schemaId);` and never use `previousMatchingSchema`, and line 521 overwrites `this.schemaCache` with a newly allocated SchemaCache. Because `bundleState.schemaBundle` is null on a cache hit, `bundleState.getSchemaBundle()` decompresses and XML-parses every recorded schema in the database and re-initializes all ObjTypes, Fields, Indexes, and DeleteAction key ranges on every single transaction open, rendering the SchemaCache optimization completely ineffective.
- **Suggested Fix:** When `previousMatchingSchema != null`, reuse `final Schema schema = previousMatchingSchema;` directly and skip calling `bundleState.getSchemaBundle()` and reallocating `this.schemaCache`.

#### 26. [Medium] Database.removeUnusedSchemas() removes the currently requested schema when 0 objects exist, breaking allowNewSchema=false and read-only KVStores

- **Severity:** Medium
- **Category:** Logic Bug
- **Location:** [`Database.java:480-542`](permazen-core/src/main/java/io/permazen/core/Database.java#L480-L542) (`permazen-core/src/main/java/io/permazen/core/Database.java`)
- **Description:** In Database.verifySchemaBundle(), `removeUnusedSchemas(bundleState, kvstore)` (lines 481-484, 530-542) runs whenever `txConfig.getSchemaRemoval().shouldRemove(...)` is true (which includes the first transaction and any config change under the default `SchemaRemoval.CONFIG_CHANGE`). `removeUnusedSchemas()` removes every registered schema that currently has zero objects in the database, without excluding the schema requested by `txConfig.getSchemaModel()`. If schema S is already registered in the database with 0 objects and a transaction is opened with `schemaModel(S)` and `allowNewSchema(false)` (with default `SchemaRemoval.CONFIG_CHANGE`, or `ONCE`/`ALWAYS`), `removeUnusedSchemas()` deletes S from `bundleState`, causing line 492 to attempt to re-add S and line 502 (`checkAddNewSchema`) to throw `SchemaMismatchException` even though S was already recorded in the database. Even with `allowNewSchema(true)`, opening a read-only KVStore / snapshot (e.g., via `createDetachedTransaction`) with a registered-but-empty schema marks `bundleState.modified = true` and invokes `bundleState.writeTo(kvstore)`, causing unnecessary write conflicts or `UnsupportedOperationException` on read-only stores.
- **Suggested Fix:** Pass the current transaction's `schemaId` (or null if `emptySchema`) to `removeUnusedSchemas()` and skip removing any schema whose `SchemaId` equals the current transaction's `schemaId`.

#### 27. [Medium] Re-entrant Transaction.delete() leaks deleteNotified on caught exceptions and can prematurely delete an object during its own DeleteListener

- **Severity:** Medium
- **Category:** Logic Bug
- **Location:** [`Transaction.java:1045-1125`](permazen-core/src/main/java/io/permazen/core/Transaction.java#L1045-L1125) (`permazen-core/src/main/java/io/permazen/core/Transaction.java`)
- **Description:** Two re-entrancy bugs exist in Transaction.delete(): (1) If a DeleteListener on object A calls `tx.delete(B)`, and B's DeleteListener (or a retry-iteration ReferencedObjectException on B) throws an exception that A's DeleteListener catches, B remains in `this.deleteNotified` because `topLevel` is false (so line 1061 does not clear `deleteNotified`) and line 1124 (`this.deleteNotified.remove(id)`) is bypassed; any subsequent `tx.delete(B)` during outer `delete(A)` hits line 1048 and returns false without deleting B. (2) If A's DeleteListener calls `tx.delete(B)` where B cascades delete to A (via forwardDelete or DeleteAction.DELETE), B's local `deletables` queues A; when `delete(deletables)` pops A, line 1094 (`!this.deleteNotified.add(A)`) is true, breaks out of the loop, and immediately deletes A while A's own DeleteListener(s) are still running; outer `delete(A)` then sees A already gone at line 1078 and returns `false` even though A existed and was deleted.
- **Suggested Fix:** Ensure `id` is removed from `this.deleteNotified` in a `finally` block if an exception exits `delete(ObjIdSet)` before deletion completes, and skip cascading deletion of any ID that is currently in `this.deleteNotified` (since an enclosing `delete()` invocation is already in the process of deleting it once its DeleteListeners return).

#### 28. [Medium] Transaction.adjustCounterField() short-circuits offset == 0 before existence, field, and schema migration checks

- **Severity:** Medium
- **Category:** API Contract Violation
- **Location:** [`Transaction.java:2383-2404`](permazen-core/src/main/java/io/permazen/core/Transaction.java#L2383-L2404) (`permazen-core/src/main/java/io/permazen/core/Transaction.java`)
- **Description:** Transaction.adjustCounterField() short-circuits `if (offset == 0) return;` at lines 2391-2392 BEFORE calling `this.getObjInfo(id, migrateSchema)` and looking up the `CounterField`. As a result, when `offset == 0`, the method silently succeeds for deleted objects (instead of throwing `DeletedObjectException`), silently succeeds for unknown object types or unknown/non-counter field names (instead of throwing `UnknownTypeException` / `UnknownFieldException`), and skips schema migration when `migrateSchema == true` (violating its Javadoc and inconsistent with `doWriteSimpleField()`).
- **Suggested Fix:** Move `if (offset == 0) return;` to after `getObjInfo(id, migrateSchema)` and the `CounterField` lookup (just before `this.kvt.adjustCounter(...)`).

#### 29. [Medium] Transaction.setListeners() skips SchemaBundle compatibility check for CreateListeners and SchemaChangeListeners

- **Severity:** Medium
- **Category:** API Contract Violation
- **Location:** [`Transaction.java:3568-3582`](permazen-core/src/main/java/io/permazen/core/Transaction.java#L3568-L3582) (`permazen-core/src/main/java/io/permazen/core/Transaction.java`)
- **Description:** In Transaction.setListeners() (lines 3572-3574), the SchemaBundle compatibility check only runs when `listeners.fieldMonitors != null || listeners.deleteMonitors != null`. It omits `listeners.createListeners != null || listeners.schemaChangeListeners != null`, even though both maps are keyed by `ObjType` storage IDs from `listeners.schemaBundle` (see addCreateListener() lines 1452-1458 and addSchemaChangeListener() lines 1922-1928). Installing a ListenerSet containing only CreateListeners and/or SchemaChangeListeners from a transaction with a different SchemaBundle silently succeeds and binds those listeners to potentially unrelated ObjTypes sharing the same numeric storage IDs in the target transaction.
- **Suggested Fix:** Check `!listeners.schemaBundle.matches(this.schemaBundle)` whenever any listener map (`fieldMonitors`, `deleteMonitors`, `createListeners`, or `schemaChangeListeners`) is non-null (or unconditionally when any listener is present).

#### 30. [Medium] MonitorPredicate only tests ObjId.getMin(storageId), causing delete and field listeners with specific target ObjId KeyRanges filters to never fire

- **Severity:** Medium
- **Category:** Logic Bug
- **Location:** [`Transaction.java:3744-3761`](permazen-core/src/main/java/io/permazen/core/Transaction.java#L3744-L3761) (`permazen-core/src/main/java/io/permazen/core/Transaction.java`)
- **Description:** MonitorPredicate.test() (lines 3752-3760) tests `filter.contains(ObjId.getMin(objTypeStorageId).getBytes())` rather than `filter.intersects(ObjId.getKeyRange(objTypeStorageId))`. This predicate is used in Transaction.addDeleteListener() (lines 1495-1499), removeDeleteListener() (lines 1519-1523), hasFieldMonitor(ObjId, int) (line 2970), hasFieldMonitor(ObjType) (lines 2987-2990), and buildMonitorCache() (lines 3851-3858). When a caller registers a DeleteListener or any FieldChangeListener with a target filter `filters[path.length]` matching specific target ObjId(s) (e.g., `new KeyRanges(new KeyRange(targetId.getBytes()))`) rather than the entire ObjType range, `ObjId.getMin(objTypeStorageId).getBytes()` is not in `filter`, so `MonitorPredicate.test()` returns false. Consequently, DeleteMonitors are never even added to `this.deleteMonitors`, `hasFieldMonitor()` returns false, and `MonitorCache` never records the monitor—causing listeners with object-specific target filters to silently never fire.
- **Suggested Fix:** Store `KeyRange objTypeKeyRange = ObjId.getKeyRange(objTypeStorageId)` in MonitorPredicate and test `filter == null || filter.intersects(this.objTypeKeyRange)` instead of checking `filter.contains(ObjId.getMin(objTypeStorageId).getBytes())`.

#### 31. [Medium] Transaction.commit() commits even if a beforeCommit() callback marks the transaction rollback-only

- **Severity:** Medium
- **Category:** Transaction/MVCC Bug
- **Location:** [`Transaction.java:463-512`](permazen-core/src/main/java/io/permazen/core/Transaction.java#L463-L512) (`permazen-core/src/main/java/io/permazen/core/Transaction.java`)
- **Description:** Transaction.commit() checks `if (this.rollbackOnly)` at line 463 before running `beforeCommit()` callbacks, but never re-checks `this.rollbackOnly` after `beforeCommit()` callbacks finish. If a `Callback.beforeCommit()` marks the transaction rollback-only via `tx.setRollbackOnly()` without throwing an exception, `commit()` ignores `this.rollbackOnly` and proceeds to call `this.kvt.commit()` at line 512, committing a transaction that was marked rollback-only.
- **Suggested Fix:** Re-check `this.rollbackOnly` after the `beforeCommit()` callback loop (before invoking `this.kvt.commit()`); if set, roll back `this.kvt`, trigger `afterCompletion(false)`, and throw `RollbackOnlyTransactionException`.

#### 32. [Medium] Missing format argument in ObjDumper.toString() throws MissingFormatArgumentException on stale transaction with unknown storage ID

- **Severity:** Medium
- **Category:** Logic Bug
- **Location:** [`ObjDumper.java:76-83`](permazen-core/src/main/java/io/permazen/core/util/ObjDumper.java#L76-L83) (`permazen-core/src/main/java/io/permazen/core/util/ObjDumper.java`)
- **Description:** In ObjDumper.toString(Transaction, ObjId, int), when tx.getObjType(id) throws StaleTransactionException, the handler calls tx.getSchemaBundle().getObjectTypeName(id.getStorageId()). If the storage ID is unknown to the schema bundle, SchemaBundle.getObjectTypeName() throws IllegalArgumentException (SchemaBundle.java:321), entering the catch block at line 80. Line 81 then executes String.format("type#%d") with no format arguments, which unconditionally throws java.util.MissingFormatArgumentException: Format specifier '%d' instead of formatting the fallback type name.
- **Suggested Fix:** Pass id.getStorageId() to String.format: typeName = String.format("type#%d", id.getStorageId());.

#### 33. [Medium] ObjIdMap.EntrySet.wrapEntry() leaves Map.Entry.getValue() stale after setValue()

- **Severity:** Medium
- **Category:** API Contract Violation
- **Location:** [`ObjIdMap.java:223-230`](permazen-core/src/main/java/io/permazen/core/util/ObjIdMap.java#L223-L230) (`permazen-core/src/main/java/io/permazen/core/util/ObjIdMap.java`)
- **Description:** ObjIdMap.EntrySet.wrapEntry(Map.Entry<Long, V>) constructs an anonymous subclass of AbstractMap.SimpleEntry<ObjId, V> and overrides setValue(V) to delegate only to entry.setValue(value) without calling super.setValue(value) (and without overriding getValue()). Because AbstractMap.SimpleEntry caches the initial value in its own private field (which getValue(), equals(), hashCode(), and toString() read directly), calling wrappedEntry.setValue(newValue) updates the backing LongMap but leaves wrappedEntry.getValue(), equals(), hashCode(), and toString() returning the stale old value, violating the Map.Entry contract.
- **Suggested Fix:** In wrapEntry(), update the superclass field inside setValue() (`final V prev = entry.setValue(value); super.setValue(value); return prev;`), or replace AbstractMap.SimpleEntry with a delegating Map.Entry implementation that delegates getValue(), setValue(), equals(), hashCode(), and toString() to the underlying entry.

#### 34. [Medium] ObjIdQueues.UnorderedQueue silently drops duplicate ObjIds in violation of ObjIdQueue contract, and FifoQueue.doNext() has int overflow

- **Severity:** Medium
- **Category:** API Contract Violation
- **Location:** [`ObjIdQueues.java:95-133,256-259`](permazen-core/src/main/java/io/permazen/core/util/ObjIdQueues.java#L95-L133) (`permazen-core/src/main/java/io/permazen/core/util/ObjIdQueues.java`)
- **Description:** Two issues in ObjIdQueues: (1) ObjIdQueue explicitly documents "Instances allow duplicates" (ObjIdQueue.java:18), and both FifoQueue and LifoQueue allow duplicate ObjIds. However, ObjIdQueues.UnorderedQueue (lines 95-133) delegates to an ObjIdSet, which silently deduplicates elements on add() so size() does not increment and duplicates are lost. (2) In FifoQueue.doNext() (line 258), `(this.off + this.len - 1) % this.ids.length` uses 32-bit int addition (unlike copyData() at line 263 which casts to long); if the circular buffer grows past Integer.MAX_VALUE / 2 elements and wraps, `this.off + this.len - 1` overflows to a negative int and throws ArrayIndexOutOfBoundsException.
- **Suggested Fix:** Back UnorderedQueue with a duplicate-allowing array implementation (e.g., LifoQueue, which is already O(1) and allows duplicates) or explicitly document deduplication in ObjIdQueues.unordered(). In FifoQueue.doNext(), compute `(int)(((long)this.off + (long)this.len - 1) % this.ids.length)`.

#### 35. [Medium] XMLObjectSerializer.read(XMLStreamReader) does not consume the closing </database> tag

- **Severity:** Medium
- **Category:** Logic Bug
- **Location:** [`XMLObjectSerializer.java:400-425,625-629`](permazen-core/src/main/java/io/permazen/core/util/XMLObjectSerializer.java#L400-L425) (`permazen-core/src/main/java/io/permazen/core/util/XMLObjectSerializer.java`)
- **Description:** XMLObjectSerializer.read(XMLStreamReader) consumes opening <database> (line 420), <schemas>...</schemas> (lines 423-441), and <objects>...</objects> (lines 448-625), but returns immediately at line 628 without calling this.expectClose(reader) to consume the closing </database> tag. (The Javadoc at lines 401-403 also erroneously states it reads <objects> through </objects>.) When embedded in a larger XML document via XMLStreamReader, the reader is left positioned inside <database> rather than after </database>, corrupting subsequent parsing; and malformed input containing unexpected sibling elements after </objects> or missing </database> is not detected.
- **Suggested Fix:** Call this.expectClose(reader) before returning count at line 628 to consume and validate the closing </database> element, and update the Javadoc to document <database>...</database>.

#### 36. [Medium] XMLObjectSerializer.read() fails to validate that literal ObjId storage ID matches the XML element's object type

- **Severity:** Medium
- **Category:** Logic Bug
- **Location:** [`XMLObjectSerializer.java:495-524`](permazen-core/src/main/java/io/permazen/core/util/XMLObjectSerializer.java#L495-L524) (`permazen-core/src/main/java/io/permazen/core/util/XMLObjectSerializer.java`)
- **Description:** In XMLObjectSerializer.read(XMLStreamReader), objType is looked up from the XML element's type name (line 497). For generated IDs, parseGeneratedId() checks objType == expectedType (line 986). However, for literal hex id attributes (lines 513-523), id.getStorageId() is never checked against objType.getStorageId(). Line 523 calls tempTx.create(id, schema.getSchemaId()), which creates an object of the type indicated by id.getStorageId() (Transaction.java:852), ignoring objType. If an XML element specifies <Person id="0200000000000001"> where storage ID 2 belongs to Car, tempTx creates a Car instead of a Person; subsequent fields are looked up against Person and written to the Car object, either throwing an unchecked UnknownFieldException instead of XMLStreamException or silently importing an object of the wrong type if field names happen to match (or the tag has no fields). If id.getStorageId() is unknown in schema, an unchecked UnknownTypeException leaks instead of XMLStreamException.
- **Suggested Fix:** After parsing literal id = new ObjId(idAttr), verify id.getStorageId() == objType.getStorageId() and throw this.newInvalidInputException(reader, ...) on mismatch.

#### 37. [Medium] XMLObjectSerializer.parseGeneratedId() rejects valid cross-schema generated reference IDs

- **Severity:** Medium
- **Category:** Logic Bug
- **Location:** [`XMLObjectSerializer.java:941-945,960-993`](permazen-core/src/main/java/io/permazen/core/util/XMLObjectSerializer.java#L941-L945) (`permazen-core/src/main/java/io/permazen/core/util/XMLObjectSerializer.java`)
- **Description:** When reading a ReferenceField containing a generated ID (generated:TYPE:SUFFIX), readSimpleField() calls parseGeneratedId(reader, field.getSchema(), text, null) (line 942), which validates TYPE via schema.getObjType(typeName) (line 980) using only the referring field's schema. However, in a multi-schema Permazen database, an unrestricted ReferenceField on an object in Schema A may validly reference an object whose type TYPE is only defined in Schema B (ReferenceEncoding.checkAllowed() permits any type when objectTypes == null, and Transaction.generateId(typeName) at Transaction.java:933 resolves typeName across all schemas in tx.getSchemaBundle()). Importing such cross-schema references using generated IDs fails with XMLStreamException: invalid object type.
- **Suggested Fix:** In parseGeneratedId(), when expectedType == null, skip the schema.getObjType(typeName) restriction and call this.generatedIdCache.getGeneratedId(this.tx, typeName, suffix) (which resolves typeName across the full SchemaBundle via Transaction.generateId()), catching UnknownTypeException and wrapping it in this.newInvalidInputException(reader, ...); field.getEncoding().validate(id) at line 944 will still enforce any ReferenceField object type restrictions.

#### 38. [Medium] EnumSchemaField.differencesFrom(EnumArraySchemaField) falsely returns empty diffs and reordered enum ordinals are not reported

- **Severity:** Medium
- **Category:** Logic Bug
- **Location:** [`AbstractEnumSchemaField.java:112-147`](permazen-core/src/main/java/io/permazen/schema/AbstractEnumSchemaField.java#L112-L147) (`permazen-core/src/main/java/io/permazen/schema/AbstractEnumSchemaField.java`)
- **Description:** EnumSchemaField inherits AbstractEnumSchemaField.differencesFrom(SimpleSchemaField) without overriding it. Line 114 checks `if (!(other instanceof AbstractEnumSchemaField))`, which evaluates to false when `this` is EnumSchemaField and `other` is EnumArraySchemaField. If both fields have the same identifiers and indexed flag (e.g., when a CollectionSchemaField element or MapSchemaField key/value changes between EnumArraySchemaField and EnumSchemaField), `enumField.differencesFrom(enumArrayField)` returns an empty Diffs, falsely reporting the two distinct field types as identical (and behaving asymmetrically with `enumArrayField.differencesFrom(enumField)`). Similarly, SimpleSchemaField.differencesFrom() does not check `other.getClass() != this.getClass()`. Additionally, in AbstractEnumSchemaField.differencesFrom() lines 130-144, when two enum fields contain the same identifiers in a different order (e.g., [A, B] vs [B, A]), every `diff == 0` iteration advances both iterators without comparing ordinals, producing an empty `enumDiffs` child map.
- **Suggested Fix:** Check `if (other.getClass() != this.getClass())` in SimpleSchemaField.differencesFrom() (and AbstractEnumSchemaField / EnumArraySchemaField / ReferenceSchemaField), and in AbstractEnumSchemaField.differencesFrom() when `diff == 0` compare `thisOrdinals.get(thisName)` vs `thatOrdinals.get(thatName)` and record any ordinal change in `enumDiffs`.

#### 39. [Medium] AbstractEnumSchemaField encodes identifiers with StringEncoder.encode() on XML write but never decodes them on XML read

- **Severity:** Medium
- **Category:** Encoding/Ordering Bug
- **Location:** [`AbstractEnumSchemaField.java:84-105`](permazen-core/src/main/java/io/permazen/schema/AbstractEnumSchemaField.java#L84-L105) (`permazen-core/src/main/java/io/permazen/schema/AbstractEnumSchemaField.java`)
- **Description:** AbstractEnumSchemaField.writeXML() encodes each enum identifier with StringEncoder.encode(ident, false) (line 101), which backslash-escapes control characters and all UTF-16 surrogate pairs (supplementary Unicode characters >= U+10000) as \uXXXX. However, readSubElements() (lines 85-88) adds raw reader.getElementText() without calling StringEncoder.decode(...) (and also omits this.idents.clear()). Because EnumValueEncoding.IDENT_PATTERN ("\p{javaJavaIdentifierStart}\p{javaJavaIdentifierPart}*") permits supplementary Unicode Java identifier characters (e.g., U+10400) and ignorable control characters, any enum containing such an identifier serializes to \uXXXX in XML (including in stored database schema metadata) and fails to deserialize/validate because literal backslashes are rejected by EnumValueEncoding.validateIdentifiers().
- **Suggested Fix:** In readSubElements(), call this.idents.clear() and decode each <Identifier> text with StringEncoder.decode(reader.getElementText()), wrapping IllegalArgumentException in this.newInvalidInputException(...).

#### 40. [Medium] EnumArraySchemaField.validate() throws IllegalArgumentException instead of InvalidSchemaException

- **Severity:** Medium
- **Category:** API Contract Violation
- **Location:** [`EnumArraySchemaField.java:61-69`](permazen-core/src/main/java/io/permazen/schema/EnumArraySchemaField.java#L61-L69) (`permazen-core/src/main/java/io/permazen/schema/EnumArraySchemaField.java`)
- **Description:** SchemaModel.validate() documents `@throws InvalidSchemaException if this instance is invalid`, and all other SchemaItem.validate() implementations throw InvalidSchemaException. However, EnumArraySchemaField.validate() (lines 64-68) throws IllegalArgumentException instead of InvalidSchemaException when dimensions is outside [1, Encoding.MAX_ARRAY_DIMENSIONS], bypassing callers catching InvalidSchemaException.
- **Suggested Fix:** Throw InvalidSchemaException instead of IllegalArgumentException on line 65.

#### 41. [Medium] ReferenceSchemaField.setObjectTypes() inherits caller's custom Comparator, breaking canonical SchemaId hashing

- **Severity:** Medium
- **Category:** Encoding/Ordering Bug
- **Location:** [`ReferenceSchemaField.java:117-120,191-195,321`](permazen-core/src/main/java/io/permazen/schema/ReferenceSchemaField.java#L117-L120) (`permazen-core/src/main/java/io/permazen/schema/ReferenceSchemaField.java`)
- **Description:** ReferenceSchemaField.setObjectTypes(NavigableSet<String> objectTypes) copies the input via `new TreeSet<>(objectTypes)` (line 119). Because the parameter has static type NavigableSet<String> (a subtype of SortedSet<String>), overload resolution binds to TreeSet(SortedSet<E>), which preserves the caller's custom Comparator rather than using natural String ordering (and clone() at line 321 preserves it too). In writeSchemaIdHashData() (lines 191-195), `this.objectTypes` is iterated in comparator order to compute the SchemaModel's SchemaId. Passing a NavigableSet with a non-natural comparator (e.g., descendingSet() / Comparator.reverseOrder()) yields a ReferenceSchemaField that is equals() and has equal hashCode() to a naturally-ordered one, yet computes a completely different SchemaId (and produces a different SchemaId after XML round-trip).
- **Suggested Fix:** Copy into a natural-order TreeSet using `new TreeSet<String>((Collection<String>)objectTypes)` (or `final TreeSet<String> set = new TreeSet<>(); set.addAll(objectTypes);`) in both setObjectTypes() and clone().

#### 42. [Medium] SchemaModel.toXML() unsynchronizedly and permanently mutates global JVM property javax.xml.stream.XMLOutputFactory

- **Severity:** Medium
- **Category:** Concurrency/Race Condition
- **Location:** [`SchemaModel.java:167-179`](permazen-core/src/main/java/io/permazen/schema/SchemaModel.java#L167-L179) (`permazen-core/src/main/java/io/permazen/schema/SchemaModel.java`)
- **Description:** SchemaModel.toXML() checks if the JVM-wide system property "javax.xml.stream.XMLOutputFactory" is null, sets it globally to "com.sun.xml.internal.stream.XMLOutputFactoryImpl" (line 171), calls XMLOutputFactory.newInstance(), and only clears the property if a RuntimeException is thrown — never restoring it on success (and missing FactoryConfigurationError, which extends Error). This permanently mutates the default StAX XMLOutputFactory for all unrelated code in the entire JVM and introduces an unsynchronized race condition if two threads call toXML() concurrently.
- **Suggested Fix:** Use XMLOutputFactory.newDefaultFactory() (standard since Java 9; Permazen targets Java 17) when the system property is unset, or fall back to XMLOutputFactory.newInstance() without mutating global System properties.

#### 43. [Medium] SchemaObjectType.differencesFrom() drops added-field diff on field type change and ignores CounterSchemaField diffs

- **Severity:** Medium
- **Category:** Logic Bug
- **Location:** [`SchemaObjectType.java:298-343`](permazen-core/src/main/java/io/permazen/schema/SchemaObjectType.java#L298-L343) (`permazen-core/src/main/java/io/permazen/schema/SchemaObjectType.java`)
- **Description:** SchemaObjectType.differencesFrom() has two bugs: (1) Lines 301-305 use `if (thatField != null && (thisField == null || !thisField.getClass().equals(thatField.getClass()))) diffs.add("removed " + thatField); else if (thisField != null && (thatField == null || !thatField.getClass().equals(thisField.getClass()))) diffs.add("added " + thisField);`. When a field keeps the same name but changes type (both non-null, different classes), the first branch runs and the `else if` is skipped, so the "added" diff is silently dropped (and the `|| !thatField.getClass().equals(thisField.getClass())` condition in the `else if` is unreachable dead code). (2) Lines 336-338 (`caseCounterSchemaField`) return an empty `new Diffs()` instead of calling `field.differencesFrom(thatField)`, silently ignoring storage ID changes on counter fields.
- **Suggested Fix:** Replace the `if / else if` with a check `if (thisField == null || thatField == null || !thisField.getClass().equals(thatField.getClass()))` that independently records both removed `thatField` (if non-null) and added `thisField` (if non-null). In `caseCounterSchemaField`, return `field.differencesFrom(thatField)`.

#### 44. [Medium] Schema validation/lockDown throws NullPointerException instead of InvalidSchemaException on null item names or unset complex sub-fields

- **Severity:** Medium
- **Category:** NullPointerException
- **Location:** [`SchemaSupport.java:172-181`](permazen-core/src/main/java/io/permazen/schema/SchemaSupport.java#L172-L181) (`permazen-core/src/main/java/io/permazen/schema/SchemaSupport.java`)
- **Description:** Two null-handling bugs cause NPE instead of InvalidSchemaException when validating or locking down programmatically constructed schemas: (1) SchemaModel.doValidate() (line 272), SchemaObjectType.validate() (lines 129-130), and ComplexSchemaField.validate() (line 60) call SchemaSupport.verifyMappedNames() before validating individual items; verifyMappedNames() (SchemaSupport.java:176) executes `!item.getName().equals(name)`, which throws NullPointerException if a map value is null or its name is null (before SchemaItem.validate()'s null name check can run). (2) CollectionSchemaField.getSubFields() (line 51) and MapSchemaField.getSubFields() (line 79) call Guava's ImmutableSortedMap.of(..., this.elementField / keyField / valueField), which throws NullPointerException during lockDown(), validate(), equals(), hashCode(), or visitSchemaItems() if a required sub-field was left null.
- **Suggested Fix:** In SchemaSupport.verifyMappedNames(), check for `item == null` and use `!Objects.equals(item.getName(), name)`, throwing InvalidSchemaException. In CollectionSchemaField and MapSchemaField, handle null sub-fields safely in getSubFields() (e.g., omit null entries when constructing the map) and explicitly reject missing sub-fields with InvalidSchemaException in validate().

#### 45. [Low] FieldMonitor.toString() and DeleteMonitor.toString() throw NPE when filters is null

- **Severity:** Low
- **Category:** NullPointerException
- **Location:** [`FieldMonitor.java:54-62`](permazen-core/src/main/java/io/permazen/core/FieldMonitor.java#L54-L62) (`permazen-core/src/main/java/io/permazen/core/FieldMonitor.java`)
- **Description:** Monitor explicitly allows `filters` to be null (`Monitor.java:36-37`, matching `Transaction.addFieldChangeListener` and `Transaction.addDeleteListener`). However, both `FieldMonitor.toString()` (FieldMonitor.java:59) and `DeleteMonitor.toString()` (DeleteMonitor.java:38) pass `this.filters` to `Arrays.asList(this.filters)`, which throws a NullPointerException whenever `this.filters` is null.
- **Suggested Fix:** Replace `Arrays.asList(this.filters)` with `Arrays.toString(this.filters)` in both `FieldMonitor.java:59` and `DeleteMonitor.java:38`.

#### 46. [Low] Layout.encodeSchema() leaks native Deflater handle by never calling deflater.end()

- **Severity:** Low
- **Category:** Resource Leak
- **Location:** [`Layout.java:253-266`](permazen-core/src/main/java/io/permazen/core/Layout.java#L253-L266) (`permazen-core/src/main/java/io/permazen/core/Layout.java`)
- **Description:** Layout.encodeSchema() allocates an explicit `new Deflater(Deflater.BEST_COMPRESSION)` and passes it to `new DeflaterOutputStream(writer, deflater)` (lines 260-265). In `java.util.zip.DeflaterOutputStream`, passing an explicit `Deflater` sets `usesDefaultDeflater = false`, so `DeflaterOutputStream.close()` does NOT call `deflater.end()`. As a result, native zlib memory allocated by `Deflater` is leaked until GC/Cleaner finalization runs.
- **Suggested Fix:** Wrap the `try (DeflaterOutputStream ...)` block in a `try { ... } finally { deflater.end(); }` block so native zlib resources are released immediately.

#### 47. [Low] ObjTypeSet constructor overflows storageId + 1 when storageId == Integer.MAX_VALUE

- **Severity:** Low
- **Category:** Encoding/Ordering Bug
- **Location:** [`ObjTypeSet.java:29-33`](permazen-core/src/main/java/io/permazen/core/ObjTypeSet.java#L29-L33) (`permazen-core/src/main/java/io/permazen/core/ObjTypeSet.java`)
- **Description:** In ObjTypeSet's single-type constructor (line 31), the upper bound is computed as `ObjId.getMin(storageId + 1)`. Because `Integer.MAX_VALUE` is a valid positive storage ID (allowed by SchemaItem.validate() and encodable in 5 bytes by UnsignedIntEncoder within an 8-byte ObjId), calling `Transaction.getAll(typeName)` for an ObjType with `storageId == Integer.MAX_VALUE` overflows `storageId + 1` to `Integer.MIN_VALUE`, causing `ObjId.getMin(Integer.MIN_VALUE)` to throw `IllegalArgumentException("invalid non-positive storage ID")`.
- **Suggested Fix:** Construct the bounds using `new Bounds<>(ObjId.getMin(storageId), BoundType.INCLUSIVE, ObjId.getMax(storageId), BoundType.INCLUSIVE)` instead of `ObjId.getMin(storageId + 1)`.

#### 48. [Low] Transaction.doWriteSimpleField() casts to ObjId and checks deleted assignment before validating/encoding the value

- **Severity:** Low
- **Category:** API Contract Violation
- **Location:** [`Transaction.java:2081-2088`](permazen-core/src/main/java/io/permazen/core/Transaction.java#L2081-L2088) (`permazen-core/src/main/java/io/permazen/core/Transaction.java`)
- **Description:** In Transaction.doWriteSimpleField(), lines 2082-2083 cast `(ObjId)newObj` and call `checkDeletedAssignment()` BEFORE `field.encode(newObj)` validates `newObj` at line 2087. Passing an object of the wrong Java type (e.g., a String) to `writeSimpleField()` for a ReferenceField throws `ClassCastException` instead of the documented `IllegalArgumentException`. Passing a deleted `ObjId` of a disallowed target `ObjType` throws `DeletedObjectException` (or records it in `this.deletedAssignments` during `copy()`) instead of `InvalidReferenceException`. (By contrast, JSSet.add() and JSMap.put() encode/validate values before calling `checkDeletedAssignment()`.)
- **Suggested Fix:** Invoke `field.encode(newObj)` before checking `if (field instanceof ReferenceField) this.checkDeletedAssignment(id, (ReferenceField)field, (ObjId)newObj);`.

#### 49. [Low] Transaction.addSchema(), removeSchema(), followReferencePath(), and invertReferencePath() miss documented stale/null checks

- **Severity:** Low
- **Category:** API Contract Violation
- **Location:** [`Transaction.java:349-421,3158-3243`](permazen-core/src/main/java/io/permazen/core/Transaction.java#L349-L421) (`permazen-core/src/main/java/io/permazen/core/Transaction.java`)
- **Description:** Several public Transaction methods omit documented precondition or stale-transaction checks: (1) `addSchema()` (lines 349-374) and `removeSchema()` (lines 394-421) declare `@throws StaleTransactionException` but never check `this.stale`—returning `false` on a stale transaction if the schema is already present/absent, or leaking a raw `StaleKVTransactionException` from `this.kvt` otherwise; (2) `followReferencePath()` (lines 3158-3191) declares `@throws StaleTransactionException` but never checks `this.stale`, silently succeeding on a stale transaction when `path.length == 0`; (3) `invertReferencePath()` (lines 3221-3243) declares `@throws IllegalArgumentException if targetObjects or path is null` but dereferences `path.length` at line 3224 without a null check, throwing `NullPointerException`.
- **Suggested Fix:** Add `if (this.stale) throw new StaleTransactionException(this);` inside synchronized blocks in `addSchema()`, `removeSchema()`, and `followReferencePath()`, and add `Preconditions.checkArgument(path != null, "null path");` at the start of `invertReferencePath()`.

#### 50. [Low] ObjIdSet(Iterable) swaps NullPointerException and IllegalArgumentException relative to its documented contract

- **Severity:** Low
- **Category:** API Contract Violation
- **Location:** [`ObjIdSet.java:60-69`](permazen-core/src/main/java/io/permazen/core/util/ObjIdSet.java#L60-L69) (`permazen-core/src/main/java/io/permazen/core/util/ObjIdSet.java`)
- **Description:** ObjIdSet(Iterable<? extends ObjId> ids) documents `@throws IllegalArgumentException if ids is null` and `@throws NullPointerException if any ID in ids is null`, but does the exact opposite: it omits a null check on `ids` (throwing NullPointerException in the for-each loop at line 67) and delegates elements to `this.add(id)` which throws IllegalArgumentException on null elements.
- **Suggested Fix:** Add `Preconditions.checkArgument(ids != null, "null ids");` before the loop and update the Javadoc for null elements to `@throws IllegalArgumentException`.

#### 51. [Low] Copy-paste error in XMLObjectSerializer.read() field mismatch error message prints object typeName instead of fieldName

- **Severity:** Low
- **Category:** Logic Bug
- **Location:** [`XMLObjectSerializer.java:545-549`](permazen-core/src/main/java/io/permazen/core/util/XMLObjectSerializer.java#L545-L549) (`permazen-core/src/main/java/io/permazen/core/util/XMLObjectSerializer.java`)
- **Description:** In XMLObjectSerializer.read(XMLStreamReader), when a custom field tag has a mismatched `name` attribute, line 548 passes `typeName` (the enclosing object type's name) as the second format argument instead of `fieldName` ("element <%s> does not match field name \"%s\" (should be <%s> or <%s>)"), producing a misleading error message.
- **Suggested Fix:** Replace `typeName` with `fieldName` on line 548.

#### 52. [Low] SchemaModel.validate() throws IllegalArgumentException instead of documented IllegalStateException when not locked down

- **Severity:** Low
- **Category:** API Contract Violation
- **Location:** [`SchemaModel.java:237-244`](permazen-core/src/main/java/io/permazen/schema/SchemaModel.java#L237-L244) (`permazen-core/src/main/java/io/permazen/schema/SchemaModel.java`)
- **Description:** SchemaModel.validate() (line 238) and SchemaModel.validateWithEncodings() (line 318) document `@throws IllegalStateException if this instance is not locked down` (matching SchemaSupport.getSchemaId() line 126), but line 243 invokes `Preconditions.checkArgument(this.lockedDown1, "not locked down")`, which throws IllegalArgumentException instead of IllegalStateException.
- **Suggested Fix:** Change Preconditions.checkArgument(this.lockedDown1, "not locked down") to Preconditions.checkState(this.lockedDown1, "not locked down").

#### 53. [Low] SchemaModel.doValidate() error message prints "storage ID" instead of "schema ID"

- **Severity:** Low
- **Category:** Logic Bug
- **Location:** [`SchemaModel.java:302-307`](permazen-core/src/main/java/io/permazen/schema/SchemaModel.java#L302-L307) (`permazen-core/src/main/java/io/permazen/schema/SchemaModel.java`)
- **Description:** In SchemaModel.doValidate(), the duplicate storage ID error message at line 305 says "duplicate assignment of storage IDs %d and %d to storage ID \"%s\" (%s)" while formatting `schemaId` as the third argument, printing "to storage ID \"SimpleField_...\"" instead of "to schema ID \"SimpleField_...\"".
- **Suggested Fix:** Change "to storage ID \"%s\"" to "to schema ID \"%s\"" on line 305.

#### 54. [Low] SchemaSupport.visitSchemaItems(Class, Consumer) missing null check on visitor parameter

- **Severity:** Low
- **Category:** NullPointerException
- **Location:** [`SchemaSupport.java:68-76`](permazen-core/src/main/java/io/permazen/schema/SchemaSupport.java#L68-L76) (`permazen-core/src/main/java/io/permazen/schema/SchemaSupport.java`)
- **Description:** SchemaSupport.visitSchemaItems(Class<T> nodeType, Consumer<? super T> visitor) documents `@throws IllegalArgumentException if either parameter is null`, but only checks `nodeType != null`. Passing a null `visitor` is wrapped in a non-null lambda passed to `visitSchemaItems(Consumer)`, so it silently succeeds when no item matches `nodeType` and throws NullPointerException instead of IllegalArgumentException when an item matches.
- **Suggested Fix:** Add `Preconditions.checkArgument(visitor != null, "null visitor");` at the start of visitSchemaItems(Class<T>, Consumer<? super T>).

### permazen-encoding

_22 finding(s): 7 High, 11 Medium, 4 Low_

#### 1. [High] Base64ArrayEncoding.fromString() fails on all Base64 encodings with byte length divisible by 3 (and empty Base64) ✅

- **Severity:** High
- **Category:** Encoding/Ordering Bug
- **Location:** [`Base64ArrayEncoding.java:37-38`](permazen-encoding/src/main/java/io/permazen/encoding/Base64ArrayEncoding.java#L37-L38) (`permazen-encoding/src/main/java/io/permazen/encoding/Base64ArrayEncoding.java`)
- **Description:** Base64ArrayEncoding.BASE64_PATTERN (`"((([-_+/\\p{Alnum}]\\s*){4})*)(([-_+/\\p{Alnum}]\\s*){2}==|([-_+/\\p{Alnum}]\\s*){3}=)"`) requires a mandatory trailing `==` or `=` padding group (it is missing `?`). Whenever any primitive array subclass (ByteArrayEncoding, ShortArrayEncoding, IntegerArrayEncoding, LongArrayEncoding, FloatArrayEncoding, DoubleArrayEncoding) encodes an array with length > 16 whose raw byte length is a multiple of 3 (e.g., `new byte[18]`, `new short[18]`, `new int[18]`, `new long[18]`, `new float[18]`, `new double[18]` — one third of all arrays > 16 elements), `toString()` emits valid unpadded Base64 with no `=` characters. Calling `fromString()` then fails `BASE64_PATTERN.matcher(string).matches()`, falls through to `ArrayEncoding.fromArrayString()`, and throws `IllegalArgumentException` expecting `'['`. Likewise, `toString(emptyArray, true)` returns `""`, which also fails `fromString("")` even though `decodeBase64()` explicitly handles empty strings.
- **Suggested Fix:** Make the trailing padded block optional (and allow whitespace/empty string if intended) in `BASE64_PATTERN`, e.g., `"\\s*((([-_+/\\p{Alnum}]\\s*){4})*)(([-_+/\\p{Alnum}]\\s*){2}==|([-_+/\\p{Alnum}]\\s*){3}=)?\\s*"`, ensuring it still cannot match `[...]` list syntax.

#### 2. [High] BigDecimalEncoding.write() crashes with IllegalArgumentException on valid zero BigDecimals with negative scale ✅

- **Severity:** High
- **Category:** Encoding/Ordering Bug
- **Location:** [`BigDecimalEncoding.java:72-73,125-129`](permazen-encoding/src/main/java/io/permazen/encoding/BigDecimalEncoding.java#L72-L73) (`permazen-encoding/src/main/java/io/permazen/encoding/BigDecimalEncoding.java`)
- **Description:** BigDecimalEncoding.write() encodes zero values (`value.signum() == 0`) by passing `value.scale()` to `UnsignedIntEncoder.write()` (lines 125-129), and `read()` decodes it via `UnsignedIntEncoder.read()` (lines 72-73). In Java, `BigDecimal` zero values can legitimately have negative scales (e.g., `new BigDecimal("0E+1")` or `BigDecimal.ZERO.setScale(-2)` have `signum() == 0` and `scale() < 0`). Attempting to encode any such valid `BigDecimal` throws `IllegalArgumentException("negative value")` from `UnsignedIntEncoder.write()`.
- **Suggested Fix:** Either use `LongEncoder` for the scale of zero values (noting this changes the binary representation of zero, which requires a new EncodingId per `Encoding` compatibility rules) or, if preserving the wire format, override `validate()` to explicitly reject negative-scale zero `BigDecimal`s and document the restriction.

#### 3. [High] java.time encodings throw DateTimeException/DateTimeParseException instead of IllegalArgumentException, breaking schema migration conversion ✅

- **Severity:** High
- **Category:** API Contract Violation
- **Location:** [`DurationEncoding.java:39-60`](permazen-encoding/src/main/java/io/permazen/encoding/DurationEncoding.java#L39-L60) (`permazen-encoding/src/main/java/io/permazen/encoding/DurationEncoding.java`)
- **Description:** All 14 `java.time.*` encodings (`DurationEncoding`, `InstantEncoding`, `LocalDateEncoding`, `LocalDateTimeEncoding`, `LocalTimeEncoding`, `MonthDayEncoding`, `OffsetDateTimeEncoding`, `OffsetTimeEncoding`, `PeriodEncoding`, `YearEncoding`, `YearMonthEncoding`, `ZoneIdEncoding`, `ZoneOffsetEncoding`, `ZonedDateTimeEncoding`) call `java.time` factory/parse methods directly in `fromString()` and `read()` without catching `DateTimeException` / `DateTimeParseException` (or `ArithmeticException` in `Duration.ofSeconds`/`Instant.ofEpochSecond`). Unlike `NumberFormatException` or `PatternSyntaxException`, `DateTimeException` extends `RuntimeException` directly rather than `IllegalArgumentException`, violating `Encoding.fromString()` and `Encoding.read()` contracts. Critically, `PermazenTransaction.doConvertAndSetField()` (`permazen-main/.../PermazenTransaction.java:2186-2196`) catches only `IllegalArgumentException` during schema migration; migrating an unparseable value (e.g. a `String`) into any `java.time.*` field crashes the transaction with an uncaught `DateTimeParseException`/`DateTimeException` instead of honoring `UpgradeConversionPolicy.ATTEMPT` or throwing `UpgradeConversionException`. Additionally, `PeriodEncoding.fromString(null)` (line 60) omits the null check and throws `NullPointerException`.
- **Suggested Fix:** Catch `DateTimeException` (and `ArithmeticException` where applicable) in `read()` and `fromString()` across all `java.time.*` encodings and rethrow as `IllegalArgumentException`, and add `Preconditions.checkArgument(string != null, "null string")` to `PeriodEncoding.fromString()`.

#### 4. [High] NullSafeEncoding fails to override validate(Object), bypassing inner encoding validation and widening ✅

- **Severity:** High
- **Category:** API Contract Violation
- **Location:** [`NullSafeEncoding.java:29-227`](permazen-encoding/src/main/java/io/permazen/encoding/NullSafeEncoding.java#L29-L227) (`permazen-encoding/src/main/java/io/permazen/encoding/NullSafeEncoding.java`)
- **Description:** NullSafeEncoding does not override `Encoding.validate(Object)`. It therefore inherits the default `Encoding.validate(Object)` implementation, which only checks `obj == null` and casts to the raw Java type, completely bypassing `this.inner.validate(obj)`. For example: (1) `EnumValueEncoding` (in `permazen-core`) extends `NullSafeEncoding<EnumValue>` wrapping `EnumValueBaseEncoding`, which validates that the `EnumValue`'s name and ordinal belong to the enum — `EnumValueEncoding.validate(new EnumValue("BOGUS", 999))` silently accepts the bogus enum value; (2) `PrimitiveWrapperEncoding<Long>` wraps `LongEncoding`, which widens `Byte`/`Short`/`Integer`/`Character` — `PrimitiveWrapperEncoding<Long>.validate(42)` rejects `Integer` instead of delegating; (3) wrapping any `ConvertedEncoding` or custom restricted `Encoding` in `NullSafeEncoding` silently skips all value validation in `validate()`.
- **Suggested Fix:** Override `validate(Object obj)` in `NullSafeEncoding` as `return obj != null ? this.inner.validate(obj) : null;`.

#### 5. [High] OffsetDateTimeEncoding, OffsetTimeEncoding, ZonedDateTimeEncoding, and BigDecimalEncoding falsely return sortsNaturally() == true ✅

- **Severity:** High
- **Category:** Encoding/Ordering Bug
- **Location:** [`OffsetDateTimeEncoding.java:46-49`](permazen-encoding/src/main/java/io/permazen/encoding/OffsetDateTimeEncoding.java#L46-L49) (`permazen-encoding/src/main/java/io/permazen/encoding/OffsetDateTimeEncoding.java`)
- **Description:** OffsetDateTimeEncoding (lines 28-30, 46-49), OffsetTimeEncoding (lines 32-36, 52-55), ZonedDateTimeEncoding (lines 28-31, 57-60), and BigDecimalEncoding (lines 211-217, 224-227) all return `true` from `sortsNaturally()`, violating the `NaturalSortAware` contract because their orderings differ from the Java types' `Comparable.compareTo()` orderings: (1) For two OffsetDateTime, OffsetTime, or ZonedDateTime values at the same instant / UTC nano-of-day with different ZoneOffsets (e.g., `2020-01-01T07:00-05:00` vs `2020-01-01T17:00+05:00`), Java's `compareTo()` breaks ties by ascending local date/time (so `-05:00 < +05:00`), whereas these encodings delegate tie-breaking to `ZoneOffsetEncoding`, which sorts higher offsets first (`+05:00 < -05:00`) — the exact opposite order. ZonedDateTimeEncoding additionally normalizes ZoneId via ZoneIdEncoding (collapsing e.g. `GMT`, `UTC`, and `Z`), unlike `ChronoZonedDateTime.compareTo()` which compares raw `getZone().getId()`. (2) BigDecimalEncoding orders `1.23 < 1.230` (and `-1.230 < -1.23`), whereas `BigDecimal.compareTo()` treats them as equal (`0`). Concrete impact: `AbstractMultiNavigableSet.normalize()` (`permazen-util/.../AbstractMultiNavigableSet.java:92-96`) replaces any comparator with `sortsNaturally() == true` by `null` (`Comparator.naturalOrder()`), causing `NavigableSets.union()`, `intersection()`, `difference()`, and `symmetricDifference()` on `EncodingSet` views to compare elements in a different order than the underlying KVStore index, yielding lost elements, misordered iteration, and broken lookups.
- **Suggested Fix:** Return `false` from `sortsNaturally()` in `OffsetDateTimeEncoding`, `OffsetTimeEncoding`, `ZonedDateTimeEncoding`, and `BigDecimalEncoding` (and update the inaccurate Javadoc in `OffsetTimeEncoding` line 23).

#### 6. [High] PatternEncoding breaks on multiline patterns with flags and corrupts/crashes zero-flag patterns ending with `{NNN` ✅

- **Severity:** High
- **Category:** Encoding/Ordering Bug
- **Location:** [`PatternEncoding.java:36-62`](permazen-encoding/src/main/java/io/permazen/encoding/PatternEncoding.java#L36-L62) (`permazen-encoding/src/main/java/io/permazen/encoding/PatternEncoding.java`)
- **Description:** PatternEncoding has two round-trip bugs in its `{NNN` flags suffix scheme: (1) Line 47 compiles `Pattern.compile("(.*)\\{([0-9]+)")` without `Pattern.DOTALL`, so `.` does not match line terminators (`\n`, `\r`, etc.). Any valid `Pattern` containing a newline and non-zero flags (for example `Pattern.compile("foo\nbar", Pattern.COMMENTS)` or `Pattern.compile("a\nb", Pattern.CASE_INSENSITIVE)`) encodes as `"foo\nbar{4"`, fails `matcher.matches()`, and falls through to `Pattern.compile("foo\nbar{4")`, throwing `PatternSyntaxException` (or silently dropping flags and appending `{NNN` if inside a `(?x)` comment such as `Pattern.compile("(?x)foo\n# bar", Pattern.CASE_INSENSITIVE)`). (2) Contrary to the comment on lines 32-34, valid zero-flag Java regexes can end with `{NNN`: e.g., `Pattern.compile("\\{1")` (flags == 0) encodes as `"\\{1"`, which `decodeFromString` splits into regex `"\\"` and flags `1`, crashing with `PatternSyntaxException`; and `Pattern.compile("\\Q{2")` (flags == 0) encodes as `"\\Q{2"`, which `decodeFromString` silently strips `{2` from and decodes as `Pattern.compile("\\Q", Pattern.CASE_INSENSITIVE)` (silent data corruption).
- **Suggested Fix:** At minimum, add `Pattern.DOTALL` (and precompile the static regex) to fix multiline patterns. To fully eliminate ambiguity with zero-flag patterns ending in `{NNN`, always disambiguate or escape trailing `{NNN` (note: changing the wire format for existing zero-flag patterns requires care/migration or a new EncodingId; for example, encoding `{0` when a zero-flag pattern itself matches the suffix pattern would only change values that currently fail/corrupt anyway).

#### 7. [High] YearEncoding.toString() flips sign of negative years less than -9999 ✅

- **Severity:** High
- **Category:** Logic Bug
- **Location:** [`YearEncoding.java:60-71`](permazen-encoding/src/main/java/io/permazen/encoding/YearEncoding.java#L60-L71) (`permazen-encoding/src/main/java/io/permazen/encoding/YearEncoding.java`)
- **Description:** YearEncoding.toString(Year) uses two sequential `if` statements instead of `if / else if`: for any negative year < -9999 (i.e. Year.MIN_VALUE through -10000), the first `if (value < 0)` negates `value` to a positive integer > 9999 and sets `sign = "-"`, and then the subsequent `if (value > 9999)` unconditionally overwrites `sign` with `"+"`. As a result, `toString(Year.of(-10000))` produces `"+10000"` instead of `"-10000"`, and `fromString(toString(Year.of(-10000)))` silently returns `Year.of(+10000)` (silent data corruption).
- **Suggested Fix:** Change `if (value > 9999)` on line 68 to `else if (value > 9999)` so negative years retain their `"-"` sign.

#### 8. [Medium] ArrayEncoding.fromString() does not reject null elements for non-null element encodings, causing NPE on primitive arrays ✅

- **Severity:** Medium
- **Category:** NullPointerException
- **Location:** [`ArrayEncoding.java:78-84`](permazen-encoding/src/main/java/io/permazen/encoding/ArrayEncoding.java#L78-L84) (`permazen-encoding/src/main/java/io/permazen/encoding/ArrayEncoding.java`)
- **Description:** `ArrayEncoding.fromString()` (lines 78-84) adds `null` to `list` whenever `ArrayEncoding.fromArrayString()` parses a `null` token, without checking `this.elementEncoding.supportsNull()`. For all primitive array encodings (`BooleanArrayEncoding`, `ByteArrayEncoding`, `ShortArrayEncoding`, `CharacterArrayEncoding`, `IntegerArrayEncoding`, `LongArrayEncoding`, `FloatArrayEncoding`, `DoubleArrayEncoding`), passing `"[ null ]"` throws `NullPointerException` inside Guava's `Ints.toArray(list)` / `Booleans.toArray(list)` / etc. instead of `IllegalArgumentException`. For `ObjectArrayEncoding` wrapping a non-null `elementEncoding`, `fromString("[ null ]")` silently succeeds and returns an invalid array containing `null`.
- **Suggested Fix:** When `element == null` in `ArrayEncoding.fromString()`, check `Preconditions.checkArgument(this.elementEncoding.supportsNull(), "invalid null array element");` before adding `null` to `list`.

#### 9. [Medium] BigDecimalEncoding overflows int when computing exponent and rejects extreme valid scales/exponents on read ✅

- **Severity:** Medium
- **Category:** Encoding/Ordering Bug
- **Location:** [`BigDecimalEncoding.java:87-113,143`](permazen-encoding/src/main/java/io/permazen/encoding/BigDecimalEncoding.java#L87-L113) (`permazen-encoding/src/main/java/io/permazen/encoding/BigDecimalEncoding.java`)
- **Description:** In BigDecimalEncoding.write(), `exponent = digits.length() - 1 - value.scale()` (line 143) performs 32-bit `int` arithmetic before widening to `long`. For valid `BigDecimal` values with large negative scales such as `new BigDecimal(BigInteger.TEN, Integer.MIN_VALUE)` or `new BigDecimal("100E+2147483647")`, `digits.length() - 1 - value.scale()` overflows `int` to a negative number (e.g., `-2147483647`), writing a corrupted negative exponent that mis-sorts the value and fails decoding. Additionally, `read()` checks `exponent >= -Integer.MAX_VALUE && exponent <= Integer.MAX_VALUE` (line 90) and `scale >= -Integer.MAX_VALUE && scale <= Integer.MAX_VALUE` (line 112), which erroneously rejects valid `BigDecimal` values with `scale == Integer.MIN_VALUE` or whose true `long` exponent `(long)digits.length() - 1 - scale` exceeds `Integer.MAX_VALUE` (e.g., `100E+2147483647` has exponent `2147483649L`).
- **Suggested Fix:** Compute `exponent = (long)digits.length() - 1L - value.scale()` in `write()`. In `read()`, allow `scale >= Integer.MIN_VALUE && scale <= Integer.MAX_VALUE` and widen the `exponent` bounds check accordingly (also guarding against `exponent == Long.MIN_VALUE` before negating on line 89).

#### 10. [Medium] Concat2/3/4/5Encoding subclasses and InternetAddressEncoding violate equals()/hashCode() (and Serializable) contracts ✅

- **Severity:** Medium
- **Category:** API Contract Violation
- **Location:** [`Concat2Encoding.java:45-48`](permazen-encoding/src/main/java/io/permazen/encoding/Concat2Encoding.java#L45-L48) (`permazen-encoding/src/main/java/io/permazen/encoding/Concat2Encoding.java`)
- **Description:** `Concat2Encoding`, `Concat3Encoding`, `Concat4Encoding`, and `Concat5Encoding` construct a `Converter` via `Converter.from(...)` using capturing lambdas on every constructor invocation, and `InternetAddressEncoding` allocates a fresh `new InternetAddressConverter()` that does not override `equals()`/`hashCode()`. Because `ConvertedEncoding.equals()` compares `this.converter.equals(that.converter)` and Guava's `FunctionBasedConverter.equals()` compares its lambda functions by object identity, two instances of the same encoding are NEVER equal (`new X().equals(new X()) == false`) for all 7 built-in classes: `OffsetDateTimeEncoding`, `OffsetTimeEncoding`, `ZonedDateTimeEncoding`, `IntSummaryStatisticsEncoding`, `LongSummaryStatisticsEncoding`, `DoubleSummaryStatisticsEncoding`, and `InternetAddressEncoding`. This breaks `SimpleEncodingRegistry.add()` idempotency (re-adding an identical encoding throws a conflict `IllegalArgumentException`), breaks comparator equality checks in `AbstractMultiNavigableSet` across registries, and violates `Encoding`'s `equals`/`hashCode` contract. Furthermore, because the lambdas passed to `Converter.from(...)` in `Concat2/3/4/5Encoding` (and `FileEncoding`, `URIEncoding`, `PatternEncoding`, `ZoneIdEncoding`) are not `Serializable`, Java serialization of these `Serializable` encodings throws `NotSerializableException`.
- **Suggested Fix:** Implement `equals()`/`hashCode()` (and `Serializable`) on dedicated converter classes (e.g., `InternetAddressConverter`, `Concat*Converter`, or override `equals()`/`hashCode()` in subclasses where behavior is fixed by class) instead of passing non-serializable capturing lambdas to `Converter.from()`.

#### 11. [Medium] DefaultEncodingRegistry.getEncodings(TypeToken) crashes on duplicate custom encoding IDs and hides additional custom encodings ✅

- **Severity:** Medium
- **Category:** Logic Bug
- **Location:** [`DefaultEncodingRegistry.java:139-152`](permazen-encoding/src/main/java/io/permazen/encoding/DefaultEncodingRegistry.java#L139-L152) (`permazen-encoding/src/main/java/io/permazen/encoding/DefaultEncodingRegistry.java`)
- **Description:** `DefaultEncodingRegistry.getEncodings(TypeToken)` has two defects: (1) Although the class Javadoc (lines 52-53) states that if multiple custom `EncodingRegistry` implementations advertise the same encoding, one will be chosen arbitrarily, `getEncodings()` streams all custom registries and calls `this.register(encoding.getEncodingId(), encoding)` in `.peek()` (line 150). Because `SimpleEncodingRegistry.register()` asserts `!this.byId.containsKey(encodingId)`, duplicate encoding IDs across custom registries throw `IllegalArgumentException("encoding ID is already registered")`. (2) If any encoding for `typeToken` is already registered in `this.byType` (e.g., a built-in encoding, or one of multiple custom encodings previously fetched via `getEncoding(EncodingId)`), `super.getEncodings(typeToken)` is non-empty and returns immediately (lines 142-144), hiding any additional custom encodings registered for the same Java type.
- **Suggested Fix:** Deduplicate encodings by `EncodingId` (skipping already-registered IDs instead of throwing) in `getEncodings(TypeToken)`, and ensure custom registries are consulted (e.g. once per type or with tracking) even if a built-in or previously loaded encoding for the same `TypeToken` is already present in `this.byType`.

#### 12. [Medium] DoubleSummaryStatisticsEncoding persists valid (+Inf, -Inf) statistics that crash on read() ✅

- **Severity:** Medium
- **Category:** Encoding/Ordering Bug
- **Location:** [`DoubleSummaryStatisticsEncoding.java:23-34`](permazen-encoding/src/main/java/io/permazen/encoding/DoubleSummaryStatisticsEncoding.java#L23-L34) (`permazen-encoding/src/main/java/io/permazen/encoding/DoubleSummaryStatisticsEncoding.java`)
- **Description:** DoubleSummaryStatisticsEncoding encodes `(sum, count, min, max)` and decodes via `new DoubleSummaryStatistics(count, min, max, sum)` (line 33). A valid `DoubleSummaryStatistics` created via `accept(Double.POSITIVE_INFINITY)` followed by `accept(Double.NEGATIVE_INFINITY)` (or via finite values whose positive and negative sums overflow to `+Infinity` and `-Infinity`) has `count > 0`, non-NaN `min` and `max`, and `sum = Double.NaN`. `DoubleSummaryStatisticsEncoding.write()` succeeds and persists these values, but `read()` invokes JDK's 4-arg constructor `new DoubleSummaryStatistics(count, min, max, sum)`, which requires either 0 or all 3 of `{min, max, sum}` to be NaN and throws `IllegalArgumentException("Some, not all, of the minimum, maximum, or sum is NaN")`. Thus valid statistics written to the database cannot be read back.
- **Suggested Fix:** Either detect `count > 0 && Double.isNaN(sum) && !Double.isNaN(min) && !Double.isNaN(max)` when reconstructing (e.g., if `min == -Infinity && max == +Infinity`, build via `accept(min)`/`accept(max)` or accept a custom reconstruction), or reject unrepresentable states in `validate()` before writing so unreadable records cannot be persisted.

#### 13. [Medium] EncodingId percent-encoding regex typo `[A-fa-f0-9]` allows `[` in NSS and breaks array suffix parsing ✅

- **Severity:** Medium
- **Category:** Logic Bug
- **Location:** [`EncodingId.java:40,89-114`](permazen-encoding/src/main/java/io/permazen/encoding/EncodingId.java#L40) (`permazen-encoding/src/main/java/io/permazen/encoding/EncodingId.java`)
- **Description:** In `EncodingId.java` line 40, the percent-encoding regex is written as `"(%[A-fa-f0-9]{2})"` with a lowercase `'f'` instead of uppercase `'F'`. The character range `A-f` matches ASCII 65..102 (`A`–`Z`, `[`, `\`, `]`, `^`, `_`, `` ` ``, `a`–`f`), accepting invalid non-hex percent encodings such as `"urn:ab:%[0"`. Because `getBaseId()`, `getArrayDimensions()`, and `getElementId()` (lines 89-114) locate the array suffix using `this.id.indexOf('[')`, an `EncodingId` containing `%[` in its NSS causes `getBaseId()` to truncate mid-NSS, `getArrayDimensions()` to return a bogus count, and `getElementId()` to fail or return a corrupted ID.
- **Suggested Fix:** Fix line 40 to `private static final String PCT_ENCODED = "(%[A-Fa-f0-9]{2})";`.

#### 14. [Medium] NullSafeEncoding.sortsNaturally() delegates to inner, causing NPE in AbstractMultiNavigableSet when sets contain null ✅

- **Severity:** Medium
- **Category:** NullPointerException
- **Location:** [`NullSafeEncoding.java:174-177`](permazen-encoding/src/main/java/io/permazen/encoding/NullSafeEncoding.java#L174-L177) (`permazen-encoding/src/main/java/io/permazen/encoding/NullSafeEncoding.java`)
- **Description:** NullSafeEncoding.sortsNaturally() returns `inner.sortsNaturally()` (lines 174-177), so `NullSafeEncoding` wrapping naturally-sorting types (such as String, Integer, Date, UUID, etc.) reports `sortsNaturally() == true`. However, `NullSafeEncoding` supports `null` values (sorting them last), whereas Java's natural ordering (`Comparator.naturalOrder()`) throws `NullPointerException` on `null`. Because `EncodingSet.comparator()` returns the `Encoding` directly and `AbstractMultiNavigableSet.normalize()` converts any comparator with `sortsNaturally() == true` to `null` (`Comparator.naturalOrder()`), performing `NavigableSets.union()`, `intersection()`, `difference()`, or `symmetricDifference()` on `EncodingSet`s (e.g. nullable indexed fields or sets containing `null`) throws `NullPointerException` whenever `null` is encountered during iteration or subset bounds checks.
- **Suggested Fix:** Return `false` from `NullSafeEncoding.sortsNaturally()`, or handle null-last natural ordering explicitly in `AbstractMultiNavigableSet` rather than normalizing null-supporting comparators to `Comparator.naturalOrder()`.

#### 15. [Medium] StringEncoding.convert() returns null despite supportsNull() == false (and PrimitiveEncoding.convert() NPE/RTE on null/VoidEncoding) ✅

- **Severity:** Medium
- **Category:** API Contract Violation
- **Location:** [`StringEncoding.java:180-185`](permazen-encoding/src/main/java/io/permazen/encoding/StringEncoding.java#L180-L185) (`permazen-encoding/src/main/java/io/permazen/encoding/StringEncoding.java`)
- **Description:** `StringEncoding` does not support null values (`supportsNull() == false`), yet `StringEncoding.convert()` explicitly returns `null` when `value == null` (lines 183-184), violating `Encoding.convert()`'s contract to throw `IllegalArgumentException` when converting `null` to a non-null encoding (and also skipping the `type != null` check). Similarly, `PrimitiveEncoding.convert()` (lines 90-99) does not check `value != null` when `type` is a `PrimitiveEncoding` directly (causing `NullPointerException` instead of `IllegalArgumentException`), and throws `RuntimeException("internal error: ...")` if `type` is `VoidEncoding`.
- **Suggested Fix:** In `StringEncoding.convert()`, throw `IllegalArgumentException` on `value == null` (matching `ArrayEncoding.convert()`) and check `type != null`. In `PrimitiveEncoding.convert()`, reject `value == null` and `VoidEncoding` with `IllegalArgumentException`.

#### 16. [Medium] TupleEncoding omits component encodings from equals() and hashCode()

- **Severity:** Medium
- **Category:** API Contract Violation
- **Location:** [`TupleEncoding.java:29-184`](permazen-encoding/src/main/java/io/permazen/encoding/TupleEncoding.java#L29-L184) (`permazen-encoding/src/main/java/io/permazen/encoding/TupleEncoding.java`)
- **Description:** `TupleEncoding` does not override `equals()` or `hashCode()`, inheriting `AbstractEncoding.equals()`/`hashCode()` which only compare class, `encodingId`, `typeToken`, `supportsNull()`, `hasPrefix0x00()`, and `hasPrefix0xff()` while ignoring `this.encodings`. Consequently, two `TupleEncoding` instances with different component encodings for the same Java type (e.g., `new Tuple2Encoding<>(new IntegerEncoding(null), new IntegerEncoding(null))` vs `new Tuple2Encoding<>(new IntegerEncoding(null), new UnsignedIntEncoding())`, or a tuple with a custom `Encoding<String>`) compare equal despite having incompatible binary formats and sort orders.
- **Suggested Fix:** Override `equals()` and `hashCode()` in `TupleEncoding` to include `this.encodings`.

#### 17. [Medium] TupleEncoding.toString() and fromString() fail on valid tuples containing null components

- **Severity:** Medium
- **Category:** Logic Bug
- **Location:** [`TupleEncoding.java:95-116,176-178`](permazen-encoding/src/main/java/io/permazen/encoding/TupleEncoding.java#L95-L116) (`permazen-encoding/src/main/java/io/permazen/encoding/TupleEncoding.java`)
- **Description:** `TupleEncoding.toString(T)` (lines 95-102, 176-178) calls `encoding.toString(encoding.validate(obj))` unconditionally for every tuple component, even when the component encoding supports null and the component value is `null`. Since `Encoding.toString()` forbids `null`, `TupleEncoding.toString()` throws `IllegalArgumentException("null value")` on any valid tuple containing a `null` component. Symmetrically, `TupleEncoding.fromString(String)` (lines 105-116) passes `elements[i]` (which is `null` when parsed from `"null"` by `ArrayEncoding.fromArrayString()`) directly to `encoding.fromString(null)`, throwing `IllegalArgumentException("null string")` even when the component encoding supports null.
- **Suggested Fix:** In `TupleEncoding.toString(Encoding<T>, Object)`, check `final T value = encoding.validate(obj); return value != null ? encoding.toString(value) : null;`. In `fromString()`, if `elements[i] == null`, verify `encoding.supportsNull()` (throwing `IllegalArgumentException` if not) and set `values[i] = null`.

#### 18. [Medium] VoidEncoding silently returns null and consumes 0 bytes, breaking PrimitiveWrapperEncoding<Void> on invalid input

- **Severity:** Medium
- **Category:** Logic Bug
- **Location:** [`VoidEncoding.java:29-40`](permazen-encoding/src/main/java/io/permazen/encoding/VoidEncoding.java#L29-L40) (`permazen-encoding/src/main/java/io/permazen/encoding/VoidEncoding.java`)
- **Description:** `VoidEncoding` does not support any values (`supportsNull() == false`), yet `read(InputStream)` returns `null` consuming 0 bytes, `write(OutputStream, Void)` silently succeeds without throwing `IllegalArgumentException`, and `skip(InputStream)` silently consumes 0 bytes (lines 29-40). Because `DefaultEncodingRegistry` registers `new PrimitiveWrapperEncoding<>(new VoidEncoding())` (which is a `NullSafeEncoding<Void>` with `inline = !inner.hasPrefix0xff() = true`), calling `read(input)` or `skip(input)` on `PrimitiveWrapperEncoding<Void>` with ANY byte other than `0xff` (e.g. `0x00`) causes `NullSafeEncoding` to reset the stream and delegate to `VoidEncoding.read()`/`skip()`, silently returning `null` while consuming 0 bytes instead of throwing `IllegalArgumentException` (which also causes an infinite loop/OOM in `ObjectArrayEncoding<Void>` on non-`0x00`/non-`0xff` bytes).
- **Suggested Fix:** Throw `IllegalArgumentException` in `VoidEncoding.read()`, `VoidEncoding.write()`, and `VoidEncoding.skip()` (after checking `input`/`output != null`), since `VoidEncoding` supports no values and `PrimitiveWrapperEncoding<Void>` handles the `0xff` null sentinel before delegating to `inner`.

#### 19. [Low] BigIntegerEncoding.readSigLen() accepts Long.MIN_VALUE as zero due to Math.abs overflow

- **Severity:** Low
- **Category:** Encoding/Ordering Bug
- **Location:** [`BigIntegerEncoding.java:91-95`](permazen-encoding/src/main/java/io/permazen/encoding/BigIntegerEncoding.java#L91-L95) (`permazen-encoding/src/main/java/io/permazen/encoding/BigIntegerEncoding.java`)
- **Description:** `BigIntegerEncoding.readSigLen()` validates the decoded `long sigLen` using `Preconditions.checkArgument(Math.abs(sigLen) <= MAX_NUM_BYTES, ...)` (line 93) and then casts `(int)sigLen`. Because `Math.abs(Long.MIN_VALUE)` overflows back to `Long.MIN_VALUE` (negative), it passes `<= MAX_NUM_BYTES` (`268435456`), and `(int)Long.MIN_VALUE` truncates to `0`. Thus corrupt input starting with the 9-byte `LongEncoder` encoding of `Long.MIN_VALUE` (`018000000000000076`) is silently decoded as `BigInteger.ZERO` by `read()` and silently accepted by `skip()` instead of throwing `IllegalArgumentException`.
- **Suggested Fix:** Replace `Math.abs(sigLen) <= MAX_NUM_BYTES` with `sigLen >= -MAX_NUM_BYTES && sigLen <= MAX_NUM_BYTES`.

#### 20. [Low] Missing null checks in write(), skip(), compare(), and constructors throw NullPointerException instead of IllegalArgumentException

- **Severity:** Low
- **Category:** NullPointerException
- **Location:** [`InetAddressEncoding.java:54-56`](permazen-encoding/src/main/java/io/permazen/encoding/InetAddressEncoding.java#L54-L56) (`permazen-encoding/src/main/java/io/permazen/encoding/InetAddressEncoding.java`)
- **Description:** Multiple encodings omit null argument checks mandated by `Encoding` Javadocs (which require `IllegalArgumentException`), throwing `NullPointerException` instead: (1) `write(OutputStream, null)` in `CharacterEncoding.java:45`, `FloatEncoding.java:45`, `DoubleEncoding.java:45`, `StringEncoding.java:73`, `InstantEncoding.java:45`, `BooleanArrayEncoding.java:76`, `CharacterArrayEncoding.java:43`, and `ObjectArrayEncoding.java:78`; (2) `skip(null)` in `Inet4AddressEncoding.java:37`, `Inet6AddressEncoding.java:37`, and `InetAddressEncoding.java:56`; (3) `compare(null, ...)` in non-null encodings (`ArrayEncoding.java:88`, `AbstractInetAddressEncoding.java:105`, `StringEncoding.java:164`, `BigDecimalEncoding.java:212`, `BigIntegerEncoding.java:111`, `BitSetEncoding.java:95`, `UUIDEncoding.java:75`, `DateEncoding.java:65`, `DurationEncoding.java:70`, `InstantEncoding.java:69`, `LocalDateEncoding.java:67`, `LocalDateTimeEncoding.java:73`, `LocalTimeEncoding.java:68`, `MonthDayEncoding.java:71`, `PeriodEncoding.java:71`, `YearEncoding.java:75`, `YearMonthEncoding.java:70`, `ZoneOffsetEncoding.java:71`, `UnsignedIntEncoding.java:70`); (4) constructors dereferencing nullable arguments before `Preconditions` checks in `Tuple2Encoding.java:33`, `Tuple3Encoding.java:34`, `Tuple4Encoding.java:36`, `Tuple5Encoding.java:37`, `ObjectArrayEncoding.java:48`, `StringConvertedEncoding.java:48`, `Concat3Encoding.java:54`, `Concat4Encoding.java:59`, and `Concat5Encoding.java:65`.
- **Suggested Fix:** Add `Preconditions.checkArgument(... != null, ...)` guards (and `AbstractEncoding.noNull(...)` in constructor `super(...)` expressions) in these methods to consistently throw `IllegalArgumentException` per the `Encoding` interface contract.

#### 21. [Low] UUIDEncoding.getFixedWidth() returns empty instead of 16

- **Severity:** Low
- **Category:** API Contract Violation
- **Location:** [`UUIDEncoding.java:98-101`](permazen-encoding/src/main/java/io/permazen/encoding/UUIDEncoding.java#L98-L101) (`permazen-encoding/src/main/java/io/permazen/encoding/UUIDEncoding.java`)
- **Description:** `UUIDEncoding` always encodes every `UUID` as exactly 16 bytes (`write()` writes two 8-byte longs and `skip()` calls `input.skipNBytes(16)`), yet `getFixedWidth()` returns `OptionalInt.empty()` instead of `OptionalInt.of(16)`, violating `Encoding.getFixedWidth()`'s contract for fixed-width encodings.
- **Suggested Fix:** Return `OptionalInt.of(16)` from `UUIDEncoding.getFixedWidth()`.

#### 22. [Low] UnsignedIntEncoding accepts negative values in validate(), fromString(), and toString() ✅

- **Severity:** Low
- **Category:** API Contract Violation
- **Location:** [`UnsignedIntEncoding.java:56-71`](permazen-encoding/src/main/java/io/permazen/encoding/UnsignedIntEncoding.java#L56-L71) (`permazen-encoding/src/main/java/io/permazen/encoding/UnsignedIntEncoding.java`)
- **Description:** `UnsignedIntEncoding` represents non-negative `int` values (and `write()` rejects negative values via `UnsignedIntEncoder.write()`), yet it does not override `validate(Object)`, does not check `>= 0` in `fromString()` or `toString()`, and throws `NullPointerException` on `compare(null, ...)`. Thus `validate(-1)` and `fromString("-1")` silently return `-1`, violating `Encoding.validate()` and `Encoding.fromString()` contracts and permitting invalid negative values until `write()` fails later.
- **Suggested Fix:** Override `validate(Object)` to reject values `< 0` with `IllegalArgumentException`, validate `>= 0` in `fromString()` and `toString()`, and add null checks in `compare()`.

### permazen-jsck

_14 finding(s): 2 Critical, 5 High, 5 Medium, 2 Low_

#### 1. [Critical] Multi-schema object validation scans object types repeatedly and validates objects against the wrong schema version

- **Severity:** Critical
- **Category:** Data Corruption / Schema Handling
- **Location:** [`Jsck.java:267-362`](permazen-jsck/src/main/java/io/permazen/jsck/Jsck.java#L267-L362) (`permazen-jsck/src/main/java/io/permazen/jsck/Jsck.java`)
- **Description:** JsckInfo.inventoryStorages() adds one ObjectType per (Schema, ObjType) pair to info.getStorages() (Storage/ObjectType do not override equals/hashCode). In Jsck.doCheck(), the object type loop (lines 268-362) neither deduplicates by storage ID (unlike the index loop at line 374) nor resolves the object's actual ObjType from its recorded schema. Line 329 resolves schema = info.getSchemaBundle().getSchema(schemaIndex), but line 359 ignores schema and calls objectType.validateObjectData(...) using the outer loop's objectType. In a multi-schema database where an object type changed fields or indexes across schemas, every object is scanned once per schema and validated against wrong schema versions—triggering the infinite loop on unknown fields (or deleting valid fields from other schema versions) and creating bogus default-value/composite index entries. It also fails to detect when an object's schemaIndex points to a valid schema that does not define that object type.
- **Suggested Fix:** Scan each distinct object type storage ID only once; for each object, look up the ObjType in the object's own schema via schema.getObjType(objectTypeStorageId) (treating UnknownTypeException as invalid object meta-data) and invoke validateObjectData() on the ObjectType corresponding to that (schema, ObjType).

#### 2. [Critical] Repairing invalid object flags or trailing meta-data overwrites object meta-data with schema index 0

- **Severity:** Critical
- **Category:** Data Corruption / Repair Bug
- **Location:** [`Jsck.java:338-347`](permazen-jsck/src/main/java/io/permazen/jsck/Jsck.java#L338-L347) (`permazen-jsck/src/main/java/io/permazen/jsck/Jsck.java`)
- **Description:** An object's meta-data value consists of Encodings.UNSIGNED_INT.encode(schemaIndex) (schemaIndex > 0) followed by an optional zero flags byte (see ObjInfo.java:42-51, 99-105). When schemaIndex is valid but the flags byte has invalid bits set or trailing garbage follows it, line 345 handles new InvalidValue(pair, ByteData.of(new byte[] { 0 })). In repair mode, this overwrites the object's meta-data with a single 0x00 byte (encoding schemaIndex = 0), destroying the object's schema index, breaking all subsequent reads with InvalidObjectVersionException, and causing the next Jsck run to delete the entire object.
- **Suggested Fix:** Replace ByteData.of(new byte[] { 0 }) with Encodings.UNSIGNED_INT.encode(schemaIndex) so the repaired meta-data preserves the valid schema index with an omitted zero flags byte (matching ObjInfo.write()).

#### 3. [High] Schema garbage collection iterates surviving entries instead of obsolete ones and omits table key prefixes

- **Severity:** High
- **Category:** Data Corruption / Logic Bug
- **Location:** [`Jsck.java:474-504`](permazen-jsck/src/main/java/io/permazen/jsck/Jsck.java#L474-L504) (`permazen-jsck/src/main/java/io/permazen/jsck/Jsck.java`)
- **Description:** When garbageCollectSchemas is enabled, lines 477-483 construct schemaBundle with all obsoleteSchemas removed—leaving only the surviving, in-use schemas and storage IDs. Lines 486-503 then iterate over schemaBundle (the surviving entries) instead of the removed entries (info.getSchemaBundle() minus schemaBundle). In addition, lines 487 and 497 build keys as Encodings.UNSIGNED_INT.encode(schemaIndex) and Encodings.UNSIGNED_INT.encode(storageId) without Layout.getSchemaTablePrefix() or Layout.getStorageIdTablePrefix(). Consequently, obsolete schema and storage ID entries are never removed, and unrelated unprefixed keys in the data keyspace (if any exist) are probed and forcibly deleted (force=true, even when repair=false).
- **Suggested Fix:** Iterate over entries present in info.getSchemaBundle() that are absent from the pruned schemaBundle, and construct their keys using Layout.buildTableKey(Layout.getSchemaTablePrefix(), schemaIndex) and Layout.buildTableKey(Layout.getStorageIdTablePrefix(), storageId).

#### 4. [High] Jsck.checkTable() mishandles trailing garbage in keys, has a format-string bug on index 0, and fails to remove null-overridden entries from itemMap

- **Severity:** High
- **Category:** Logic Bug / Override Handling
- **Location:** [`Jsck.java:530-603`](permazen-jsck/src/main/java/io/permazen/jsck/Jsck.java#L530-L603) (`permazen-jsck/src/main/java/io/permazen/jsck/Jsck.java`)
- **Description:** In Jsck.checkTable(), three bugs affect schema and storage ID table checking: (1) When a key has trailing garbage after a valid non-zero index (lines 533-537), index is already non-zero when the exception is caught, so if (index == 0) at line 550 is false; instead of removing the corrupt key as InvalidKey, checkTable() either aborts Jsck.check() by rethrowing the exception or consumes an override for index and writes the override value under the corrupt key with trailing garbage. (2) When index == 0 (lines 538-542), String.format passes keyName twice against "%s ... %d", throwing IllegalFormatConversionException and corrupting the detail message. (3) When applying remaining overrides with overrideItem == null and originalItem != null (lines 587-591), checkTable() never calls itemMap.remove(index), so the forcibly deleted schema/storage ID remains in itemMap and is still included in the SchemaBundle.
- **Suggested Fix:** Track key-validity with a boolean (e.g., keyValid) rather than index == 0 so trailing-garbage keys are always handled as InvalidKey; remove the duplicate keyName argument on line 541; and call itemMap.remove(index) on line 591 when forcibly removing an existing entry.

#### 5. [High] MapKeyIndex and MapValueIndex hardcode a single parent storage ID and key encoding for shared index storage IDs, deleting valid entries

- **Severity:** High
- **Category:** Data Corruption / Encoding Bug
- **Location:** [`MapValueIndex.java:16-49`](permazen-jsck/src/main/java/io/permazen/jsck/MapValueIndex.java#L16-L49) (`permazen-jsck/src/main/java/io/permazen/jsck/MapValueIndex.java`)
- **Description:** In Permazen 5, a map sub-field's SchemaId hashes only its parent's type (MF), parent name, and its own encoding (SimpleSchemaField.writeSchemaIdHashData), whereas the parent MapField's SchemaId hashes both key and value sub-fields (ComplexSchemaField.writeSchemaIdHashData). Thus two MapFields with the same name (across different object types or schemas) that share one sub-field encoding but differ in the other (e.g., Map<String, Integer> and Map<Long, Integer> with value indexed, or Map<String, Integer> and Map<String, Double> with key indexed) share the same sub-field index storage ID while having different parent MapField storage IDs (and different key encodings for MapValueIndex). Jsck.java:370-375 deduplicates Index instances by storage ID and keeps only one arbitrary MapKeyIndex/MapValueIndex with a single hardcoded parentField storage ID (and single keyEncoding in MapValueIndex). Valid index entries for the other MapField are therefore decoded with the wrong keyEncoding or looked up under the wrong parent storage ID and falsely deleted during repair.
- **Suggested Fix:** In MapKeyIndex and MapValueIndex (and Index validation generally), resolve the target object's actual ObjType from its ObjId and recorded schemaIndex to look up the object's actual parent MapField storage ID and keyEncoding, rather than assuming a single parentField/keyEncoding per index storage ID.

#### 6. [High] Uncaught IndexOutOfBoundsException on truncated keys or values crashes Jsck.check()

- **Severity:** High
- **Category:** Exception Handling / Encoding Bug
- **Location:** [`ObjectType.java:334-361`](permazen-jsck/src/main/java/io/permazen/jsck/ObjectType.java#L334-L361) (`permazen-jsck/src/main/java/io/permazen/jsck/ObjectType.java`)
- **Description:** In Permazen 5, Encoding.read(ByteData.Reader) (including Encodings.UNSIGNED_INT.read, Encodings.STRING.read, and all field encodings) and new ObjId(ByteData.Reader) throw IndexOutOfBoundsException on truncated input. While Storage.validateEncodedBytes() catches IndexOutOfBoundsException (lines 77-79), ten call sites in Jsck.java (lines 123, 203, 302, 318, 418, 433, 532) and ObjectType.java (lines 85, 272, 342) only catch IllegalArgumentException. Any truncated format version value, storage ID value, object meta-data value, schema index key, schema/storage-ID table key, object field key, list index key, or field value crashes Jsck.check() with an uncaught IndexOutOfBoundsException instead of reporting and repairing the corruption.
- **Suggested Fix:** Catch IndexOutOfBoundsException alongside IllegalArgumentException at all raw read() / new ObjId(reader) sites in Jsck.java and ObjectType.java, or delegate to Storage.validateEncodedBytes() / validateEncodedValue().

#### 7. [High] Infinite loop in ObjectType.validateObjectData() on invalid or unknown field storage ID

- **Severity:** High
- **Category:** Logic / Infinite Loop
- **Location:** [`ObjectType.java:72-103`](permazen-jsck/src/main/java/io/permazen/jsck/ObjectType.java#L72-L103) (`permazen-jsck/src/main/java/io/permazen/jsck/ObjectType.java`)
- **Description:** In ObjectType.validateObjectData(), entries are inspected via i.peek() (line 73). When decoding the field storage ID fails (lines 86-89), storageId <= 0 (lines 90-93), or this.schemaItem.getField(storageId) throws UnknownFieldException (lines 99-103), the loop reports an InvalidKey and executes continue without advancing the PeekingIterator via i.next(). Because Guava's PeekingIterator caches the peeked element even if issue.apply(kv) deletes the key from the KVStore, the loop re-processes the same KVPair indefinitely until maxIssues (default Long.MAX_VALUE) is reached.
- **Suggested Fix:** Call i.next() before each continue (lines 88, 92, and 102) so the invalid key is consumed from the iterator.

#### 8. [Medium] CompositeIndex omits validateObjectExists() and Index validation does not verify the object's type/schema owns the index

- **Severity:** Medium
- **Category:** Consistency Check Bug
- **Location:** [`CompositeIndex.java:19-35`](permazen-jsck/src/main/java/io/permazen/jsck/CompositeIndex.java#L19-L35) (`permazen-jsck/src/main/java/io/permazen/jsck/CompositeIndex.java`)
- **Description:** Unlike SimpleIndex.validateIndexEntryContent() (SimpleIndex.java:37), CompositeIndex.validateIndexEntryContent() never calls this.validateObjectExists(info, reader, id). If a deleted or non-existent object has an orphaned composite index entry whose field values are all default values, validateSimpleObjectField() reads null from the KVStore for each field, treats null as encoding.getDefaultValueBytes(), sees all fields match, and fails to detect or remove the orphaned composite index entry. More broadly, neither CompositeIndex nor SimpleIndex verifies that an existing object's actual (Schema, ObjType) defines/indexes the field or composite index, allowing spurious index entries for objects of unrelated types or schema versions (especially with default values or unindexed same-storage-ID fields) to pass undetected.
- **Suggested Fix:** Call this.validateObjectExists(info, reader, id) in CompositeIndex.validateIndexEntryContent(), and in Index subclasses verify that the referenced object's actual (Schema, ObjType) actually has the corresponding index enabled.

#### 9. [Medium] Object schema index check does not verify that the entry's schemaIndex matches the object's actual schemaIndex

- **Severity:** Medium
- **Category:** Consistency Check Bug
- **Location:** [`Jsck.java:440-453`](permazen-jsck/src/main/java/io/permazen/jsck/Jsck.java#L440-L453) (`permazen-jsck/src/main/java/io/permazen/jsck/Jsck.java`)
- **Description:** When checking the object schema index (lines 409-461), lines 440-442 only verify that kv.get(id.getBytes()) != null, without verifying that the schemaIndex encoded in the object's meta-data actually equals the schemaIndex in the schema index key. A corrupt or stale schema index entry pointing to an existing object under the wrong schemaIndex is neither detected nor repaired, and line 451 erroneously removes that schema from obsoleteSchemas, preventing garbage collection of unused schemas.
- **Suggested Fix:** When repairing (or whenever object meta-data is readable), decode the schemaIndex from kv.get(id.getBytes()) and reject the schema index entry if it does not match the key's schemaIndex.

#### 10. [Medium] Duplicate index issues in non-repair mode and clobbered simpleFieldValues on trailing-garbage key

- **Severity:** Medium
- **Category:** Logic Bug / Repair Bug
- **Location:** [`ObjectType.java:113-119, 145-149, 173-196`](permazen-jsck/src/main/java/io/permazen/jsck/ObjectType.java#L113-L119) (`permazen-jsck/src/main/java/io/permazen/jsck/ObjectType.java`)
- **Description:** Two related bugs occur in ObjectType.validateObjectData()/checkSimpleField(): (1) When an indexed simple field has an invalid value or explicitly stored default value, checkSimpleField() calls verifySimpleIndexEntry() for the default value (line 193) and returns null; because value == null, line 116 does not remove the field from indexedSimpleFieldsWithDefaultValues, so line 148 calls verifySimpleIndexEntry() a second time—reporting and double-counting the same MissingKey/InvalidValue issue twice in non-repair mode. (2) If a valid simple field key (id + fieldStorageId) is followed by a trailing-garbage key (id + fieldStorageId + extra), the second call to checkSimpleField() returns null (line 176) and line 115 executes simpleFieldValues.put(field.getName(), null), clobbering the valid field value; any composite index containing that field is then validated/repaired using the default value instead of the object's actual value.
- **Suggested Fix:** Only update simpleFieldValues when value != null (so a trailing-garbage key cannot overwrite a valid value already recorded), and remove the field from indexedSimpleFieldsWithDefaultValues whenever checkSimpleField() already verified its index entry (or defer all default-value index checks to line 145 instead of calling verifySimpleIndexEntry() in checkSimpleField() when value == null).

#### 11. [Medium] Repairing corrupt CounterField deletes the key instead of writing encodeCounter(0), breaking subsequent adjustCounter() calls

- **Severity:** Medium
- **Category:** Repair Bug / API Contract Violation
- **Location:** [`ObjectType.java:326-331`](permazen-jsck/src/main/java/io/permazen/jsck/ObjectType.java#L326-L331) (`permazen-jsck/src/main/java/io/permazen/jsck/ObjectType.java`)
- **Description:** Per KVStore.adjustCounter() and AbstractKVStore.java:106-119, adjusting a counter whose key is absent is undefined (and silently a no-op in AbstractKVStore), which is why Transaction.create() (Transaction.java:978-981) and schema migration (Transaction.java:1832) always initialize counter field keys with kv.encodeCounter(0). However, ObjectType.checkCounterField() handles a corrupt counter value via new InvalidValue(pair) (which sets newValue = null and deletes the key) rather than replacing it with info.getKVStore().encodeCounter(0), and validateObjectData() never checks for missing counter field keys. After repair, subsequent adjustCounterField() calls on that object silently fail to update the counter.
- **Suggested Fix:** Repair invalid counter field values with new InvalidValue(pair, info.getKVStore().encodeCounter(0)) and verify during validateObjectData() that every CounterField in the object's ObjType has a key present (adding encodeCounter(0) via MissingKey if absent).

#### 12. [Medium] ObjectType.validateSimpleFieldValue() bypasses encoding.write()/validate(), missing disallowed reference target types and non-canonical encodings

- **Severity:** Medium
- **Category:** Validation / Encoding Bug
- **Location:** [`ObjectType.java:334-361`](permazen-jsck/src/main/java/io/permazen/jsck/ObjectType.java#L334-L361) (`permazen-jsck/src/main/java/io/permazen/jsck/ObjectType.java`)
- **Description:** ObjectType.validateSimpleFieldValue() calls encoding.read(reader) directly instead of Storage.validateEncodedValue(reader, encoding). Because ReferenceEncoding enforces object type restrictions (checkAllowed()) only in write() and validate()—not in read(), which is inherited from NullSafeEncoding—corrupted reference fields or complex reference sub-fields pointing to an existing object of a disallowed ObjType pass validation undetected. Skipping round-trip re-encoding also fails to catch non-canonical binary encodings in simple fields, complex sub-fields, and list indexes (ObjectType.java:272).
- **Suggested Fix:** Use this.validateEncodedValue(reader, encoding) (which catches IndexOutOfBoundsException, checks round-trip canonical encoding, and invokes encoding.write() / ReferenceEncoding.checkAllowed()) in validateSimpleFieldValue(), and validateEncodedValue(keyReader, Encodings.UNSIGNED_INT) in checkListField().

#### 13. [Low] formatVersionOverride calls wrong InvalidValue constructor and deletes the format version key

- **Severity:** Low
- **Category:** Data Corruption / Repair Bug
- **Location:** [`Jsck.java:145-149`](permazen-jsck/src/main/java/io/permazen/jsck/Jsck.java#L145-L149) (`permazen-jsck/src/main/java/io/permazen/jsck/Jsck.java`)
- **Description:** When formatVersionOverride is set and differs from the database's current format version, line 147 creates new InvalidValue(formatVersionKey, newValue). That 2-argument constructor is InvalidValue(ByteData key, ByteData oldValue), which sets newValue = null. Applying the issue therefore calls kvstore.remove(formatVersionKey), deleting the Permazen signature/format version key instead of updating it to newValue. In addition, info.setFormatVersion(formatVersionOverride) is never called on this branch. (Note: currently latent/unreachable in Permazen 5.3.0 because Layout.CURRENT_FORMAT_VERSION == Layout.FORMAT_VERSION_1 == 1, so any valid non-zero formatVersionOverride equals 1 and any non-1 database value takes the catch branch at line 150.)
- **Suggested Fix:** Use the 3-argument constructor new InvalidValue(formatVersionKey, val, newValue) and call info.setFormatVersion(formatVersionOverride).

#### 14. [Low] Format-string bugs in MapValueIndex, Issue.setDetail(ObjId, ...), and Jsck format-version check

- **Severity:** Low
- **Category:** Bug / Format String Error
- **Location:** [`MapValueIndex.java:40-42`](permazen-jsck/src/main/java/io/permazen/jsck/MapValueIndex.java#L40-L42) (`permazen-jsck/src/main/java/io/permazen/jsck/MapValueIndex.java`)
- **Description:** Multiple format-string bugs corrupt diagnostic issue messages: (1) MapValueIndex.java:40-42 calls String.format("object %s %s value index does not contain indexed value %s key %s", id, this.parentField, Jsck.ds(indexKeyValue)) with 4 format specifiers and only 3 arguments (missing Jsck.ds(indexValue)), throwing MissingFormatArgumentException (a subclass of IllegalArgumentException) which Jsck.java:387 catches and turns into the detail message "Format specifier '%s'". (2) Issue.java:106-108 defines setDetail(ObjId, String, Object...) as this.setDetail("for object %s: ", id, String.format(format, args)), omitting the trailing %s and silently discarding the formatted message for all callers (ObjectType.java:87, 91, 100). (3) Jsck.java:131 logs info.getFormatVersion() before info.setFormatVersion(formatVersion) on line 133, always printing 0 instead of formatVersion.
- **Suggested Fix:** Pass Jsck.ds(indexValue) before Jsck.ds(indexKeyValue) in MapValueIndex.java:42; add the missing %s in Issue.java:107 ("for object %s: %s"); and pass formatVersion instead of info.getFormatVersion() in Jsck.java:131.

### permazen-kv

_42 finding(s): 4 Critical, 14 High, 18 Medium, 6 Low_

#### 1. [Critical] MutableView.RangeIterator fails to reopen underlying iterator after rebase when kviter is null, silently missing keys

- **Severity:** Critical
- **Category:** Transaction/MVCC Bug
- **Location:** [`MutableView.java:498-505`](permazen-kv/src/main/java/io/permazen/kv/mvcc/MutableView.java#L498-L505) (`permazen-kv/src/main/java/io/permazen/kv/mvcc/MutableView.java`)
- **Description:** In MutableView.RangeIterator.findNext(), line 499 checks `if (this.kviter != null && this.kv != MutableView.this.kv)` before reopening the underlying KVStore iterator after a rebase (`setKVStore()`). If `this.kviter` was already exhausted and closed (`this.kviter == null`) on an earlier step while `writes.getPuts()` still had keys ahead in the range, `recordReads()` (line 624) only recorded reads up to the returned put key rather than the rest of the range. When another transaction commits a new key in the unrecorded remainder of the range, SnapshotKVDatabase sees no conflict and rebases the transaction onto the new snapshot via `victim.view.setKVStore(newSnapshot)`. On the subsequent `findNext()` call, because `this.kviter` is null, line 499 is skipped and no iterator is opened on the new snapshot. The range scan silently omits the newly committed key while still recording that range as read and allowing commit, violating MVCC linearizability/serializability (and contradicting `get()` in the same transaction). It also defeats fail-fast invalidation when SnapshotKVDatabase calls `victim.view.setKVStore(victim)` on a conflicted transaction.
- **Suggested Fix:** Change line 499 to `if (this.kv != MutableView.this.kv)` so the underlying iterator is reopened from `this.cursor` to `this.limit` on the new KVStore even if the previous `kviter` had reached its end. Also update `RangeIterator.close()` (lines 667-670) to set `this.finished = true; this.next = null; this.putnext = null;` so a closed iterator will never reopen on rebase.

#### 2. [Critical] AbstractKVNavigableSet.pollFirst()/pollLast() bypass remove() and directly delete raw KVStore keys

- **Severity:** Critical
- **Category:** Logic Bug
- **Location:** [`AbstractKVNavigableSet.java:199-219`](permazen-kv/src/main/java/io/permazen/kv/util/AbstractKVNavigableSet.java#L199-L219) (`permazen-kv/src/main/java/io/permazen/kv/util/AbstractKVNavigableSet.java`)
- **Description:** AbstractKVNavigableSet.pollFirst() (lines 199-208) and pollLast() (lines 210-219) directly invoke this.kv.remove(key) instead of delegating to this.remove(elem), contradicting the class Javadoc which specifies a read-only base implementation where mutable subclasses implement remove(). This has three severe consequences: (1) On read-only subclasses (e.g., permazen-core IndexSet or read-only AbstractKVNavigableMap.KeySet), pollFirst()/pollLast() silently delete raw keys from the underlying KVStore instead of throwing UnsupportedOperationException, corrupting database indexes. (2) On mutable subclasses that override remove() to maintain invariants (e.g., permazen-core JSSet, which updates secondary indexes and @OnChange listeners, ObjTypeSet, which invokes Transaction.delete(ObjId), and JSMap.navigableKeySet()), pollFirst()/pollLast() completely bypass remove(), causing silent database/index corruption. (3) In prefixMode (such as ObjTypeSet), multiple KVStore keys share an element's prefix; removing only a single backing key leaves remaining keys for that element intact (e.g., deleting only an object's header or a single field key).
- **Suggested Fix:** Delegate element removal in pollFirst() and pollLast() to this.remove(elem) (or remove the overrides so AbstractNavigableSet.pollFirst()/pollLast() execute via iterator().remove(), which already delegates to this.remove(value)).

#### 3. [Critical] PrefixKVStore does not override apply(Mutations), applying unprefixed mutations to the containing KVStore

- **Severity:** Critical
- **Category:** Logic Bug
- **Location:** [`PrefixKVStore.java:20-114`](permazen-kv/src/main/java/io/permazen/kv/util/PrefixKVStore.java#L20-L114) (`permazen-kv/src/main/java/io/permazen/kv/util/PrefixKVStore.java`)
- **Description:** PrefixKVStore extends ForwardingKVStore and overrides get, getAtLeast, getAtMost, getRange, put, remove, removeRange, and adjustCounter to prepend this.keyPrefix, but fails to override apply(Mutations). It therefore inherits ForwardingKVStore.apply(Mutations) (ForwardingKVStore.java:78-81), which passes the unprefixed Mutations directly to this.delegate().apply(mutations). Calling apply(Mutations) on a PrefixKVStore or PrefixKVTransaction applies raw unprefixed removeRanges (e.g., KeyRange.FULL wipes the entire containing KVStore outside the prefix), writes unprefixed keys into the root namespace, and adjusts unprefixed counters, causing silent data loss and cross-prefix corruption.
- **Suggested Fix:** Override apply(Mutations) in PrefixKVStore to either delegate to KVStore.super.apply(mutations) (so each operation passes through PrefixKVStore's prefixing methods) or wrap mutations in a prefix-translating Mutations view before calling this.delegate().apply(...).

#### 4. [Critical] XXE vulnerability in XMLSerializer.read(InputStream)

- **Severity:** Critical
- **Category:** Security
- **Location:** [`XMLSerializer.java:85-88`](permazen-kv/src/main/java/io/permazen/kv/util/XMLSerializer.java#L85-L88) (`permazen-kv/src/main/java/io/permazen/kv/util/XMLSerializer.java`)
- **Description:** XMLSerializer.read(InputStream) calls XMLInputFactory.newFactory().createXMLStreamReader(input) with default StAX factory settings, leaving DTD processing (XMLInputFactory.SUPPORT_DTD) and external entity resolution (XMLInputFactory.IS_SUPPORTING_EXTERNAL_ENTITIES) enabled. Parsing untrusted XML input allows XML External Entity (XXE) injection (SSRF, out-of-band or error-based local file exfiltration, and Billion Laughs entity expansion DoS). Additionally, the created XMLStreamReader is never closed (closing it releases StAX internal buffers without closing the underlying InputStream).
- **Suggested Fix:** Configure the XMLInputFactory with factory.setProperty(XMLInputFactory.SUPPORT_DTD, false) and factory.setProperty(XMLInputFactory.IS_SUPPORTING_EXTERNAL_ENTITIES, false) before creating the XMLStreamReader, and close the XMLStreamReader in a finally block.

#### 5. [High] KeyFilterUtil.seek() mishandles empty ByteData (+infinity) in best during seekLower(), causing UnionKeyFilter to skip keys

- **Severity:** High
- **Category:** Logic Bug
- **Location:** [`KeyFilterUtil.java:123-149`](permazen-kv/src/main/java/io/permazen/kv/KeyFilterUtil.java#L123-L149) (`permazen-kv/src/main/java/io/permazen/kv/KeyFilterUtil.java`)
- **Description:** In KeyFilterUtil.seek() (lines 123-149), when !seekHigher (i.e., seekLower()), the KeyFilter contract defines ByteData.empty() as positive infinity (greater than all byte[] keys). Line 141 computes `final int diff = (!seekHigher && next.isEmpty()) ? 1 : next.compareTo(best);`, which handles next.isEmpty() as +infinity, but fails to handle best.isEmpty() as +infinity. When UnionKeyFilter.seekLower(ByteData.empty()) (seekHigher=false, preferHigher=true) runs and an earlier filter returns ByteData.empty() (+infinity) while a later filter returns a finite non-empty key k, next.compareTo(best) evaluates k.compareTo(empty) > 0 and overwrites best (+infinity) with k. This violates the KeyFilter.seekLower() contract (returning a bound lower than keys contained in the union) and causes callers like AbstractKVNavigableSet.initialBounds() to skip all keys >= k. Similarly, in IntersectionKeyFilter.seekLower(ByteData.empty()), best=empty is not tightened to k.
- **Suggested Fix:** Handle both next.isEmpty() and best.isEmpty() as positive infinity when !seekHigher: `final int diff = !seekHigher && next.isEmpty() ? (best.isEmpty() ? 0 : 1) : !seekHigher && best.isEmpty() ? -1 : next.compareTo(best);`.

#### 6. [High] BranchedKVTransaction.setReadOnly(boolean) ignores parameter and violates KVTransaction read-only contract

- **Severity:** High
- **Category:** API Contract Violation
- **Location:** [`BranchedKVTransaction.java:316-326, 195-217`](permazen-kv/src/main/java/io/permazen/kv/mvcc/BranchedKVTransaction.java#L316-L326) (`permazen-kv/src/main/java/io/permazen/kv/mvcc/BranchedKVTransaction.java`)
- **Description:** `BranchedKVTransaction.setReadOnly(boolean readOnly)` completely ignores its `readOnly` parameter and unconditionally calls `this.view.setReadOnly()`. Calling `setReadOnly(false)` therefore permanently locks the transaction into read-only mode so all subsequent writes fail with `IllegalStateException`. Moreover, this violates `KVTransaction.setReadOnly(boolean)`, which states that read-only transactions allow mutations whose changes are discarded on `commit()`: here, mutations attempted after `setReadOnly(true)` throw `IllegalStateException`, while mutations performed *before* `setReadOnly(true)` are still applied to the underlying database in `commit()` (line 211 calls `this.view.getWrites().applyTo(tx)` unconditionally).
- **Suggested Fix:** Add a `private boolean readOnly` field to `BranchedKVTransaction` (matching `SnapshotKVTransaction`). Have `isReadOnly()` return `this.readOnly` and `setReadOnly(boolean readOnly)` update `this.readOnly = readOnly` (without calling `this.view.setReadOnly()`). In `commit()`, only invoke `this.view.getWrites().applyTo(tx)` when `!this.readOnly`.

#### 7. [High] BranchedKVTransaction.checkForConflicts() unconditionally throws NullPointerException

- **Severity:** High
- **Category:** NullPointerException
- **Location:** [`BranchedKVTransaction.java:375-381, 404-410`](permazen-kv/src/main/java/io/permazen/kv/mvcc/BranchedKVTransaction.java#L375-L381) (`permazen-kv/src/main/java/io/permazen/kv/mvcc/BranchedKVTransaction.java`)
- **Description:** `BranchedKVTransaction.checkForConflicts()` (lines 375-381) calls `this.tx(...)` passing `null` for both `onSuccess` and `onFailure`. Inside `tx()` (lines 404-410), the `finally` block unconditionally executes `(success ? onSuccess : onFailure).run();`. Consequently, every invocation of `checkForConflicts()` unconditionally throws `NullPointerException`—both when no conflicts exist and when a `TransactionConflictException` is thrown (in which case the `NullPointerException` replaces and suppresses the `TransactionConflictException`).
- **Suggested Fix:** Check the selected callback for null in `tx()` before invoking it: `final Runnable callback = success ? onSuccess : onFailure; if (callback != null) callback.run();`.

#### 8. [High] Reads.readOnlySnapshot() unconditionally throws ClassCastException

- **Severity:** High
- **Category:** Logic Bug
- **Location:** [`Reads.java:233-236`](permazen-kv/src/main/java/io/permazen/kv/mvcc/Reads.java#L233-L236) (`permazen-kv/src/main/java/io/permazen/kv/mvcc/Reads.java`)
- **Description:** `Reads.readOnlySnapshot()` overrides `KeyRanges.readOnlySnapshot()` and performs `(Reads)super.readOnlySnapshot()`. However, `KeyRanges.readOnlySnapshot()` (KeyRanges.java:831-835) returns `new KeyRanges(new ImmutableNavigableSet<>(this.ranges))` whenever `this.ranges` is not already an `ImmutableNavigableSet`. Because all `Reads` constructors initialize `this.ranges` to a mutable `TreeSet`, `super.readOnlySnapshot()` always returns a `KeyRanges` instance rather than a `Reads` instance, causing `Reads.readOnlySnapshot()` to unconditionally throw `ClassCastException` on every call.
- **Suggested Fix:** Update `KeyRanges.readOnlySnapshot()` to clone via `super.clone()` (preserving the runtime subclass like `KeyRanges.clone()` does) and set `clone.ranges = new ImmutableNavigableSet<>(this.ranges); clone.lastContainingKeyRange = null;`, or expose a protected `KeyRanges(NavigableSet<KeyRange>)` constructor used by `Reads.readOnlySnapshot()`.

#### 9. [High] Deadlock via lock-order inversion when SnapshotKVDatabase sets victim.view.setKVStore(victim)

- **Severity:** High
- **Category:** Concurrency/Race Condition
- **Location:** [`SnapshotKVDatabase.java:408-412`](permazen-kv/src/main/java/io/permazen/kv/mvcc/SnapshotKVDatabase.java#L408-L412) (`permazen-kv/src/main/java/io/permazen/kv/mvcc/SnapshotKVDatabase.java`)
- **Description:** SnapshotKVDatabase and SnapshotKVTransaction document and rely on the locking order `(1) SnapshotKVTransaction -> (2) SnapshotKVDatabase -> (3) MutableView` (SnapshotKVDatabase.java:58, SnapshotKVTransaction.java:36). However, when `SnapshotKVDatabase.doCommit()` invalidates a conflicting transaction `victim`, line 411 executes `victim.view.setKVStore(victim)`. This causes subsequent operations that already hold `victim.view` (lock 3)—such as an open `MutableView.RangeIterator.findNext()` (MutableView.java:496-505) or a `MutableView.get()` call (MutableView.java:168-180) that already returned from `ForwardingKVStore.delegate()`—to call `victim.getRange()` / `victim.get()`, which invokes `synchronized KVStore delegate()` on `victim` (lock 1, SnapshotKVTransaction.java:125). If another thread simultaneously calls `victim.readOnlySnapshot()` (SnapshotKVTransaction.java:195-204), acquires `victim` (lock 1), passes `checkAlive()` just before `doCommit()` sets `victim.error`, and then tries to acquire `synchronized (this.view)` (lock 3), the two threads permanently deadlock (AB-BA lock-order inversion).
- **Suggested Fix:** Do not pass `victim` itself to `victim.view.setKVStore(...)`. Instead, install a lightweight failing `KVStore` stub whose methods directly throw `victim.error.duplicate()` (or a `StaleKVTransactionException`) without acquiring `victim`'s monitor.

#### 10. [High] SnapshotKVTransaction timeout in checkAlive() violates invariant, leaks transaction in kvdb.transactions, and triggers AssertionError on subsequent commits

- **Severity:** High
- **Category:** Transaction/MVCC Bug
- **Location:** [`SnapshotKVTransaction.java:262-280`](permazen-kv/src/main/java/io/permazen/kv/mvcc/SnapshotKVTransaction.java#L262-L280) (`permazen-kv/src/main/java/io/permazen/kv/mvcc/SnapshotKVTransaction.java`)
- **Description:** `SnapshotKVTransaction` maintains the invariant `if error != null, then !db.transactions.contains(this)` (line 46), which `SnapshotKVDatabase.doCommit()` asserts at line 387 (`assert victim.error == null;`). However, when a transaction times out in `checkAlive()` (lines 263-273), it sets `this.error = new KVTransactionTimeoutException(...)` under `synchronized (this.kvdb)` without removing `this` from `this.kvdb.transactions` or closing the transaction. When called from `delegate()`, `watchKey()`, or `readOnlySnapshot()` (none of which catch and roll back), this causes: (1) an `AssertionError` in `SnapshotKVDatabase.doCommit()` on the next write commit by any other transaction—after `kvstore.apply(txWrites, true)` has already persisted writes, aborting rebasing, snapshot cleanup (`oldSnapshot.unref()`), and key watches; (2) without `-ea`, a permanent memory leak if the caller relies on `KVTransaction`'s implicit rollback contract and does not explicitly call `rollback()`, because `kvdb.transactions` retains a strong reference to `this` indefinitely; and (3) a race window even during `commit()` between line 271 and `rollback()` where another committing thread observes `victim.error != null` in `this.transactions`.
- **Suggested Fix:** When setting `this.error` on timeout inside `synchronized (this.kvdb)` in `checkAlive()`, atomically remove `this` from `this.kvdb.transactions` (e.g., via a package-private `this.kvdb.timeout(this, error)` helper that sets `this.error`, removes `this` from `transactions`, and swaps `this.view` to a failing stub) and mark `this.closed.set(true)` so the transaction is implicitly rolled back per `KVTransaction`'s contract.

#### 11. [High] AbstractKVNavigableMap.isWithinLowerBound()/isWithinUpperBound() ignore reversed ordering, breaking navigation methods on descendingMap()

- **Severity:** High
- **Category:** Logic Bug
- **Location:** [`AbstractKVNavigableMap.java:264-284`](permazen-kv/src/main/java/io/permazen/kv/util/AbstractKVNavigableMap.java#L264-L284) (`permazen-kv/src/main/java/io/permazen/kv/util/AbstractKVNavigableMap.java`)
- **Description:** AbstractKVNavigableMap.isWithinLowerBound(K) (lines 264-273) and isWithinUpperBound(K) (lines 275-284) compare encoded keys against this.keyRange.getMin() (>= 0) and this.keyRange.getMax() (< 0) without checking this.reversed. Because this.keyRange is not reversed on descendingMap() views, lowerEntry(), lowerKey(), floorEntry(), floorKey(), ceilingEntry(), ceilingKey(), higherEntry(), and higherKey() return incorrect results (returning null for valid in-range matches or returning out-of-order entries when bounds is unbounded) on any reversed AbstractKVNavigableMap that has a keyRange.
- **Suggested Fix:** Account for this.reversed: in isWithinLowerBound(), check KeyRange.compare(key, this.keyRange.getMax()) < 0 when reversed (else >= min); in isWithinUpperBound(), check KeyRange.compare(key, this.keyRange.getMin()) >= 0 when reversed (else < max).

#### 12. [High] AbstractKVNavigableSet.isWithinLowerBound()/isWithinUpperBound() ignore reversed ordering, breaking lower/floor/ceiling/higher on descendingSet()

- **Severity:** High
- **Category:** Logic Bug
- **Location:** [`AbstractKVNavigableSet.java:368-388`](permazen-kv/src/main/java/io/permazen/kv/util/AbstractKVNavigableSet.java#L368-L388) (`permazen-kv/src/main/java/io/permazen/kv/util/AbstractKVNavigableSet.java`)
- **Description:** AbstractKVNavigableSet.isWithinLowerBound(E) (lines 368-377) always compares the encoded element against this.keyRange.getMin() (>= 0) and isWithinUpperBound(E) (lines 379-388) always compares against this.keyRange.getMax() (< 0), ignoring this.reversed. Because this.keyRange is never reversed while bounds and comparator() are reversed on descendingSet() views, the keyRange check is backwards whenever this.reversed is true. For any reversed set with a keyRange (e.g., descendingSet() of a prefix-scoped set, subSet/headSet/tailSet, or Permazen index/field set): calling higher()/ceiling() with a key below the reversed lower bound (i.e., > keyRange.max) fails isWithinUpperBound() and erroneously returns null, calling lower()/floor() with a key above the reversed upper bound (i.e., < keyRange.min) fails isWithinLowerBound() and erroneously returns null, and when bounds is unbounded (such as constructors taking only keyRange), higher()/lower() can even return elements on the wrong side of the query key.
- **Suggested Fix:** Account for this.reversed in both methods: in isWithinLowerBound(), return this.reversed ? KeyRange.compare(key, this.keyRange.getMax()) < 0 : KeyRange.compare(key, this.keyRange.getMin()) >= 0; in isWithinUpperBound(), return this.reversed ? KeyRange.compare(key, this.keyRange.getMin()) >= 0 : KeyRange.compare(key, this.keyRange.getMax()) < 0.

#### 13. [High] AbstractKVNavigableSet.buildKeyRange() throws IllegalArgumentException on valid empty subSet(x, false, x, false)

- **Severity:** High
- **Category:** Logic Bug
- **Location:** [`AbstractKVNavigableSet.java:495-533`](permazen-kv/src/main/java/io/permazen/kv/util/AbstractKVNavigableSet.java#L495-L533) (`permazen-kv/src/main/java/io/permazen/kv/util/AbstractKVNavigableSet.java`)
- **Description:** AbstractKVNavigableSet.buildKeyRange(Bounds<E>) omits the inverted-range clamp that exists in AbstractKVNavigableMap.buildKeyRange() (AbstractKVNavigableMap.java:438-441). When a valid empty sub-set such as set.subSet(x, false, x, false) is created, newMinKey is computed as ByteUtil.getNextKey(encodedX) (or getKeyAfterPrefix in prefixMode, strictly greater than encodedX) while newMaxKey is encodedX. Line 532 passes newMinKey > newMaxKey directly to new KeyRange(newMinKey, newMaxKey), which throws IllegalArgumentException.
- **Suggested Fix:** Before constructing KeyRange on line 532, normalize inverted bounds just like AbstractKVNavigableMap.buildKeyRange(): if (newMinKey == null) newMinKey = ByteData.empty(); else if (newMaxKey != null && newMinKey.compareTo(newMaxKey) > 0) newMaxKey = newMinKey;

#### 14. [High] KVNavigableMap.clear() causes guaranteed StackOverflowError via mutual recursion

- **Severity:** High
- **Category:** Logic Bug
- **Location:** [`KVNavigableMap.java:110-113`](permazen-kv/src/main/java/io/permazen/kv/util/KVNavigableMap.java#L110-L113) (`permazen-kv/src/main/java/io/permazen/kv/util/KVNavigableMap.java`)
- **Description:** KVNavigableMap.clear() calls this.navigableKeySet().clear(). Because KVNavigableMap inherits AbstractKVNavigableMap.navigableKeySet(), this returns an AbstractKVNavigableMap.KeySet instance whose clear() method (AbstractKVNavigableMap.java:468-471) calls AbstractKVNavigableMap.this.clear(), recursing immediately back into KVNavigableMap.clear(). Every invocation of clear() on KVNavigableMap—or on its keySet(), navigableKeySet(), entrySet(), or values() views—unconditionally throws StackOverflowError.
- **Suggested Fix:** Implement KVNavigableMap.clear() directly just like KVNavigableSet.clear(): check if (this.keyFilter != null) throw new UnsupportedOperationException(...), then call this.kv.removeRange(minKey, maxKey) using this.keyRange.

#### 15. [High] KVNavigableSet.createBounds() creates invalid null EXCLUSIVE upper bound (NPE) for unbounded KeyRanges and ignores reversed flag

- **Severity:** High
- **Category:** NullPointerException
- **Location:** [`KVNavigableSet.java:64-66, 130-132`](permazen-kv/src/main/java/io/permazen/kv/util/KVNavigableSet.java#L64-L66) (`permazen-kv/src/main/java/io/permazen/kv/util/KVNavigableSet.java`)
- **Description:** KVNavigableSet.createBounds(KeyRange) (lines 130-132, also invoked by KVNavigableMap constructor at KVNavigableMap.java:65) constructs new Bounds<>(keyRange.getMin(), keyRange.getMax()), which always sets upperBoundType to BoundType.EXCLUSIVE even when keyRange.getMax() is null (meaning no upper bound, e.g., KeyRange.FULL, new KVNavigableSet(kv, ByteData.empty()), new KVNavigableSet(kv, ByteData.of(0xff)), or the equivalent KVNavigableMap constructors). Any subsequent bounds check (lower, floor, ceiling, higher, headSet, tailSet, subSet, and map equivalents) compares against null via ByteData.compareTo(null) and throws NullPointerException. In addition, when the protected 4-arg constructors KVNavigableSet(kv, reversed, keyRange, keyFilter) or KVNavigableMap(kv, reversed, keyRange, keyFilter) are called with reversed=true and non-null keyRange, the created Bounds are not reversed to match the reversed comparator.
- **Suggested Fix:** Pass BoundType.NONE when keyRange.getMax() == null, and reverse the Bounds when reversed is true: Bounds<ByteData> b = new Bounds<>(keyRange.getMin(), BoundType.INCLUSIVE, keyRange.getMax(), keyRange.getMax() != null ? BoundType.EXCLUSIVE : BoundType.NONE); return reversed ? b.reverse() : b;

#### 16. [High] KeyWatchTracker.close() discards failAll() notifications via shutdownNow(), hanging callers awaiting watch futures

- **Severity:** High
- **Category:** Concurrency/Race Condition
- **Location:** [`KeyWatchTracker.java:361-369`](permazen-kv/src/main/java/io/permazen/kv/util/KeyWatchTracker.java#L361-L369) (`permazen-kv/src/main/java/io/permazen/kv/util/KeyWatchTracker.java`)
- **Description:** KeyWatchTracker.close() calls this.failAll(new Exception("key watch tracker closed")) on line 362, which asynchronously submits future.setException(e) tasks to the single-threaded this.notifyExecutor, and then immediately calls this.notifyExecutor.shutdownNow() on line 363. ExecutorService.shutdownNow() drains and discards all queued tasks that have not yet started (ignoring the returned List<Runnable>). Consequently, most outstanding key watch futures never have setException() invoked and remain permanently incomplete, causing callers blocked in Future.get() to hang indefinitely.
- **Suggested Fix:** Call this.notifyExecutor.shutdown() instead of shutdownNow() so queued failAll() notifications actually execute, wait with awaitTermination(...), and only call shutdownNow() if termination times out (or directly invoke setException() on remaining drained tasks).

#### 17. [High] PrefixKVTransaction.watchKey() throws NullPointerException when created directly from a KVTransaction

- **Severity:** High
- **Category:** NullPointerException
- **Location:** [`PrefixKVTransaction.java:86-90`](permazen-kv/src/main/java/io/permazen/kv/util/PrefixKVTransaction.java#L86-L90) (`permazen-kv/src/main/java/io/permazen/kv/util/PrefixKVTransaction.java`)
- **Description:** PrefixKVTransaction.watchKey(ByteData key) computes the prefixed key using this.db.getKeyPrefix().concat(key) on line 89. However, this.db is null whenever PrefixKVTransaction is constructed via the public constructor PrefixKVTransaction(KVTransaction tx, ByteData keyPrefix) (lines 39-41), causing an immediate NullPointerException on every watchKey() call.
- **Suggested Fix:** Replace this.db.getKeyPrefix() with this.getKeyPrefix() (inherited from PrefixKVStore), matching readOnlySnapshot() on line 115.

#### 18. [High] UnmodifiableKVStore allows mutations via apply(Mutations) and getRange(...).remove()

- **Severity:** High
- **Category:** API Contract Violation
- **Location:** [`UnmodifiableKVStore.java:19-60`](permazen-kv/src/main/java/io/permazen/kv/util/UnmodifiableKVStore.java#L19-L60) (`permazen-kv/src/main/java/io/permazen/kv/util/UnmodifiableKVStore.java`)
- **Description:** UnmodifiableKVStore extends ForwardingKVStore and overrides put(), remove(), removeRange(), and adjustCounter() to throw UnsupportedOperationException, but fails to override apply(Mutations) and getRange(ByteData, ByteData, boolean). As a result: (1) calling unmodifiableKVStore.apply(mutations) forwards directly to this.delegate().apply(mutations) and mutates the underlying KVStore (violating both UnmodifiableKVStore's contract and KVStore.apply()'s documented UnsupportedOperationException); (2) calling unmodifiableKVStore.getRange(...).remove() directly removes keys from the underlying KVStore via the delegate's mutable iterator.
- **Suggested Fix:** Override apply(Mutations) to throw UnsupportedOperationException("KVStore is read-only"), and override getRange(ByteData, ByteData, boolean) to wrap the delegate's iterator with CloseableIterator.wrap(Iterators.unmodifiableIterator(i), i).

#### 19. [Medium] KeyRange.overlaps() returns true when an empty KeyRange lies inside another KeyRange

- **Severity:** Medium
- **Category:** Logic Bug
- **Location:** [`KeyRange.java:136-139`](permazen-kv/src/main/java/io/permazen/kv/KeyRange.java#L136-L139) (`permazen-kv/src/main/java/io/permazen/kv/KeyRange.java`)
- **Description:** KeyRange.overlaps(KeyRange) checks `KeyRange.compare(this.min, range.max) < 0 && KeyRange.compare(range.min, this.max) < 0` without checking whether either range is empty. If an empty range [k, k) lies strictly inside a non-empty range [a, b) (a < k < b), both `[a, b).overlaps([k, k))` and `[k, k).overlaps([a, b))` erroneously return true, contradicting the contract ("there exists at least one byte[] key that both ranges have in common").
- **Suggested Fix:** Check `!this.isEmpty() && !range.isEmpty()` before comparing endpoints.

#### 20. [Medium] KeyRanges deserialization accepts unbounded [min, null) on non-final ranges, corrupting the disjoint invariant

- **Severity:** Medium
- **Category:** Encoding/Ordering Bug
- **Location:** [`KeyRanges.java:180-199, 723-767`](permazen-kv/src/main/java/io/permazen/kv/KeyRanges.java#L180-L199) (`permazen-kv/src/main/java/io/permazen/kv/KeyRanges.java`)
- **Description:** KeyRanges.serialize() encodes an unbounded final range [min, null) on the wire as [min, min). However, both KeyRanges(InputStream, boolean) (lines 185-191) and KeyRanges.deserializeIterator(InputStream) (lines 741-754) map any range with min.equals(max) to [min, null) without checking that it is the final range (i == count - 1 / remain == 1), and then set prev = max (non-null). Malformed or untrusted input with count >= 2 where range 0 has min == max (e.g., [01, 01] -> [01, null)) and range 1 has [02, 03] passes `min.compareTo(prev) > 0`, producing overlapping ranges. With assertions enabled this triggers AssertionError in checkMinimal(); with assertions disabled it constructs a corrupted KeyRanges instance violating all minimal/disjoint invariants.
- **Suggested Fix:** In both KeyRanges(InputStream, boolean) and deserializeIterator(), validate that if min.equals(max), this must be the final range (i == count - 1 / this.remain == 1), otherwise throw IllegalArgumentException("invalid input").

#### 21. [Medium] KeyRanges.intersects(KeyRange) returns true for an empty KeyRange inside a contained range

- **Severity:** Medium
- **Category:** Logic Bug
- **Location:** [`KeyRanges.java:409-429`](permazen-kv/src/main/java/io/permazen/kv/KeyRanges.java#L409-L429) (`permazen-kv/src/main/java/io/permazen/kv/KeyRanges.java`)
- **Description:** KeyRanges.intersects(KeyRange) does not check `if (range.isEmpty()) return false;`. When this instance contains a range [a, b) and range is an empty KeyRange [k, k) with a < k < b, `this.ranges.lower(searchKey)` returns [a, b) and `KeyRange.compare(lower.max, range.min) > 0` evaluates true, erroneously reporting an intersection even though range contains zero keys.
- **Suggested Fix:** Add `if (range.isEmpty()) return false;` after the null check in KeyRanges.intersects(KeyRange).

#### 22. [Medium] KeyRanges.add(KeyRanges) and remove(KeyRanges) throw ConcurrentModificationException when passed this

- **Severity:** Medium
- **Category:** Logic Bug
- **Location:** [`KeyRanges.java:625-643`](permazen-kv/src/main/java/io/permazen/kv/KeyRanges.java#L625-L643) (`permazen-kv/src/main/java/io/permazen/kv/KeyRanges.java`)
- **Description:** KeyRanges.add(KeyRanges) (line 628) and KeyRanges.remove(KeyRanges) (line 642) iterate over `ranges.ranges` with `forEach(this::add)` / `forEach(this::remove)`. When called with `this` as the argument (`kr.add(kr)` or `kr.remove(kr)`) on a mutable KeyRanges with 2 or more disjoint ranges, mutating `this.ranges` (`TreeSet`) during iteration (in `add(KeyRange)` via `i.remove()` at line 536 and `this.ranges.add(range)` at line 544; in `remove(KeyRange)` via `i.remove()` at line 591) increments `modCount` and throws `ConcurrentModificationException` when advancing to the second element.
- **Suggested Fix:** Handle `ranges == this` explicitly: in remove(KeyRanges), if `ranges == this`, call `this.clear(); return;`; in add(KeyRanges), if `ranges == this`, return (or verify mutability if desired).

#### 23. [Medium] BranchedKVTransaction.open() leaks CloseableKVStore snapshot when openRetryer retries after readOnlySnapshot()

- **Severity:** Medium
- **Category:** Resource Leak
- **Location:** [`BranchedKVTransaction.java:179-193`](permazen-kv/src/main/java/io/permazen/kv/mvcc/BranchedKVTransaction.java#L179-L193) (`permazen-kv/src/main/java/io/permazen/kv/mvcc/BranchedKVTransaction.java`)
- **Description:** In `BranchedKVTransaction.open()`, the transaction lambda executes `tx -> snapshotRef.set(tx.readOnlySnapshot())` (line 184). When `RETRY_PROVIDER_OPTION` is configured in `openOptions`, if attempt 1 succeeds in `tx.readOnlySnapshot()` (storing `snapshot1` in `snapshotRef`) and then `tx.commit()` throws `RetryKVTransactionException`, `openRetryer` retries the transaction. On attempt 2, `snapshotRef.set(tx.readOnlySnapshot())` overwrites `snapshotRef` with `snapshot2` without closing `snapshot1`, leaking `snapshot1` and its underlying database snapshot resources.
- **Suggested Fix:** Close any previously acquired snapshot before storing a new one on retry, e.g., `final CloseableKVStore prev = snapshotRef.getAndSet(tx.readOnlySnapshot()); if (prev != null) prev.close();` (or close `snapshotRef.getAndSet(null)` if `tx.commit()` fails inside `txOperation`).

#### 24. [Medium] MemoryAtomicKVStore.adjustCounter() is not synchronized, causing lost updates and races with remove/apply

- **Severity:** Medium
- **Category:** Concurrency/Race Condition
- **Location:** [`MemoryAtomicKVStore.java:65-99`](permazen-kv/src/main/java/io/permazen/kv/mvcc/MemoryAtomicKVStore.java#L65-L99) (`permazen-kv/src/main/java/io/permazen/kv/mvcc/MemoryAtomicKVStore.java`)
- **Description:** `MemoryAtomicKVStore` is annotated `@ThreadSafe` and overrides `get`, `getAtLeast`, `getAtMost`, `getRange`, `put`, `remove`, `removeRange`, and `apply` with `synchronized` to ensure mutual exclusion. However, it forgets to override `adjustCounter(ByteData key, long amount)`, inheriting `AbstractKVStore.adjustCounter()` which performs an unsynchronized read-modify-write (`get()` -> `decodeCounter()` -> add -> `put()`). Concurrent direct `adjustCounter()` calls can read the same old value and overwrite each other (lost updates), and an `adjustCounter()` racing with `remove()`, `removeRange()`, or `apply()` can resurrect a deleted key.
- **Suggested Fix:** Override `adjustCounter` as synchronized in `MemoryAtomicKVStore`: `@Override public synchronized void adjustCounter(ByteData key, long amount) { super.adjustCounter(key, amount); }`.

#### 25. [Medium] MemoryAtomicKVStore.apply() leaves partial mutations on failure and exposes partial state to getRange() iterators

- **Severity:** Medium
- **Category:** API Contract Violation
- **Location:** [`MemoryAtomicKVStore.java:80-83, 115-118`](permazen-kv/src/main/java/io/permazen/kv/mvcc/MemoryAtomicKVStore.java#L80-L83) (`permazen-kv/src/main/java/io/permazen/kv/mvcc/MemoryAtomicKVStore.java`)
- **Description:** `AtomicKVStore.apply(Mutations, boolean)` requires all-or-nothing atomicity ("If this method returns abnormally, then none of the given mutations will have been applied. In any case, other threads observing this instance will never see a partial application of the given mutations."). `MemoryAtomicKVStore.apply()` (lines 115-118) simply delegates to `KVStore.apply()`, mutating `this.map` in place one remove/put/adjust at a time. If `mutations` throws halfway through (e.g., invalid data or I/O error from `Writes.deserializeOnline()`, null key/value, or invalid range), earlier mutations remain permanently applied to `this.map`. Additionally, `getRange()` returns an iterator directly over `this.map` (`ConcurrentSkipListMap`) that reads entries without holding `MemoryAtomicKVStore`'s monitor, so concurrent iterators observe partial intermediate states during `apply()`.
- **Suggested Fix:** Stage/validate the mutations (e.g., materialize them or apply to a snapshot/copy, or record rollback actions) before committing them to `this.map` so abnormal return leaves `this.map` unchanged. To prevent `getRange()` iterators from seeing partial `apply()` states, iterate over a snapshot or use copy-on-write/locking for range iteration.

#### 26. [Medium] MutableView static WITHOUT_READ_TRACKING ThreadLocal leaks across distinct MutableView instances on the same thread

- **Severity:** Medium
- **Category:** Transaction/MVCC Bug
- **Location:** [`MutableView.java:35, 139-153, 387`](permazen-kv/src/main/java/io/permazen/kv/mvcc/MutableView.java#L35) (`permazen-kv/src/main/java/io/permazen/kv/mvcc/MutableView.java`)
- **Description:** `MutableView.WITHOUT_READ_TRACKING` is a `private static final ThreadLocal<Boolean>` shared across all `MutableView` instances. When a thread executes `viewA.withoutReadTracking(false, action)` (such as via `txA.withWeakConsistency(...)`) and `action` accesses any other `MutableView` `viewB` (e.g., another transaction opened on the same thread), `viewB` also observes `WITHOUT_READ_TRACKING.get() != null`: reads on `viewB` silently skip read tracking (breaking MVCC conflict detection for `viewB`), and writes on `viewB` unexpectedly fail with `IllegalStateException("writes disallowed while read tracking is disabled")`. Additionally, restoring `prevAllowWrites` with `WITHOUT_READ_TRACKING.set(null)` leaves a stale `ThreadLocalMap` entry instead of calling `remove()`.
- **Suggested Fix:** Scope read-tracking suppression per `MutableView` instance (e.g., using a `ThreadLocal<IdentityHashMap<MutableView, Boolean>>` that calls `remove()` when the map becomes empty, or an instance-level `ThreadLocal<Boolean>` calling `remove()` when `prevAllowWrites == null`), and preserve `allowWrites == false` across nested calls.

#### 27. [Medium] MutableView.RangeIterator applies counter adjustment outside MutableView lock, allowing torn reads

- **Severity:** Medium
- **Category:** Concurrency/Race Condition
- **Location:** [`MutableView.java:625-636`](permazen-kv/src/main/java/io/permazen/kv/mvcc/MutableView.java#L625-L636) (`permazen-kv/src/main/java/io/permazen/kv/mvcc/MutableView.java`)
- **Description:** In `MutableView.RangeIterator.findNext()`, `this.next` is computed inside `synchronized (MutableView.this)` (lines 496-625), the monitor is released at line 625, and then `MutableView.this.applyCounterAdjustment(this.next.getKey(), this.next.getValue())` (which re-acquires `synchronized (MutableView.this)`) is invoked at line 634. If the underlying `kv` has counter value `10` and `writes.adjusts` has `+5` (effective value `15`), and another thread concurrently calls `put(key, encodeCounter(100))` (clearing `writes.adjusts` for `key`) between lines 625 and 634, `findNext()` returns `10`—a torn value that never existed under any linearizable ordering of operations on `MutableView`.
- **Suggested Fix:** Move the `applyCounterAdjustment` call (lines 633-636) inside the existing `synchronized (MutableView.this)` block (before line 625, guarded by `if (this.next != null)`).

#### 28. [Medium] SnapshotKVDatabase.wrapException() hook is never called, bypassing subclass exception translation

- **Severity:** Medium
- **Category:** Logic Bug
- **Location:** [`SnapshotKVDatabase.java:295-297, 304-312, 376`](permazen-kv/src/main/java/io/permazen/kv/mvcc/SnapshotKVDatabase.java#L295-L297) (`permazen-kv/src/main/java/io/permazen/kv/mvcc/SnapshotKVDatabase.java`)
- **Description:** `SnapshotKVDatabase` defines the protected exception-wrapping hook `wrapException(SnapshotKVTransaction tx, RuntimeException e)` (lines 295-297), which subclasses `ArrayKVDatabase` and `LevelDBKVDatabase` override to translate storage exceptions (`ArrayKVException`, LevelDB `DBException`) into `KVTransactionException`. However, `SnapshotKVDatabase` never invokes `wrapException()` anywhere (neither in `commit()`/`doCommit()` around `kvstore.apply()`/`readOnlySnapshot()` nor in `SnapshotKVTransaction`), so underlying storage exceptions escape unwrapped.
- **Suggested Fix:** Catch `RuntimeException` in `SnapshotKVDatabase.commit()` (and in `SnapshotKVTransaction` / `createTransaction` paths interacting with `kvstore`) and rethrow `this.wrapException(tx, e)`.

#### 29. [Medium] SnapshotKVTransaction.readOnlySnapshot() releases lock before acquiring DB snapshot, racing with stop() and conflicting commits

- **Severity:** Medium
- **Category:** Concurrency/Race Condition
- **Location:** [`SnapshotKVTransaction.java:195-204`](permazen-kv/src/main/java/io/permazen/kv/mvcc/SnapshotKVTransaction.java#L195-L204) (`permazen-kv/src/main/java/io/permazen/kv/mvcc/SnapshotKVTransaction.java`)
- **Description:** `SnapshotKVTransaction.readOnlySnapshot()` checks `checkAlive()` and clones `this.view.getWrites()` inside `synchronized (this)`, then releases `synchronized (this)` before calling `this.kvdb.createReadOnlySnapshot(writes)` (line 203). `SnapshotKVDatabase.createReadOnlySnapshot(Writes)` (SnapshotKVDatabase.java:327-332) does not check `this.started`, `!this.stopping`, or whether the transaction is still active. If `kvdb.stop()` runs in the window between lines 202 and 203, `createReadOnlySnapshot()` invokes `this.kvstore.readOnlySnapshot()` on a stopped `AtomicKVStore` (and for stores like `MemoryAtomicKVStore` that allow calls after `stop()`, installs a new `this.snapshot` on the stopped database that is never unref'd). If a conflicting transaction commits in that window, `readOnlySnapshot()` succeeds instead of throwing `RetryKVTransactionException` and pairs `tx`'s writes with the newer post-conflict snapshot.
- **Suggested Fix:** Keep `synchronized (this)` across the call and pass `this` to `this.kvdb.createReadOnlySnapshot(this)` (preserving locking order `(1) tx -> (2) kvdb -> (3) view`). Inside `SnapshotKVDatabase.createReadOnlySnapshot(SnapshotKVTransaction tx)`, verify `this.transactions.contains(tx)` (calling `tx.throwErrorIfAny()` / throwing `StaleKVTransactionException` if not), clone `tx.view.getWrites()` under `synchronized (tx.view)`, and ref `this.getCurrentReadOnlySnapshotRefs()`.

#### 30. [Medium] AbstractKVIterator.next() (and AbstractKVNavigableSet/Map.buildKeyRange) crash on empty or all-0xff prefixes in prefixMode

- **Severity:** Medium
- **Category:** Encoding/Ordering Bug
- **Location:** [`AbstractKVIterator.java:168-172`](permazen-kv/src/main/java/io/permazen/kv/util/AbstractKVIterator.java#L168-L172) (`permazen-kv/src/main/java/io/permazen/kv/util/AbstractKVIterator.java`)
- **Description:** In prefixMode, AbstractKVIterator.next() (line 171) calls `ByteUtil.getKeyAfterPrefix(prefix)` when advancing forward without catching IllegalArgumentException. If the decoded element's prefix is empty or consists solely of 0xff bytes, ByteUtil.getKeyAfterPrefix() throws IllegalArgumentException, crashing iteration instead of terminating cleanly (since no keys can exist after an empty or all-0xff prefix). The same uncaught ByteUtil.getKeyAfterPrefix() call also occurs in AbstractKVNavigableSet.buildKeyRange() (lines 509, 525) and AbstractKVNavigableMap.buildKeyRange() (lines 413, 429) for exclusive lower bounds / inclusive upper bounds in prefixMode, whereas AbstractKVNavigableSet.contains() (lines 320-324) and AbstractKVNavigableMap.get() (lines 216-220) explicitly catch IllegalArgumentException for such prefixes.
- **Suggested Fix:** Catch IllegalArgumentException from ByteUtil.getKeyAfterPrefix(prefix) in AbstractKVIterator.next() and mark the iterator finished (do not call setNextTarget(null), which restarts KVPairIterator). Similarly handle IllegalArgumentException in AbstractKVNavigableSet.buildKeyRange() and AbstractKVNavigableMap.buildKeyRange() (empty range for exclusive empty/all-0xff lower bound; unbounded maxKey for inclusive empty/all-0xff upper bound).

#### 31. [Medium] AbstractKVNavigableSet.seekLower() misinterprets empty KeyRange upper bound as positive infinity

- **Severity:** Medium
- **Category:** Logic Bug
- **Location:** [`AbstractKVNavigableSet.java:280-305`](permazen-kv/src/main/java/io/permazen/kv/util/AbstractKVNavigableSet.java#L280-L305) (`permazen-kv/src/main/java/io/permazen/kv/util/AbstractKVNavigableSet.java`)
- **Description:** In AbstractKVNavigableSet.initialBounds() and seekLower() (lines 280-305), when this.keyFilter != null and this.keyRange is the empty range [ByteData.empty(), ByteData.empty()) (e.g., set.filterKeys(kf).headSet(ByteData.empty(), false)), bounds[1] is non-null ByteData.empty(). Line 297 sets startKey = ByteData.empty() and passes it to this.keyFilter.seekLower(startKey). By the KeyFilter.seekLower() contract, ByteData.empty() represents positive infinity (no upper bound), so seekLower() returns the filter's maximum bound (or ByteData.empty() -> null for unbounded), expanding bounds[1] from empty to the entire filter upper bound. Consequently, lowestPair()/highestPair() return keys outside the empty keyRange (throwing AssertionError with -ea, or returning bogus elements from isEmpty()/first()/last()/pollFirst()/pollLast() without -ea).
- **Suggested Fix:** In seekLower(ByteData[] bounds), immediately return false if (bounds[1] != null && bounds[1].isEmpty()), since no key can be strictly less than ByteData.empty(). Also optionally short-circuit initialBounds() when this.keyRange != null && this.keyRange.isEmpty().

#### 32. [Medium] KeyListEncoder.read() has 32-bit integer overflow on Integer.MIN_VALUE and throws IndexOutOfBoundsException on out-of-bounds prefixLength

- **Severity:** Medium
- **Category:** Encoding/Ordering Bug
- **Location:** [`KeyListEncoder.java:102-144`](permazen-kv/src/main/java/io/permazen/kv/util/KeyListEncoder.java#L102-L144) (`permazen-kv/src/main/java/io/permazen/kv/util/KeyListEncoder.java`)
- **Description:** In KeyListEncoder.read(InputStream, ByteData), two validation bugs occur on invalid/corrupted input when keyLength < 0: (1) If keyLength == Integer.MIN_VALUE, `prefixLength = ~keyLength + 2` (line 115) overflows signed 32-bit int to -2147483647; combined with `suffixLength == Integer.MAX_VALUE` from `UnsignedIntEncoder.read(input)`, `prefixLength + suffixLength` wraps to 0, bypassing the `< 0` check on line 117, skipping the `prefixLength > 0` branch on line 128, and computing `keyLength - prefixLength == Integer.MAX_VALUE` on line 132 so line 134 attempts `new byte[Integer.MAX_VALUE]` (OOM). (2) There is no check that `prefixLength <= prev.size()`; if prefixLength exceeds prev.size(), line 129 `prev.substring(0, prefixLength)` throws IndexOutOfBoundsException instead of the documented IllegalArgumentException (and only after allocating ByteData.newWriter(keyLength) on line 125).
- **Suggested Fix:** Check `keyLength >= Integer.MIN_VALUE + 2` (or compute prefixLength in long), verify `prefixLength >= 2 && prefixLength <= prev.size()` (throwing IllegalArgumentException if not), and verify `(long)prefixLength + suffixLength <= Integer.MAX_VALUE` before allocating ByteData.Writer.

#### 33. [Medium] Concurrency races in KeyWatchTracker.register()/absorb()/KeyInfo.removeFuture() silently lose registered key watches

- **Severity:** Medium
- **Category:** Concurrency/Race Condition
- **Location:** [`KeyWatchTracker.java:155-164, 326-338, 425-436`](permazen-kv/src/main/java/io/permazen/kv/util/KeyWatchTracker.java#L155-L164) (`permazen-kv/src/main/java/io/permazen/kv/util/KeyWatchTracker.java`)
- **Description:** KeyWatchTracker has two concurrency bugs that silently orphan newly registered KeyFutures so they are never triggered or failed: (1) In register(ByteData) (lines 155-164) and absorb(KeyWatchTracker) (lines 326-338), the lock on KeyWatchTracker.this is released after obtaining/inserting keyInfo in this.keyInfos and before calling keyInfo.createFuture()/addFuture(). If a concurrent trigger(), failAll(), close(), or cancel/eviction removes keyInfo from this.keyInfos in that window, the new future is added to the detached keyInfo and permanently lost. (2) In KeyInfo.removeFuture() (line 431), when this.futures becomes empty it calls KeyWatchTracker.this.keyInfos.remove(this.key) instead of remove(this.key, this). After trigger(key) removes keyInfo1 and calls removeAllFutures() -> futureMap.invalidateAll(), Guava's RemovalListener invokes keyInfo1.removeFuture(), sees keyInfo1.futures.isEmpty() == true, and unconditionally deletes any newly registered keyInfo2 for the same key from this.keyInfos.
- **Suggested Fix:** Track a closed/dead flag on KeyInfo guarded by synchronized (keyInfo): mark KeyInfo dead in removeAllFutures() and when removed in removeFuture(), use KeyWatchTracker.this.keyInfos.remove(this.key, this) in removeFuture(), and have createFuture()/addFuture() fail (return null/false) if dead so register()/absorb() retry with a fresh KeyInfo.

#### 34. [Medium] MemoryKVStore inherits non-atomic AbstractKVStore.adjustCounter(), losing concurrent updates

- **Severity:** Medium
- **Category:** Concurrency/Race Condition
- **Location:** [`MemoryKVStore.java:31-143`](permazen-kv/src/main/java/io/permazen/kv/util/MemoryKVStore.java#L31-L143) (`permazen-kv/src/main/java/io/permazen/kv/util/MemoryKVStore.java`)
- **Description:** MemoryKVStore is annotated @ThreadSafe and implements KVStore (which requires multi-threaded operations to be consistent with a total ordering), yet it does not override AbstractKVStore.adjustCounter(ByteData, long). The inherited implementation performs a non-atomic get() followed by put(), resulting in lost updates when multiple threads concurrently adjust the same counter (and possible key resurrection if racing with remove()).
- **Suggested Fix:** Override adjustCounter(ByteData key, long amount) in MemoryKVStore using this.map.computeIfPresent(key, ...) so counter decode, addition, and re-encode happen atomically.

#### 35. [Medium] PrefixKVStore.addMaxPrefix() throws IllegalArgumentException for all-0xff keyPrefix when maxKey is null

- **Severity:** Medium
- **Category:** Encoding/Ordering Bug
- **Location:** [`PrefixKVStore.java:129-133`](permazen-kv/src/main/java/io/permazen/kv/util/PrefixKVStore.java#L129-L133) (`permazen-kv/src/main/java/io/permazen/kv/util/PrefixKVStore.java`)
- **Description:** PrefixKVStore.addMaxPrefix(ByteData maxKey) computes `!this.keyPrefix.isEmpty() ? ByteUtil.getKeyAfterPrefix(this.keyPrefix) : null` when maxKey is null. If keyPrefix consists solely of 0xff bytes (e.g., ByteData.of(0xff)), ByteUtil.getKeyAfterPrefix() throws IllegalArgumentException("prefix contains only 0xff bytes"), breaking getAtLeast(min, null), getAtMost(null, min), getRange(min, null, reverse), and removeRange(min, null) on any PrefixKVStore with an all-0xff prefix (including a PrefixKVStore with prefix 0xff nested inside another PrefixKVStore with a non-0xff prefix).
- **Suggested Fix:** Catch IllegalArgumentException from ByteUtil.getKeyAfterPrefix(this.keyPrefix) and return null (no upper bound), matching KeyRange.forPrefix().

#### 36. [Medium] XMLSerializer.read() fails to count entries with omitted <value> tags

- **Severity:** Medium
- **Category:** Logic Bug
- **Location:** [`XMLSerializer.java:105-129`](permazen-kv/src/main/java/io/permazen/kv/util/XMLSerializer.java#L105-L129) (`permazen-kv/src/main/java/io/permazen/kv/util/XMLSerializer.java`)
- **Description:** In XMLSerializer.read(XMLStreamReader), when an <entry> element omits the optional <value> tag (representing an empty value—the exact format produced by XMLSerializer.write() on lines 207-208), lines 114-117 put (key, ByteData.empty()) into this.kv and immediately execute `continue;`, skipping `if (++count < 0)` on line 126. As a result, entries with empty values are stored in the KVStore but omitted from the returned count (e.g., reading back N empty-value entries written by XMLSerializer.write() returns 0 instead of N).
- **Suggested Fix:** Move the `if (++count < 0)` increment before the `if (!this.expect(reader, true, VALUE_TAG))` check (or remove the `continue` and handle optional value parsing in an `if`/`else` block so line 126 always executes for every entry).

#### 37. [Low] KVPairIterator.isVisible() validates kv != null instead of key != null

- **Severity:** Low
- **Category:** Logic Bug
- **Location:** [`KVPairIterator.java:171-175`](permazen-kv/src/main/java/io/permazen/kv/KVPairIterator.java#L171-L175) (`permazen-kv/src/main/java/io/permazen/kv/KVPairIterator.java`)
- **Description:** KVPairIterator.isVisible(ByteData key) checks `Preconditions.checkArgument(kv != null, "null kv");` (line 172) instead of checking `key != null`. Because this.kv is already validated non-null in the constructor (line 117), this check is a no-op; when both keyRange and keyFilter are null, isVisible(null) silently returns true instead of throwing the documented IllegalArgumentException.
- **Suggested Fix:** Change line 172 to `Preconditions.checkArgument(key != null, "null key");`.

#### 38. [Low] KeyFilterUtil.union() and intersection() fail to reject null elements when length >= 2

- **Severity:** Low
- **Category:** NullPointerException
- **Location:** [`KeyFilterUtil.java:33-66, 76-109`](permazen-kv/src/main/java/io/permazen/kv/KeyFilterUtil.java#L33-L66) (`permazen-kv/src/main/java/io/permazen/kv/KeyFilterUtil.java`)
- **Description:** KeyFilterUtil.union(KeyFilter...) and KeyFilterUtil.intersection(KeyFilter...) document `@throws IllegalArgumentException if keyFilters or any element in keyFilters is null`, and validate non-null when keyFilters.length == 1, but fail to check elements for null when keyFilters.length >= 2. A null element causes `!(keyFilter instanceof KeyRanges)` to be true, skips the KeyRanges fast path, and gets stored in UnionKeyFilter/IntersectionKeyFilter (whose constructors also omit null checks), causing a deferred NullPointerException when contains()/seekHigher()/seekLower() is later invoked.
- **Suggested Fix:** Validate `Preconditions.checkArgument(keyFilter != null, "null keyFilter");` inside the loop over keyFilters in both union() and intersection().

#### 39. [Low] Reads.isConflict() @return Javadoc is inverted relative to implementation

- **Severity:** Low
- **Category:** API Contract Violation
- **Location:** [`Reads.java:77-78`](permazen-kv/src/main/java/io/permazen/kv/mvcc/Reads.java#L77-L78) (`permazen-kv/src/main/java/io/permazen/kv/mvcc/Reads.java`)
- **Description:** The `@return` Javadoc of `Reads.isConflict(Mutations)` (lines 77-78) states: `@return true if the mutations are invisible to this instance, false if this instance contains a key modified by mutations`. This is the exact opposite of the actual behavior (lines 83-106) and line 71: `isConflict()` returns `true` when there IS a conflict (a read key is modified by `mutations`) and `false` when there is NO conflict (`mutations` are invisible to this instance). Because callers rely on this return value for MVCC conflict detection, the inverted contract can easily cause inverted conflict checks.
- **Suggested Fix:** Correct the `@return` Javadoc to `@return true if this instance contains a key modified by {@code mutations}, false if the {@code mutations} are invisible to this instance`.

#### 40. [Low] Writes.toString() omits closing brace '}' in appendEntries()

- **Severity:** Low
- **Category:** Logic Bug
- **Location:** [`Writes.java:400-421`](permazen-kv/src/main/java/io/permazen/kv/mvcc/Writes.java#L400-L421) (`permazen-kv/src/main/java/io/permazen/kv/mvcc/Writes.java`)
- **Description:** `Writes.appendEntries()` appends an opening `'{'` at line 401 before formatting `puts` or `adjusts` entries, but never appends the closing `'}'` after the loop. Every `Writes.toString()` call with non-empty `puts` or `adjusts` produces malformed output with unclosed braces (e.g., `Writes[removes=[],puts={01=02]`).
- **Suggested Fix:** Append `buf.append('}');` at the end of `Writes.appendEntries()`.

#### 41. [Low] AbstractKVIterator.hasNext() and close() lack synchronization, violating documented thread safety

- **Severity:** Low
- **Category:** Concurrency/Race Condition
- **Location:** [`AbstractKVIterator.java:142-148, 195-198`](permazen-kv/src/main/java/io/permazen/kv/util/AbstractKVIterator.java#L142-L148) (`permazen-kv/src/main/java/io/permazen/kv/util/AbstractKVIterator.java`)
- **Description:** AbstractKVIterator documents that instances are thread safe (line 55) and synchronizes next() and remove(), but leaves hasNext() (line 143) and close() (line 196) unsynchronized. When `!this.prefixMode && keyFilter == null`, this.pairIterator is obtained directly from KVStore.getRange(), which is explicitly documented as not thread safe (KVStore.java:128). Concurrent calls to hasNext()/close() and next() access the underlying non-thread-safe iterator without synchronization (and in prefixMode, concurrent hasNext() can observe duplicate-prefix keys before next() calls setNextTarget()).
- **Suggested Fix:** Make hasNext() and close() synchronized on this (matching next()).

#### 42. [Low] PrefixKVTransaction does not forward withWeakConsistency(Runnable) to the containing KVTransaction

- **Severity:** Low
- **Category:** API Contract Violation
- **Location:** [`PrefixKVTransaction.java:25-117`](permazen-kv/src/main/java/io/permazen/kv/util/PrefixKVTransaction.java#L25-L117) (`permazen-kv/src/main/java/io/permazen/kv/util/PrefixKVTransaction.java`)
- **Description:** PrefixKVTransaction implements KVTransaction and delegates setTimeout, watchKey, isReadOnly, setReadOnly, commit, rollback, and readOnlySnapshot to the containing transaction, but fails to override KVTransaction.withWeakConsistency(Runnable). It therefore inherits the default method that simply calls action.run() without enabling weak consistency on the underlying KVTransaction.
- **Suggested Fix:** Override withWeakConsistency(Runnable action) in PrefixKVTransaction to delegate to this.delegate().withWeakConsistency(action).

### permazen-kv-array

_15 finding(s): 2 Critical, 4 High, 4 Medium, 5 Low_

#### 1. [Critical] Trivial compaction truncates WAL after releasing writeLock, losing concurrent committed writes

- **Severity:** Critical
- **Category:** Concurrency / Durability
- **Location:** [`AtomicArrayKVStore.java:1212-1234`](permazen-kv-array/src/main/java/io/permazen/kv/array/AtomicArrayKVStore.java#L1212-L1234) (`permazen-kv-array/src/main/java/io/permazen/kv/array/AtomicArrayKVStore.java`)
- **Description:** In compact(), when writesToCompact.isEmpty() is true (possible when modsFileLength > 0, e.g., canceling counter adjustments via MutableView.adjustCounter()) and hotCopiesInProgress > 0, line 1219 calls hotCopyFinishedCondition.await(), which releases writeLock. While unlocked, concurrent apply() calls can append durable mutations to modsFileOutput and update this.mods whenever calculateCompactionPressureDelay() returns < 0 (windowRatio < 50%). After hotCopy finishes and compact() reacquires writeLock, it does not re-check writesToCompact.isEmpty() and unconditionally executes modsFileOutput.getChannel().truncate(0), resetting modsFileLength and modsFileSyncPoint to 0 (lines 1229-1232). All mutations committed during the wait are permanently wiped from the WAL on disk while remaining only in memory, and because modsFileLength is 0, no compaction will be scheduled for them (even clean stop/start loses them). Additionally, this.firstModTimestamp is not reset to 0 on this path.
- **Suggested Fix:** Re-check writesToCompact.isEmpty() (or this.mods.getWrites().isEmpty()) after exiting the hotCopyFinishedCondition.await() loop; if no longer empty, fall through to full compaction instead of truncating. Also reset this.firstModTimestamp = 0 when truncating.

#### 2. [Critical] Trailing partial write in modsFile is not truncated on recovery, losing or corrupting later commits

- **Severity:** Critical
- **Category:** Crash Safety / Durability
- **Location:** [`AtomicArrayKVStore.java:526-545`](permazen-kv-array/src/main/java/io/permazen/kv/array/AtomicArrayKVStore.java#L526-L545) (`permazen-kv-array/src/main/java/io/permazen/kv/array/AtomicArrayKVStore.java`)
- **Description:** In start(), modsFileOutput is opened in append mode (line 526) and modsFileLength is initialized to the full file length (line 527). When replaying existing mutations from modsFile (lines 533-543), if Writes.deserialize(input, true) throws an exception due to a trailing partial write from a crash or hotCopy() (line 1036 explicitly allows copying a partial write), the loop simply breaks without truncating modsFile back to the end of the last valid entry. Subsequent apply() calls then append new committed mutations after the corrupt trailing bytes. On the next restart before compaction, replay either stops at the old corrupt bytes—permanently losing all subsequently committed mutations—or parses the partial bytes fused with the newly appended bytes as corrupted mutations.
- **Suggested Fix:** Record input.getChannel().position() before each Writes.deserialize() call; if deserialization throws, log a warning, truncate modsFileOutput.getChannel() to the last valid offset, call force(false), and update modsFileLength and modsFileSyncPoint to that offset (and skip setting firstModTimestamp if truncated to 0).

#### 3. [High] Unsafe publication and data race on non-volatile modsWritesSnapshot in readOnlySnapshot()

- **Severity:** High
- **Category:** Concurrency / Visibility
- **Location:** [`AtomicArrayKVStore.java:206, 782-788`](permazen-kv-array/src/main/java/io/permazen/kv/array/AtomicArrayKVStore.java#L206) (`permazen-kv-array/src/main/java/io/permazen/kv/array/AtomicArrayKVStore.java`)
- **Description:** readOnlySnapshot() holds only this.readLock, allowing multiple threads to execute concurrently. Field this.modsWritesSnapshot (line 206) is non-volatile, yet lines 782-788 read it outside synchronized (this.mods) while another thread may assign a newly constructed Writes snapshot inside synchronized (this.mods). Because neither Writes (removes, puts, adjusts, immutable at Writes.java:47-50) nor KeyRanges (ranges at KeyRanges.java:39) declares its fields final, JMM final-field freeze does not apply; this constitutes unsafe publication / broken double-checked locking where a concurrent reader can observe a partially initialized Writes or KeyRanges instance (e.g., null internal fields causing NPE). Additionally, because the null check is not repeated inside synchronized (this.mods), concurrent threads can redundantly compute readOnlySnapshot().
- **Suggested Fix:** Make modsWritesSnapshot volatile, capture it into a local variable once, and repeat the null check inside synchronized (this.mods) (or perform the entire check, lazy initialization, and local capture inside synchronized (this.mods)).

#### 4. [High] Race in cleanup() lets a new compaction start during hotCopy wait and run after stop() closes resources

- **Severity:** High
- **Category:** Concurrency / Lifecycle
- **Location:** [`AtomicArrayKVStore.java:588-658`](permazen-kv-array/src/main/java/io/permazen/kv/array/AtomicArrayKVStore.java#L588-L658) (`permazen-kv-array/src/main/java/io/permazen/kv/array/AtomicArrayKVStore.java`)
- **Description:** In cleanup() (invoked by stop()), lines 588-598 cancel or wait for this.compaction, and then lines 601-622 wait for hotCopiesInProgress > 0 via hotCopyFinishedCondition.await(). Because await() (as well as waitForCompletion(0) at line 592) releases writeLock while this.kvstore is still non-null, another thread can invoke apply() or scheduleCompaction() and launch a new Compaction during the wait. When hotCopy completes, cleanup() exits the loop without re-checking this.compaction, and proceeds to shut down the executor (if internally created), close modsFileOutput/directoryChannel/lockFileChannel, and null out this.kvstore, this.mods, and file fields (lines 625-657) while the newly started Compaction is still running—causing AssertionError, NPE, ClosedChannelException, or file writes/deletions after stop() returns and releases the lockfile.
- **Suggested Fix:** Track a `stopping` flag (rejecting new apply/scheduleCompaction/hotCopy calls once stopping begins) or loop `while ((this.compaction != null && !this.compaction.cancel()) || this.hotCopiesInProgress > 0)` in cleanup() so both active compactions and hot copies are fully drained before closing resources.

#### 5. [High] Shared Writes across distinct MutableView monitors races with active getRange() iterators during compaction

- **Severity:** High
- **Category:** Concurrency / Thread Safety
- **Location:** [`AtomicArrayKVStore.java:696-704, 904-932, 1405-1406, 1452-1455`](permazen-kv-array/src/main/java/io/permazen/kv/array/AtomicArrayKVStore.java#L696-L704) (`permazen-kv-array/src/main/java/io/permazen/kv/array/AtomicArrayKVStore.java`)
- **Description:** getRange() acquires readLock, creates a MutableView.RangeIterator bound to the current this.mods MutableView, and immediately releases readLock (lines 696-704); subsequent iteration synchronizes only on its enclosing MutableView when traversing the non-thread-safe Writes (TreeMap + KeyRanges). When compaction finishes, line 1406 replaces this.mods with a new MutableView sharing the exact same Writes object: `new MutableView(this.kvstore, this.mods.getWrites())`. Subsequent apply() calls mutate that Writes under the NEW MutableView monitor while active iterators created during compaction read the same TreeMap/KeyRanges under the OLD MutableView monitor. The same bug occurs on compaction failure at lines 1452-1455 (`this.mods = new MutableView(this.kvstore, writesToCompact); writesDuringCompaction.applyTo(this.mods)`), mutating writesToCompact under a new monitor while pre-compaction iterators read it under the old monitor. Additionally, apply() mutates this.mods across separate removeRange/put/adjustCounter calls (lines 904-932) without holding synchronized(this.mods) across the full batch, allowing active RangeIterators to observe partial batches in violation of AtomicKVStore.apply().
- **Suggested Fix:** In compact() completion, update the existing MutableView via `this.mods.setKVStore(this.kvstore)` (which MutableView.RangeIterator explicitly supports at MutableView.java:499) rather than creating a new MutableView sharing its Writes; on compaction failure, restore the original pre-compaction MutableView or clone writesToCompact so two MutableViews never share a mutable Writes instance. In apply(), apply the batch atomically via `this.mods.apply(writes)` so synchronized(this.mods) spans all removes, puts, and adjusts.

#### 6. [High] apply() iterates Mutations streams twice, breaking one-shot Mutations and desynchronizing WAL from memory

- **Severity:** High
- **Category:** Logic Bug / Atomicity
- **Location:** [`AtomicArrayKVStore.java:854-932`](permazen-kv-array/src/main/java/io/permazen/kv/array/AtomicArrayKVStore.java#L854-L932) (`permazen-kv-array/src/main/java/io/permazen/kv/array/AtomicArrayKVStore.java`)
- **Description:** When mutations is not a Writes instance (e.g., Writes.deserializeOnline()), apply() first consumes mutations.getRemoveRanges(), getPutPairs(), and getAdjustPairs() at lines 858-868 to populate `writes`, serializes `writes` to modsFileOutput (lines 875-878), and updates modsFileLength (line 902). Lines 905, 915, and 925 then invoke mutations.getRemoveRanges(), getPutPairs(), and getAdjustPairs() a second time instead of iterating `writes`. For one-shot Mutations such as Writes.OnlineMutations, the second invocation throws IllegalStateException AFTER the mutations have already been appended to the on-disk WAL and modsFileLength updated, leaving disk and memory permanently out of sync (so the supposedly failed writes reappear after restart) and violating AtomicKVStore.apply() atomicity.
- **Suggested Fix:** Apply `writes` (e.g., `this.mods.apply(writes)`) instead of re-iterating `mutations` on lines 905-932, and clear `this.modsWritesSnapshot = null` once.

#### 7. [Medium] ArrayKVWriter.writeMerged() silently deletes non-counter keys when a counter adjustment is merged

- **Severity:** Medium
- **Category:** Logic Bug / Data Loss
- **Location:** [`ArrayKVWriter.java:244-261`](permazen-kv-array/src/main/java/io/permazen/kv/array/ArrayKVWriter.java#L244-L261) (`permazen-kv-array/src/main/java/io/permazen/kv/array/ArrayKVWriter.java`)
- **Description:** In writeMerged(), when merging MERGE_ADJUST | MERGE_KV (non-removed) or MERGE_ADJUST | MERGE_PUT, if kvstore.decodeCounter(encodedCount) throws IllegalArgumentException because the value is not a valid 8-byte counter, the catch block at line 255-256 executes `break;` without calling `this.writeKV(key, encodedCount)`. This silently deletes the key/value pair during compaction, whereas MutableView and AbstractKVStore preserve the original value when ignoring an invalid counter adjustment—causing AtomicArrayKVStore background compaction to silently alter visible database state by deleting existing keys.
- **Suggested Fix:** In the catch (IllegalArgumentException e) block on line 255, call `this.writeKV(key, encodedCount);` before `break;` so the unadjusted entry is preserved consistently with MutableView and AbstractKVStore.

#### 8. [Medium] compact() calls scheduleCompactionIfNecessary() before clearing this.compaction, leaving post-compaction writes unscheduled

- **Severity:** Medium
- **Category:** Logic Bug / Compaction
- **Location:** [`AtomicArrayKVStore.java:1128-1133, 1408-1413, 1470-1478, 1540-1541`](permazen-kv-array/src/main/java/io/permazen/kv/array/AtomicArrayKVStore.java#L1128-L1133) (`permazen-kv-array/src/main/java/io/permazen/kv/array/AtomicArrayKVStore.java`)
- **Description:** When additional writes arrive during compaction (additionalModsLength > 0), compact() calls this.scheduleCompactionIfNecessary() at line 1412 while this.compaction still references the currently executing Compaction (which has started == true and getDelay() == 0). this.compaction is only cleared to null later in the outer finally block (line 1475). Inside scheduleCompaction(millis) (line 1128), `this.compaction == null` is false, `this.compaction.getDelay() > millis` is false for millis >= 0, and `this.compaction.cancel()` returns false because `this.started` is true (lines 1540-1541), making line 1412 an unconditional no-op. Consequently, after compaction finishes and sets this.compaction = null, no follow-up compaction is scheduled for the remaining modsFile—even if it exceeds compactLowWater/compactHighWater or after compactMaxDelay elapses—until another write or manual scheduleCompaction() call occurs.
- **Suggested Fix:** Remove the ineffective call at line 1412 and instead call this.scheduleCompactionIfNecessary() in the outer finally block after setting this.compaction = null (e.g., when compaction succeeded and this.modsFileLength > 0).

#### 9. [Medium] start() asserts scheduledExecutorService == null, crashing when custom executor is configured

- **Severity:** Medium
- **Category:** Logic Bug
- **Location:** [`AtomicArrayKVStore.java:259-267, 366, 393-400`](permazen-kv-array/src/main/java/io/permazen/kv/array/AtomicArrayKVStore.java#L259-L267) (`permazen-kv-array/src/main/java/io/permazen/kv/array/AtomicArrayKVStore.java`)
- **Description:** setScheduledExecutorService() allows callers to configure a custom ScheduledExecutorService before start() (lines 259-267), and lines 393-400 explicitly check `this.scheduledExecutorService == null` to decide whether to create a default executor. However, line 366 asserts `assert this.scheduledExecutorService == null;`, which unconditionally throws AssertionError whenever assertions are enabled (-ea) and a custom executor has been configured.
- **Suggested Fix:** Remove `assert this.scheduledExecutorService == null;` on line 366.

#### 10. [Medium] Zero compaction pressure delay causes indefinite wait in waitForCompletion(0), and delay formula is wrong

- **Severity:** Medium
- **Category:** Logic Bug / Concurrency
- **Location:** [`AtomicArrayKVStore.java:823-839, 1090-1094, 1572-1588`](permazen-kv-array/src/main/java/io/permazen/kv/array/AtomicArrayKVStore.java#L823-L839) (`permazen-kv-array/src/main/java/io/permazen/kv/array/AtomicArrayKVStore.java`)
- **Description:** calculateCompactionPressureDelay() documents that returning 0 triggers immediate compaction and waits up to 0ms (and that its default returns 0ms at 50%, 100ms at 75%, and Long.MAX_VALUE at 100%). However: (1) In apply() lines 824-839, when delayMillis == 0, delayNanos is 0 and waitForCompletion(0) treats nanos == 0 as an indefinite wait (`if (nanos > 0) ... else completedCondition.await()`, lines 1583-1587), blocking the writer for the full compaction instead of 0ms; (2) In calculateCompactionPressureDelay() line 1093, `1.0f / (0.5f - windowRatio) - 1.0f` uses numerator 1.0f instead of 0.5f, returning 100ms at 50% and 300ms at 75% instead of 0ms and 100ms.
- **Suggested Fix:** In apply(), skip calling waitForCompletion() when delayMillis == 0 (after rescheduling compaction if getDelay() > 0), and change the numerator in calculateCompactionPressureDelay() from 1.0f to 0.5f so it returns 0ms at 50%, 100ms at 75%, and Long.MAX_VALUE at 100%.

#### 11. [Low] ArrayKVStore.getRange() does not throw IllegalArgumentException when minKey > maxKey

- **Severity:** Low
- **Category:** API Contract Violation
- **Location:** [`ArrayKVStore.java:94-113`](permazen-kv-array/src/main/java/io/permazen/kv/array/ArrayKVStore.java#L94-L113) (`permazen-kv-array/src/main/java/io/permazen/kv/array/ArrayKVStore.java`)
- **Description:** KVStore.getRange() specifies `@throws IllegalArgumentException if minKey > maxKey` (KVStore.java:139), as enforced by MemoryKVStore.getRange() (MemoryKVStore.java:107), but ArrayKVStore.getRange() never validates minKey <= maxKey and instead silently returns an empty RangeIter when minKey > maxKey (which also affects AtomicArrayKVStore.getRange() since MutableView relies on the base store for this check).
- **Suggested Fix:** Add `Preconditions.checkArgument(minKey == null || maxKey == null || minKey.compareTo(maxKey) <= 0, "minKey > maxKey");` at the start of ArrayKVStore.getRange().

#### 12. [Low] ArrayKVWriter.close() leaks keysOutput/valsOutput if an earlier stream's close() throws IOException

- **Severity:** Low
- **Category:** Resource Leak
- **Location:** [`ArrayKVWriter.java:313-320`](permazen-kv-array/src/main/java/io/permazen/kv/array/ArrayKVWriter.java#L313-L320) (`permazen-kv-array/src/main/java/io/permazen/kv/array/ArrayKVWriter.java`)
- **Description:** ArrayKVWriter.close() sets `this.closed = true` and then closes indxOutput, keysOutput, and valsOutput sequentially without try/finally. If indxOutput.close() (or keysOutput.close()) throws IOException, the remaining streams are never closed, and because `this.closed` is already true, retrying close() does nothing.
- **Suggested Fix:** Close all three streams using nested try/finally blocks (or try-with-resources / suppressed exception chaining) so all streams are guaranteed to be closed even if an earlier close() throws.

#### 13. [Low] File descriptor leak on Windows when writing generation file fails during compaction

- **Severity:** Low
- **Category:** Resource Leak
- **Location:** [`AtomicArrayKVStore.java:1367-1380`](permazen-kv-array/src/main/java/io/permazen/kv/array/AtomicArrayKVStore.java#L1367-L1380) (`permazen-kv-array/src/main/java/io/permazen/kv/array/AtomicArrayKVStore.java`)
- **Description:** During compaction on Windows (this.suckyOS == true), genOutput is a plain FileOutputStream rather than AtomicUpdateFileOutputStream (line 1368). If write(), flush(), or force() throws IOException, genSuccess remains false and `genOutput instanceof AtomicUpdateFileOutputStream` is false, so genOutput.close() is never invoked in the finally block (lines 1376-1380), leaking the file descriptor and keeping the generation file locked on Windows.
- **Suggested Fix:** Add an `else { this.closeIgnoreException(genOutput); }` branch in the finally block so a plain FileOutputStream is always closed on error.

#### 14. [Low] Compaction configuration setters throw IllegalStateException instead of IllegalArgumentException for negative values

- **Severity:** Low
- **Category:** API Contract Violation
- **Location:** [`AtomicArrayKVStore.java:277-278, 298-299, 323-324`](permazen-kv-array/src/main/java/io/permazen/kv/array/AtomicArrayKVStore.java#L277-L278) (`permazen-kv-array/src/main/java/io/permazen/kv/array/AtomicArrayKVStore.java`)
- **Description:** setCompactMaxDelay(), setCompactLowWater(), and setCompactHighWater() all document `@throws IllegalArgumentException if ... is negative`, but invoke `Preconditions.checkState(... >= 0, "negative value")`, throwing IllegalStateException instead of IllegalArgumentException.
- **Suggested Fix:** Replace Preconditions.checkState with Preconditions.checkArgument for the negative-value checks in all three setters.

#### 15. [Low] Invalid format string "%ds" in start() throws IllegalFormatConversionException

- **Severity:** Low
- **Category:** Logic Bug
- **Location:** [`AtomicArrayKVStore.java:408-409`](permazen-kv-array/src/main/java/io/permazen/kv/array/AtomicArrayKVStore.java#L408-L409) (`permazen-kv-array/src/main/java/io/permazen/kv/array/AtomicArrayKVStore.java`)
- **Description:** Line 409 uses the invalid format specifier `"%ds"` with a File argument: `String.format("file \"%ds\" is not a directory", this.directory)`. When the configured path exists and is not a directory, String.format() throws java.util.IllegalFormatConversionException instead of ArrayKVException.
- **Suggested Fix:** Fix the format string from `"file \"%ds\" is not a directory"` to `"file \"%s\" is not a directory"`.

### permazen-kv-bdb

_6 finding(s): 3 High, 2 Medium, 1 Low_

#### 1. [High] getRange() leaks a BDB Cursor on minKey > maxKey, and getAtLeast()/getAtMost() violate KVStore contract

- **Severity:** High
- **Category:** Resource Leak / API Contract Violation
- **Location:** [`BerkeleyKVTransaction.java:129-154, 298-309`](permazen-kv-bdb/src/main/java/io/permazen/kv/bdb/BerkeleyKVTransaction.java#L129-L154) (`permazen-kv-bdb/src/main/java/io/permazen/kv/bdb/BerkeleyKVTransaction.java`)
- **Description:** getRange() calls openCursor() (line 149) BEFORE new CursorIterator(...) validates minKey <= maxKey (line 301) and BEFORE cursorTracker.add(this, this.cursor) (line 308). When minKey > maxKey, IllegalArgumentException is thrown and the opened BDB Cursor is leaked untracked on the transaction, causing subsequent BDB Transaction.commit() calls to fail with IllegalStateException (open cursors). Additionally, getAtLeast() and getAtMost() (lines 129-140) override AbstractKVStore without the minKey >= maxKey guard, so calling them with minKey > maxKey violates the KVStore contract (which requires returning null) by throwing IllegalArgumentException and leaking a cursor.
- **Suggested Fix:** Validate minKey == null || maxKey == null || minKey.compareTo(maxKey) <= 0 before calling openCursor() (or close the cursor in a catch/finally block on constructor failure). Remove the getAtLeast()/getAtMost() overrides (or add the minKey >= maxKey -> return null check after verifying !this.closed).

#### 2. [High] BerkeleyKVTransaction.close() and finalize() leak the underlying BDB Transaction without aborting it

- **Severity:** High
- **Category:** Resource Leak
- **Location:** [`BerkeleyKVTransaction.java:228-255`](permazen-kv-bdb/src/main/java/io/permazen/kv/bdb/BerkeleyKVTransaction.java#L228-L255) (`permazen-kv-bdb/src/main/java/io/permazen/kv/bdb/BerkeleyKVTransaction.java`)
- **Description:** BerkeleyKVTransaction implements Closeable with a public close() method (lines 229-241), and finalize() (line 251) invokes this.close(). However, close() sets this.closed = true, closes tracked cursors, and removes the transaction from BerkeleyKVDatabase.openTransactions without ever calling this.tx.abort(). If a caller uses try-with-resources or calls close() directly (or if finalize() runs on a leaked transaction), the underlying BDB Transaction is permanently leaked holding its locks, and neither rollback() (which returns early when this.closed is true) nor BerkeleyKVDatabase.stop() can abort it.
- **Suggested Fix:** Extract a private cleanup() method for commit() and rollback(), and make public close() (and finalize()) delegate to rollback() so the underlying BDB Transaction is always aborted if not already committed.

#### 3. [High] Reverse getRange() and getAtMost() ignore maxKey when maxKey is absent from BDB

- **Severity:** High
- **Category:** Logic / Boundary Bug
- **Location:** [`BerkeleyKVTransaction.java:381-390, 409-425`](permazen-kv-bdb/src/main/java/io/permazen/kv/bdb/BerkeleyKVTransaction.java#L381-L390) (`permazen-kv-bdb/src/main/java/io/permazen/kv/bdb/BerkeleyKVTransaction.java`)
- **Description:** In reverse iteration, CursorIterator.initialize() calls cursor.getSearchKey(maxKey) instead of cursor.getSearchKeyRange(maxKey). In Berkeley DB JE, getSearchKey() performs an exact lookup and leaves the cursor uninitialized when OperationStatus.NOTFOUND is returned. The subsequent cursor.getPrev() in findNext() then positions at the LAST key in the entire database, and line 386 only checks keyData >= minKey (not keyData < maxKey) in reverse mode. Consequently, whenever maxKey is non-null and not an exact existing key in the database, reverse getRange() and getAtMost() completely ignore maxKey and return keys >= maxKey (including returning entries for empty ranges [k, k)).
- **Suggested Fix:** Use cursor.getSearchKeyRange() instead of cursor.getSearchKey() in CursorIterator.initialize() for reverse iteration so the cursor is positioned at the smallest key >= maxKey (or left uninitialized only when all keys are < maxKey). Also defensively verify keyData.compareTo(this.maxKey) < 0 in reverse mode.

#### 4. [Medium] BerkeleyKVTransaction.wrapException() throws KVTransactionException without rolling back the transaction

- **Severity:** Medium
- **Category:** Transaction State / Resource Leak
- **Location:** [`BerkeleyKVTransaction.java:123-125, 150-152, 164-166, 177-179, 266-270, 346-348, 397-399, 423-425, 445-447`](permazen-kv-bdb/src/main/java/io/permazen/kv/bdb/BerkeleyKVTransaction.java#L123-L125) (`permazen-kv-bdb/src/main/java/io/permazen/kv/bdb/BerkeleyKVTransaction.java`)
- **Description:** wrapException(DatabaseException) constructs and returns RetryKVTransactionException or KVTransactionException without rolling back the transaction. This violates the KVTransaction contract ("If an instance throws a KVTransactionException, the transaction should be implicitly rolled back. Any subsequent operation other than rollback() should throw StaleKVTransactionException"). Callers catching RetryKVTransactionException (e.g., on LockConflictException) and retrying without explicitly calling rollback() leak the open BDB transaction and all of its locks.
- **Suggested Fix:** Implicitly roll back the transaction (ignoring secondary abort errors) before throwing KVTransactionException/RetryKVTransactionException, while respecting the lock ordering between CursorIterator and BerkeleyKVTransaction.

#### 5. [Medium] Data race on non-volatile closed field and unsynchronized CursorIterator.close() in BerkeleyKVTransaction

- **Severity:** Medium
- **Category:** Concurrency / Visibility Bug
- **Location:** [`BerkeleyKVTransaction.java:54, 229-241, 314-376`](permazen-kv-bdb/src/main/java/io/permazen/kv/bdb/BerkeleyKVTransaction.java#L54) (`permazen-kv-bdb/src/main/java/io/permazen/kv/bdb/BerkeleyKVTransaction.java`)
- **Description:** BerkeleyKVTransaction.closed (line 54) is a non-volatile boolean modified under synchronized(BerkeleyKVTransaction.this), but CursorIterator.remove() (line 332) and CursorIterator.findNext() (line 368) read BerkeleyKVTransaction.this.closed while only synchronizing on CursorIterator.this. In addition, CursorIterator.close() (line 355) is unsynchronized while hasNext()/next()/remove() synchronize on CursorIterator.this, and BerkeleyKVTransaction.close() closes cursors concurrently via cursorTracker.close() without coordinating with CursorIterator.
- **Suggested Fix:** Make closed volatile (or synchronize CursorIterator operations appropriately with the transaction lifecycle) and synchronize CursorIterator.close().

#### 6. [Low] CursorIterator.remove() throws unexpected status on OperationStatus.NOTFOUND from Database.delete()

- **Severity:** Low
- **Category:** Logic / Exception Handling Bug
- **Location:** [`BerkeleyKVTransaction.java:336-345`](permazen-kv-bdb/src/main/java/io/permazen/kv/bdb/BerkeleyKVTransaction.java#L336-L345) (`permazen-kv-bdb/src/main/java/io/permazen/kv/bdb/BerkeleyKVTransaction.java`)
- **Description:** In CursorIterator.remove(), when canRemoveWithCursor is false (for example, when hasNext() is called between next() and remove()), deletion falls back to Database.delete(tx, key). Unlike Cursor.delete() (which returns OperationStatus.KEYEMPTY for an already-deleted entry), Database.delete() returns OperationStatus.NOTFOUND when the key is absent. The switch statement only accepts SUCCESS and KEYEMPTY, so an already-deleted key throws KVTransactionException("unexpected status NOTFOUND from delete()").
- **Suggested Fix:** Include case NOTFOUND alongside SUCCESS and KEYEMPTY in the switch statement in CursorIterator.remove().

### permazen-kv-caching

_18 finding(s): 5 High, 8 Medium, 5 Low_

#### 1. [High] Division by zero in Loader arrival-rate calculation crashes and permanently closes CachingKVStore

- **Severity:** High
- **Category:** Arithmetic / Exception Handling
- **Location:** [`CachingKVStore.java:1075-1093`](permazen-kv-caching/src/main/java/io/permazen/kv/caching/CachingKVStore.java#L1075-L1093) (`permazen-kv-caching/src/main/java/io/permazen/kv/caching/CachingKVStore.java`)
- **Description:** In Loader.load(), arrival rate is computed as `keySpaceDiff / nanosElapsed` where `nanosElapsed = now - lastMeasureTime` (lines 1084-1088) and passed to `this.arrivalRate.add(...)`, which enforces `Preconditions.checkArgument(Double.isFinite(value))` in MovingAverage.add(). Whenever two keys are processed within the same `System.nanoTime()` tick (`nanosElapsed == 0.0`, common on platforms with coarse monotonic clock resolution or fast/buffered underlying stores), `keySpaceDiff / 0.0` produces Infinity or NaN, throwing IllegalArgumentException. Loader.run() (lines 917-928) catches this, records it permanently in `CachingKVStore.this.error`, and closes the entire CachingKVStore, aborting the transaction. Moreover, `lastMeasureTime` and `lastKeySpaceValue` are never updated in the `else` branch, so the exponential moving average averages cumulative rates from key #1 instead of per-interval rates.
- **Suggested Fix:** Guard against `nanosElapsed <= 0` before calling `this.arrivalRate.add(...)` (e.g., skip the sample or only record when `now > lastMeasureTime` and the ratio is finite), and update `lastMeasureTime = now` and `lastKeySpaceValue = keySpaceValue` after each sample.

#### 2. [High] Unbounded reverse queries (getAtMost(null, ...)) throw NPE or return wrong/incomplete data

- **Severity:** High
- **Category:** Null Handling / Correctness
- **Location:** [`CachingKVStore.java:198, 436-457, 568-569, 998, 1123, 1246, 1384, 1388`](permazen-kv-caching/src/main/java/io/permazen/kv/caching/CachingKVStore.java#L198) (`permazen-kv-caching/src/main/java/io/permazen/kv/caching/CachingKVStore.java`)
- **Description:** Calling getAtMost(null, minKey) or unbounded reverse getRange(minKey, null, true) invokes find(null, minKey, true) with start == null and breaks in two ways: (1) When no range is selected, find() creates new KVRange(null) (min=null, max=null) and inserts it into this.ranges (TreeSet), immediately throwing NullPointerException because SORT_BY_MIN uses Comparator.nullsLast(Comparator.comparing(KVRange::getMin)) which compares null KVRange instances rather than null min keys (lines 198, 568-569). (2) When this.ranges is non-empty and its last range has max != null, line 438 checks `if (KeyRange.compare(range.getMax(), start) < 0 && start != null)`, skipping the branch when start == null and retaining a range whose max < null; with -ea this fails the assertion at line 449, and without -ea line 454 evaluates rangeContainsStart as true and returns a key from that range (or null if limit >= range.min), silently ignoring all keys >= range.getMax(). Additionally, KVRange(min=null) causes NPE/IAE in KVRange.add() (lines 1384, 1388), KVRange.setMin() (line 1246), and Loader.load() (lines 998, 1123).
- **Suggested Fix:** Use `Comparator.comparing(KVRange::getMin, KeyRange::compare)` for SORT_BY_MIN, change lines 438-441 to `if (KeyRange.compare(range.getMax(), start) < 0) { range = start != null ? this.first(this.ranges.tailSet(this.key(start), true)) : null; }`, and use `KeyRange.compare(...)` instead of `compareTo(...)` (and handle primordial null-min ranges in `KVRange.add` / `getKeyRange`) wherever `min` can be null.

#### 3. [High] Cache eviction limits (maxTotalBytes and maxRanges) are never enforced, causing unbounded memory growth

- **Severity:** High
- **Category:** Memory Accounting / Resource Leak
- **Location:** [`CachingKVStore.java:208, 214, 662-688, 1109-1140, 1404, 1533`](permazen-kv-caching/src/main/java/io/permazen/kv/caching/CachingKVStore.java#L208) (`permazen-kv-caching/src/main/java/io/permazen/kv/caching/CachingKVStore.java`)
- **Description:** Both cache eviction limits (`maxTotalBytes` and `maxRanges`) are completely unenforced in CachingKVStore: (1) `CachingKVStore.this.totalBytes` (line 214) is never incremented when keys/values are added in `KVRange.add()` (line 1404 only updates `KVRange.this.totalBytes`) or when merged ranges are inserted in `Loader.load()` (lines 1109-1140); it is only decremented in `discard()` (line 683). Under `-ea`, `merge()` even calls `assert invalidate()` (lines 1476-1477, 1533) setting `totalBytes = -1` before `discard()` subtracts it, corrupting the counter further. Thus `this.totalBytes > this.maxTotalBytes` in `scrub()` (line 664) is never true. (2) `this.maxRanges` (line 208) is never checked anywhere in `scrub()` or elsewhere. Cached ranges and memory therefore grow without bound.
- **Suggested Fix:** Increment `CachingKVStore.this.totalBytes` in `KVRange.add()` (and account properly for merges without double-subtracting or reading invalidated `-1` values), enforce both `this.totalBytes > this.maxTotalBytes` and `this.ranges.size() > this.maxRanges` in `scrub()` (also invoking `scrub()` as loaders add data, while avoiding evicting the single active range a caller is about to wait on).

#### 4. [High] Interrupted thread enters infinite 100% CPU busy-spin and lock-starvation livelock in find()

- **Severity:** High
- **Category:** Concurrency / Livelock
- **Location:** [`CachingKVStore.java:410, 620-647`](permazen-kv-caching/src/main/java/io/permazen/kv/caching/CachingKVStore.java#L410) (`permazen-kv-caching/src/main/java/io/permazen/kv/caching/CachingKVStore.java`)
- **Description:** In CachingKVStore.find(), when `future.get()` catches `InterruptedException` (lines 641-647), it immediately calls `Thread.currentThread().interrupt()` inside the `while (true)` loop instead of recording `interrupted = true` (notice the unused `boolean interrupted = false;` declared on line 410). On the next loop iteration, because the thread's interrupt flag remains set, `future.get()` immediately throws `InterruptedException` again without blocking, creating a 100% CPU busy-spin loop that repeatedly acquires `synchronized (this)` and starves background Loader threads trying to acquire the same lock to deliver data.
- **Suggested Fix:** Set `interrupted = true` inside `catch (InterruptedException e)` and restore `if (interrupted) Thread.currentThread().interrupt();` in a `finally` block surrounding the loop.

#### 5. [High] CachingKVTransaction.readOnlySnapshot() omits all uncommitted transaction mutations

- **Severity:** High
- **Category:** Transaction Correctness
- **Location:** [`CachingKVTransaction.java:201-204`](permazen-kv-caching/src/main/java/io/permazen/kv/caching/CachingKVTransaction.java#L201-L204) (`permazen-kv-caching/src/main/java/io/permazen/kv/caching/CachingKVTransaction.java`)
- **Description:** CachingKVTransaction buffers all mutations (put, remove, removeRange, adjustCounter, apply) in `this.view` (MutableView) and does not apply them to `this.inner` until `commit()`. However, `readOnlySnapshot()` (lines 201-204) delegates directly to `this.inner.readOnlySnapshot()`, returning a snapshot that silently omits every mutation made in the current transaction, violating the `KVTransaction.readOnlySnapshot()` contract.
- **Suggested Fix:** Clone `this.view.getWrites()` under `synchronized (this.view)`, obtain `innerSnapshot = this.inner.readOnlySnapshot()`, and return a `CloseableForwardingKVStore` wrapping a read-only `new MutableView(innerSnapshot, writes)` whose close action closes `innerSnapshot`.

#### 6. [Medium] CachingConfig.copyCachingConfigTo() fails to copy waitFactor

- **Severity:** Medium
- **Category:** Configuration Bug
- **Location:** [`CachingConfig.java:170-176`](permazen-kv-caching/src/main/java/io/permazen/kv/caching/CachingConfig.java#L170-L176) (`permazen-kv-caching/src/main/java/io/permazen/kv/caching/CachingConfig.java`)
- **Description:** `CachingConfig.copyCachingConfigTo(CachingConfig dest)` copies `maxRangeBytes`, `maxTotalBytes`, `maxRanges`, and `readAhead`, but omits `waitFactor`. Because `CachingKVTransaction` relies on `this.kvdb.copyCachingConfigTo(this.cachingKV)` (CachingKVTransaction.java:57), configuring `waitFactor` on `CachingKVDatabase` has no effect on created transactions.
- **Suggested Fix:** Add `dest.setWaitFactor(this.getWaitFactor());` in `CachingConfig.copyCachingConfigTo()`.

#### 7. [Medium] CachingKVDatabase.shutdown() clears external executor and stop() leaves started=true if inner.stop() throws

- **Severity:** Medium
- **Category:** Lifecycle / Resource Management
- **Location:** [`CachingKVDatabase.java:231-245, 259-262`](permazen-kv-caching/src/main/java/io/permazen/kv/caching/CachingKVDatabase.java#L231-L245) (`permazen-kv-caching/src/main/java/io/permazen/kv/caching/CachingKVDatabase.java`)
- **Description:** In `CachingKVDatabase.shutdown()` (lines 238-245), `this.executor = null` is executed outside `if (this.privateExecutor)`, wiping out a caller-supplied `ExecutorService` on `stop()` or failed `start()`. Subsequent `getExecutorService()` returns null, and restarting the database silently creates a private thread pool instead of using the configured executor. Additionally, in `stop()` (lines 231-236), `this.started = false` is not in a `finally` block: if `this.inner.stop()` throws, `this.started` remains `true` while `this.executor` is already shut down and nulled, causing subsequent `createTransaction()` calls to open an inner transaction and then fail with `IllegalArgumentException("null executor")`, leaking the inner transaction.
- **Suggested Fix:** Move `this.executor = null` inside `if (this.privateExecutor)` (and reset `this.privateExecutor = false`), and place `this.started = false` in a `finally` block in `stop()`.

#### 8. [Medium] CachingKVStore.find() ignores close(), allowing concurrent or post-close queries to spawn new loaders

- **Severity:** Medium
- **Category:** Concurrency / Lifecycle
- **Location:** [`CachingKVStore.java:370-379, 411-418, 624-628`](permazen-kv-caching/src/main/java/io/permazen/kv/caching/CachingKVStore.java#L370-L379) (`permazen-kv-caching/src/main/java/io/permazen/kv/caching/CachingKVStore.java`)
- **Description:** CachingKVStore does not track a closed flag in `find()`. When `close()` is called (lines 370-379), it discards all ranges (cancelling active loader futures) and invokes `super.close()`, but any thread concurrently blocked in `future.get()` (line 621) catches `CancellationException` (line 624), loops back into `find()`, and creates a new KVRange and background Loader on the already-closed store (and post-close calls also spawn new loaders). In `CachingKVTransaction.commit()` (line 180), `this.cachingKV.close()` is specifically called to stop background reads before `writes.applyTo(this.inner)` and `this.inner.commit()`, so a concurrent reader can defeat this and issue `inner.getRange()` concurrently with commit.
- **Suggested Fix:** Track a `closed` boolean under `synchronized (this)` in CachingKVStore, set it in `close()`, and check it at the start of every `find()` loop iteration (throwing an appropriate exception such as IllegalStateException or StaleKVTransactionException if closed and `this.error == null`).

#### 9. [Medium] Unsafe publication race in Loader constructor: this.limit assigned after executor.submit(this)

- **Severity:** Medium
- **Category:** Concurrency / Memory Visibility
- **Location:** [`CachingKVStore.java:568-570, 828-841, 912-914`](permazen-kv-caching/src/main/java/io/permazen/kv/caching/CachingKVStore.java#L568-L570) (`permazen-kv-caching/src/main/java/io/permazen/kv/caching/CachingKVStore.java`)
- **Description:** In the Loader constructor, `this.taskFuture = CachingKVStore.this.executor.submit(this)` (line 838) is executed before `this.range.setLoader(this.reverse, this)` (line 839) and before the final field `this.limit = limit` (line 840). Because `this` escapes the constructor before `this.limit` is assigned and `Loader.run()` reads `this.limit` on lines 912-914 without acquiring `CachingKVStore.this`, there is no happens-before edge and JLS final-field freeze guarantees do not apply. The executor thread can observe `this.limit == null` for a non-null limit, invoking `super.getRange` with an unbounded endpoint (causing AssertionError at lines 953/960, wrong range loading, or IllegalArgumentException in `toDouble(null)` at line 1076 on empty reverse ranges). Additionally, if `executor.submit(this)` throws (e.g., RejectedExecutionException), the primordial KVRange already inserted at lines 568-570 is left in `this.ranges` and `this.lru` with no loader, violating the primordial-range invariant (`sanityCheck()` lines 697-699).
- **Suggested Fix:** Assign `this.limit = limit` before `executor.submit(this)`, and ensure `this.range.setLoader(this.reverse, this)` is set cleanly (and if `executor.submit(this)` throws, discard any newly created primordial range so invariants are preserved).

#### 10. [Medium] CachingKVStore does not override adjustCounter() or apply(), silently mutating underlying store without cache invalidation

- **Severity:** Medium
- **Category:** API Contract / Cache Consistency
- **Location:** [`CachingKVStore.java:88, 343-356`](permazen-kv-caching/src/main/java/io/permazen/kv/caching/CachingKVStore.java#L88) (`permazen-kv-caching/src/main/java/io/permazen/kv/caching/CachingKVStore.java`)
- **Description:** CachingKVStore extends CloseableForwardingKVStore (which extends ForwardingKVStore) and documents that all attempts to modify it throw UnsupportedOperationException, overriding put(), remove(), and removeRange() (lines 343-356). However, it fails to override `adjustCounter(ByteData, long)` and `apply(Mutations)`, so those methods inherit ForwardingKVStore's delegation directly to the underlying KVStore. Invoking either method on a CachingKVStore silently mutates the underlying store without throwing UnsupportedOperationException and without invalidating cached ranges, causing stale reads and cache inconsistency.
- **Suggested Fix:** Override `adjustCounter(ByteData, long)` and `apply(Mutations)` in CachingKVStore to throw `UnsupportedOperationException`.

#### 11. [Medium] Loader.stop() interrupts its own worker thread on normal completion before closing the underlying iterator

- **Severity:** Medium
- **Category:** Concurrency / Resource Cleanup
- **Location:** [`CachingKVStore.java:887-901, 912-916, 1149-1153`](permazen-kv-caching/src/main/java/io/permazen/kv/caching/CachingKVStore.java#L887-L901) (`permazen-kv-caching/src/main/java/io/permazen/kv/caching/CachingKVStore.java`)
- **Description:** When `Loader.load()` terminates normally (end of iteration, merge, or `maxRangeBytes` reached), line 1150 calls `this.stop()`, which calls `this.taskFuture.cancel(true)` (line 896) on the worker thread's own currently executing FutureTask. Because the FutureTask is still in NEW state, `cancel(true)` interrupts the current thread immediately before `load()` returns and the try-with-resources block (lines 912-916) invokes `iterator.close()`. Any interruptible I/O or locking in the underlying `CloseableIterator.close()` can be spuriously interrupted, and any resulting exception is swallowed because `this.isStopped()` is now true (line 921).
- **Suggested Fix:** Avoid calling `this.taskFuture.cancel(true)` when `stop()` is invoked from the loader's own thread on normal exit (or track the loader thread / pass a `boolean cancelTask` parameter to `stop()`).

#### 12. [Medium] CachingKVTransaction CachingConfig getters/setters are disconnected from internal CachingKVStore

- **Severity:** Medium
- **Category:** Configuration Bug
- **Location:** [`CachingKVTransaction.java:31, 53-59`](permazen-kv-caching/src/main/java/io/permazen/kv/caching/CachingKVTransaction.java#L31) (`permazen-kv-caching/src/main/java/io/permazen/kv/caching/CachingKVTransaction.java`)
- **Description:** CachingKVTransaction extends AbstractCachingConfig (line 31) and therefore inherits its own independent CachingConfig fields, yet its constructor copies the database's configuration into `this.cachingKV` (line 57) rather than `this`, and none of the CachingConfig getters or setters are overridden to delegate to `this.cachingKV`. Consequently, getters on a CachingKVTransaction return hard-coded defaults instead of the database's settings, and calling setters (e.g., `tx.setReadAhead(false)`, `tx.setMaxRangeBytes(...)`) mutates unused fields with zero effect on `this.cachingKV`.
- **Suggested Fix:** Have CachingKVTransaction implement CachingConfig directly (instead of extending AbstractCachingConfig) and delegate all CachingConfig getters and setters to `this.cachingKV`.

#### 13. [Medium] CachingKVTransaction violates StaleKVTransactionException contract and rolls back inner before stopping loaders

- **Severity:** Medium
- **Category:** Transaction Lifecycle / API Contract
- **Location:** [`CachingKVTransaction.java:81-86, 173-199`](permazen-kv-caching/src/main/java/io/permazen/kv/caching/CachingKVTransaction.java#L81-L86) (`permazen-kv-caching/src/main/java/io/permazen/kv/caching/CachingKVTransaction.java`)
- **Description:** CachingKVTransaction has two lifecycle bugs: (1) `rollback()` (lines 193-199) invokes `this.inner.rollback()` before `this.close()` / `this.cachingKV.close()`, allowing active background Loader threads to keep reading from the already-rolled-back inner transaction and fail with exceptions while `!this.isStopped()` (unlike `commit()` line 180, which closes `this.cachingKV` first). (2) CachingKVTransaction tracks no closed/stale state after `commit()` or `rollback()`: after `rollback()`, `this.view` is still mutable so `put`/`remove`/`removeRange`/`adjustCounter` succeed silently and `get` returns buffered writes; after `commit()`, `put`/`remove` throw `IllegalStateException` instead of `StaleKVTransactionException` and `get` for locally written keys returns buffered values instead of throwing `StaleKVTransactionException`, violating the `KVTransaction` contract.
- **Suggested Fix:** Close `this.cachingKV` before calling `this.inner.rollback()`, track a transaction-closed flag checked on all `KVStore` and `KVTransaction` operations (other than `rollback()`/`close()`/status queries) to throw `StaleKVTransactionException` once committed, rolled back, or closed.

#### 14. [Low] setMaxRangeBytes() validates maxRanges instead of maxRangeBytes in AbstractCachingConfig and CachingKVStore

- **Severity:** Low
- **Category:** Input Validation / Copy-Paste Bug
- **Location:** [`AbstractCachingConfig.java:33-36`](permazen-kv-caching/src/main/java/io/permazen/kv/caching/AbstractCachingConfig.java#L33-L36) (`permazen-kv-caching/src/main/java/io/permazen/kv/caching/AbstractCachingConfig.java`)
- **Description:** Both `AbstractCachingConfig.setMaxRangeBytes(long)` (line 34) and `CachingKVStore.setMaxRangeBytes(long)` (line 262) check `Preconditions.checkArgument(maxRanges > 0, "maxRangeBytes <= 0")` — checking the `maxRanges` field instead of the `maxRangeBytes` parameter. Because `maxRanges` is always positive, zero or negative `maxRangeBytes` values are silently accepted, violating the CachingConfig contract.
- **Suggested Fix:** Fix the precondition check to `Preconditions.checkArgument(maxRangeBytes > 0, "maxRangeBytes <= 0")` in both `AbstractCachingConfig.java:34` and `CachingKVStore.java:262`.

#### 15. [Low] CachingKVStore.rtt is never updated with actual RTT measurements

- **Severity:** Low
- **Category:** Logic Bug / Missing Update
- **Location:** [`CachingKVStore.java:202, 250, 1078-1083`](permazen-kv-caching/src/main/java/io/permazen/kv/caching/CachingKVStore.java#L202) (`permazen-kv-caching/src/main/java/io/permazen/kv/caching/CachingKVStore.java`)
- **Description:** `CachingKVStore.rtt` (line 202) is initialized with `rttEstimate` (line 250) and read in `find()` and `getRttEstimate()`, but `this.rtt.add(...)` is never called anywhere (notably missing when `numKeysLoaded == 0` at lines 1078-1083). As a result, `CachingKVStore.getRttEstimate()` always returns the initial estimate and `CachingKVDatabase.updateRttEstimate()` never adapts to actual round-trip times as documented.
- **Suggested Fix:** Record the measured RTT via `CachingKVStore.this.rtt.add(Math.max(0, now - this.startTime))` when `numKeysLoaded == 0` (when the first key or end-of-iteration arrives).

#### 16. [Low] Unsynchronized access to non-volatile double fields waitFactor and rtt in CachingKVStore

- **Severity:** Low
- **Category:** Concurrency / Memory Visibility
- **Location:** [`CachingKVStore.java:288-298, 388-390`](permazen-kv-caching/src/main/java/io/permazen/kv/caching/CachingKVStore.java#L288-L298) (`permazen-kv-caching/src/main/java/io/permazen/kv/caching/CachingKVStore.java`)
- **Description:** `CachingKVStore.getWaitFactor()` (line 289) and `setWaitFactor(double)` (line 294) are not `synchronized`, unlike all other CachingConfig accessors in CachingKVStore and unlike `find()` (line 404) which reads `this.waitFactor` under `synchronized (this)`. Similarly `getRttEstimate()` (line 388) reads `this.rtt.get()` without synchronization. Non-volatile 64-bit `double` fields are not guaranteed atomic or visible across threads (JLS §17.7).
- **Suggested Fix:** Make `getWaitFactor()`, `setWaitFactor(double)`, and `getRttEstimate()` `synchronized` on `CachingKVStore`.

#### 17. [Low] Unsafe direct comparison of System.nanoTime() values via double arithmetic

- **Severity:** Low
- **Category:** Timing / Overflow Bug
- **Location:** [`CachingKVStore.java:530`](permazen-kv-caching/src/main/java/io/permazen/kv/caching/CachingKVStore.java#L530) (`permazen-kv-caching/src/main/java/io/permazen/kv/caching/CachingKVStore.java`)
- **Description:** Line 530 compares two `System.nanoTime()` values directly via `now >= loader.getStartTime() + 1.2 * this.rtt.get()`. This converts arbitrary 64-bit `nanoTime()` longs to 53-bit `double` (losing precision after ~104 days of monotonic uptime) and fails if `System.nanoTime()` wraps across `Long.MAX_VALUE`.
- **Suggested Fix:** Compute elapsed time via subtraction: `(now - loader.getStartTime()) >= 1.2 * this.rtt.get()`.

#### 18. [Low] CachingKVStore ignores readAhead=false when a neighboring cached range exists beyond limit

- **Severity:** Low
- **Category:** Logic Bug / Configuration
- **Location:** [`CachingKVStore.java:583-596`](permazen-kv-caching/src/main/java/io/permazen/kv/caching/CachingKVStore.java#L583-L596) (`permazen-kv-caching/src/main/java/io/permazen/kv/caching/CachingKVStore.java`)
- **Description:** In `CachingKVStore.find()` (lines 583-596), when a non-primordial neighboring range `nextRange` exists, `actualLimit` is unconditionally set to `nextRange.getMin()` (forward) or `nextRange.getMax()` (reverse) even when `this.readAhead` is `false` and `nextRange` lies beyond the caller's `limit`. Thus disabling `readAhead` still reads ahead across the entire gap to the next cached range.
- **Suggested Fix:** When `this.readAhead` is `false`, only tighten `actualLimit` toward `start` (i.e., `min(limit, nextRange.getMin())` for forward and `max(limit, nextRange.getMax())` for reverse), never extend it past `limit`.

### permazen-kv-cockroach

_3 finding(s): 2 Medium, 1 Low_

#### 1. [Medium] CockroachKVDatabase.postBeginTransaction() ignores per-transaction IsolationLevel options

- **Severity:** Medium
- **Category:** Transaction/MVCC Bug
- **Location:** [`CockroachKVDatabase.java:50-54`](permazen-kv-cockroach/src/main/java/io/permazen/kv/cockroach/CockroachKVDatabase.java#L50-L54) (`permazen-kv-cockroach/src/main/java/io/permazen/kv/cockroach/CockroachKVDatabase.java`)
- **Description:** `SQLKVDatabase.createTransaction(Map<String, ?> options)` extracts a per-transaction `txIsolationLevel` from `options` (supporting `SQLKVDatabase.OPTION_ISOLATION` and Spring `@Transactional(isolation = ...)`) and applies it via `connection.setTransactionIsolation(...)` (lines 283, 289). However, `CockroachKVDatabase.postBeginTransaction(Connection)` (lines 50-54) unconditionally executes `SET TRANSACTION ISOLATION LEVEL ` using `this.isolationLevel` (the database-wide default) rather than the transaction's configured isolation level, silently overriding any per-transaction isolation level option.
- **Suggested Fix:** Determine the SQL isolation level from `connection.getTransactionIsolation()` (or pass `txIsolationLevel` to `postBeginTransaction(Connection, IsolationLevel)`) instead of always reading `this.isolationLevel`.

#### 2. [Medium] CockroachKVDatabase.wrapException() throws NullPointerException on null SQLState/message and omits SQLSTATE 40001

- **Severity:** Medium
- **Category:** NullPointerException
- **Location:** [`CockroachKVDatabase.java:84-96`](permazen-kv-cockroach/src/main/java/io/permazen/kv/cockroach/CockroachKVDatabase.java#L84-L96) (`permazen-kv-cockroach/src/main/java/io/permazen/kv/cockroach/CockroachKVDatabase.java`)
- **Description:** In `CockroachKVDatabase.wrapException(SQLKVTransaction, SQLException)` (lines 84-96): (1) Line 86 performs `switch (state)` where `state = e.getSQLState()`. Per the JDBC specification, `SQLException.getSQLState()` can return `null` (e.g., on driver-generated, connection-pool, or timeout errors), causing an immediate `NullPointerException` that masks the original `SQLException`. (2) Line 92 evaluates `e.getMessage().contains("restart transaction")` without null-checking `e.getMessage()`, also throwing `NullPointerException` when `getMessage()` is `null`. (3) The `switch` omits SQLSTATE `"40001"` (`serialization_failure`), which is CockroachDB's standard retryable transaction error code (having replaced pre-1.0 `"CR000"`), relying solely on fragile substring matching of `"restart transaction"` in the message text.
- **Suggested Fix:** Guard `state != null` before switching (or use `if` checks), add `case "40001":` for CockroachDB serialization failures, and guard `e.getMessage() != null && e.getMessage().contains("restart transaction")`.

#### 3. [Low] CockroachKVDatabase.quote() fails to escape embedded double quotes (SQL injection / broken identifier quoting)

- **Severity:** Low
- **Category:** Security
- **Location:** [`CockroachKVDatabase.java:71-73`](permazen-kv-cockroach/src/main/java/io/permazen/kv/cockroach/CockroachKVDatabase.java#L71-L73) (`permazen-kv-cockroach/src/main/java/io/permazen/kv/cockroach/CockroachKVDatabase.java`)
- **Description:** `CockroachKVDatabase.quote(String name)` (lines 71-73) returns `"\"" + name + "\""` without escaping embedded double-quote characters (`"` must be doubled as `""` in PostgreSQL/CockroachDB SQL) and without checking for null (violating `SQLKVDatabase.quote()`'s `@throws IllegalArgumentException if name is null`). Any table or column name containing `"` breaks out of the identifier quoting, causing SQL syntax errors or SQL injection if dynamic names are supplied. (Note also that line 68's Javadoc erroneously states "in backticks".)
- **Suggested Fix:** Validate `Preconditions.checkArgument(name != null, "null name");` and escape embedded double quotes: `return "\"" + name.replace("\"", "\"\"") + "\"";` (and fix line 68's Javadoc).

### permazen-kv-fdb

_7 finding(s): 4 High, 2 Medium, 1 Low_

#### 1. [High] FoundationKVImplementation.buildConfig() crashes when optional --fdb-prefix is omitted

- **Severity:** High
- **Category:** Null Handling / Logic Bug
- **Location:** [`FoundationKVImplementation.java:47-54, 85-90`](permazen-kv-fdb/src/main/java/io/permazen/kv/fdb/FoundationKVImplementation.java#L47-L54) (`permazen-kv-fdb/src/main/java/io/permazen/kv/fdb/FoundationKVImplementation.java`)
- **Description:** The --fdb-prefix option is optional and has no default value, so this.keyPrefixOption.value(options) returns null when --fdb-prefix is omitted. buildConfig() passes that null prefix to new Config(clusterFile, null), whose constructor at line 87 enforces Preconditions.checkArgument(prefix != null, "null prefix"), causing an immediate IllegalArgumentException whenever --fdb is used without --fdb-prefix. Both getDescription() (line 73) and FoundationKVDatabase.setKeyPrefix() explicitly permit a null prefix.
- **Suggested Fix:** Allow prefix to be null in FoundationKVImplementation.Config(File, ByteData) (remove the non-null precondition on prefix), or configure keyPrefixOption with .defaultsTo(ByteData.empty()).

#### 2. [High] FoundationKVStore.get() throws IllegalArgumentException on missing keys

- **Severity:** High
- **Category:** Null Handling / API Contract Violation
- **Location:** [`FoundationKVStore.java:75-84`](permazen-kv-fdb/src/main/java/io/permazen/kv/fdb/FoundationKVStore.java#L75-L84) (`permazen-kv-fdb/src/main/java/io/permazen/kv/fdb/FoundationKVStore.java`)
- **Description:** FoundationKVStore.get() passes the result of this.tx.get(...).get() directly to ByteData.of(...). In FoundationDB's Java API (fdb-java FutureResult), ReadTransaction.get(byte[]).get() returns null when the key does not exist, and ByteData.of(byte...) enforces Preconditions.checkArgument(data != null, "null data"). Consequently, looking up any non-existent key reliably throws IllegalArgumentException instead of returning null as required by KVStore.get().
- **Suggested Fix:** Check the byte[] returned by this.tx.get(...).get() for null before wrapping: final byte[] value = this.tx.get(this.addPrefix(key).toByteArray()).get(); return value != null ? ByteData.of(value) : null;

#### 3. [High] FoundationKVStore.getAtLeast()/getAtMost() throw INVERTED_RANGE instead of returning null on minKey >= maxKey or 0xff minKey

- **Severity:** High
- **Category:** Logic Bug / Edge Cases / API Contract Violation
- **Location:** [`FoundationKVStore.java:87-98, 114-125, 170-176`](permazen-kv-fdb/src/main/java/io/permazen/kv/fdb/FoundationKVStore.java#L87-L98) (`permazen-kv-fdb/src/main/java/io/permazen/kv/fdb/FoundationKVStore.java`)
- **Description:** KVStore.getAtLeast(minKey, maxKey) and KVStore.getAtMost(maxKey, minKey) require returning null whenever minKey >= maxKey. FoundationKVStore omits this check in both methods; when minKey > maxKey, buildRange() constructs an inverted Range (begin > end), causing FDB to throw FDBException (INVERTED_RANGE, code 2005) instead of returning null. Similarly, getAtMost() does not check minKey.startsWith(MAX_KEY): if minKey starts with 0xff (e.g., 0xff01) and maxKey is null (or starts with 0xff, which line 96 turns into null), buildRange() produces [prefix||0xff01, prefix||0xff), triggering INVERTED_RANGE / KEY_OUTSIDE_LEGAL_RANGE. Additionally, buildRange() (line 171) only clamps maxKey starting with 0xff when keyPrefix == null, and getFirstInRange() (line 116) passes ROW_LIMIT_UNLIMITED instead of 1, fetching extra keys and adding overly broad FDB read conflict ranges.
- **Suggested Fix:** In both getAtLeast() and getAtMost(), return null if minKey != null && minKey.startsWith(MAX_KEY), normalize maxKey = null if maxKey != null && maxKey.startsWith(MAX_KEY), return null if minKey != null && maxKey != null && minKey.compareTo(maxKey) >= 0, and pass row limit 1 to this.tx.getRange(...) in getFirstInRange().

#### 4. [High] FoundationKVTransaction fails to catch CompletionException and iterator FDBExceptions in getAtLeast/getAtMost/getRange

- **Severity:** High
- **Category:** Transaction / Exception Handling / Resource Leak
- **Location:** [`FoundationKVTransaction.java:149-176`](permazen-kv-fdb/src/main/java/io/permazen/kv/fdb/FoundationKVTransaction.java#L149-L176) (`permazen-kv-fdb/src/main/java/io/permazen/kv/fdb/FoundationKVTransaction.java`)
- **Description:** In fdb-java, RangeQuery$AsyncRangeIterator.hasNext() and next() invoke CompletableFuture.join(), which wraps FDBException in java.util.concurrent.CompletionException. (1) FoundationKVStore.getFirstInRange() does not unwrap CompletionException and FoundationKVTransaction.getAtLeast()/getAtMost() only catch FDBException, never CompletionException, so async FDB errors such as TRANSACTION_TOO_OLD or TRANSACTION_TIMED_OUT escape unwrapped without closing the transaction or converting to RetryKVTransactionException/KVTransactionTimeoutException. (2) FoundationKVTransaction.getRange() returns the raw CloseableIterator from FoundationKVStore/MutableView; FDB range fetches happen lazily during iteration (hasNext()/next()/remove()) outside FoundationKVTransaction's try/catch blocks, so any FDBException/CompletionException during iteration escapes unwrapped and leaves the transaction open.
- **Suggested Fix:** Unwrap CompletionException with an FDBException cause in FoundationKVStore.getFirstInRange() and in the CloseableIterator returned by getRange(), and wrap the CloseableIterator returned by FoundationKVTransaction.getRange() so FDBException thrown during hasNext()/next()/remove() closes the transaction and rethrows this.wrapException(e).

#### 5. [Medium] FoundationKVDatabase.start() ignores configured Executor and stop() leaks Database handle

- **Severity:** Medium
- **Category:** Lifecycle / Resource Leak / Logic Bug
- **Location:** [`FoundationKVDatabase.java:138-158`](permazen-kv-fdb/src/main/java/io/permazen/kv/fdb/FoundationKVDatabase.java#L138-L158) (`permazen-kv-fdb/src/main/java/io/permazen/kv/fdb/FoundationKVDatabase.java`)
- **Description:** Two lifecycle bugs in FoundationKVDatabase: (1) start() calls this.fdb.open(this.clusterFilePath) before this.fdb.startNetwork(this.executor). In fdb-java, FDB.open() automatically calls startNetwork() with the default executor and sets netStarted = true, causing the subsequent startNetwork(this.executor) call to immediately return as a no-op; thus setExecutor() never takes effect. (2) stop() calls this.fdb.stopNetwork() and clears this.database without calling this.database.close(), leaking the native FDBDatabase handle.
- **Suggested Fix:** In start(), invoke startNetwork(this.executor) / startNetwork() before fdb.open(this.clusterFilePath). In stop(), close this.database before calling this.fdb.stopNetwork().

#### 6. [Medium] FoundationKVTransaction.wrapException() misclassifies non-retryable FDB errors < 1500 as retryable

- **Severity:** Medium
- **Category:** Transaction / Retryability Bug
- **Location:** [`FoundationKVTransaction.java:248-254`](permazen-kv-fdb/src/main/java/io/permazen/kv/fdb/FoundationKVTransaction.java#L248-L254) (`permazen-kv-fdb/src/main/java/io/permazen/kv/fdb/FoundationKVTransaction.java`)
- **Description:** FoundationKVTransaction.wrapException(FDBException) treats every error with e.getCode() < 1500 as retryable (RetryKVTransactionException) instead of consulting FDBException.isRetryable(). Numerous non-retryable FDB errors have codes below 1500 (e.g., TRANSACTION_CANCELLED=1025, TOO_MANY_WATCHES=1032, WATCHES_DISABLED=1034, ACCESSED_UNREADABLE=1036, DATABASE_LOCKED=1038, EXTERNAL_CLIENT_ALREADY_LOADED=1040, BROKEN_PROMISE=1100, OPERATION_CANCELLED=1101, FUTURE_RELEASED=1102), causing callers to spuriously retry fatal errors.
- **Suggested Fix:** Replace `if (e.getCode() < 1500)` with `if (e.isRetryable())`.

#### 7. [Low] Missing closed-transaction check in setTimeout() and missing 0xff key checks in watchKey()/adjustCounter()

- **Severity:** Low
- **Category:** API Contract Violation / Input Validation
- **Location:** [`FoundationKVTransaction.java:79-95`](permazen-kv-fdb/src/main/java/io/permazen/kv/fdb/FoundationKVTransaction.java#L79-L95) (`permazen-kv-fdb/src/main/java/io/permazen/kv/fdb/FoundationKVTransaction.java`)
- **Description:** FoundationKVTransaction.setTimeout() does not check if this.closed is true (or catch FDBException); calling it on a closed transaction invokes this.tx.options().setTimeout() on a closed native FDB Transaction, throwing IllegalStateException("Cannot access closed object") instead of StaleKVTransactionException. Additionally, FoundationKVTransaction.watchKey() (lines 85-95) and FoundationKVStore.adjustCounter() (FoundationKVStore.java lines 160-162) fail to reject keys starting with 0xff with IllegalArgumentException (unlike get/put/remove), allowing prefix||0xff... mutations/watches when keyPrefix != null or closing the transaction with KVTransactionException when keyPrefix == null.
- **Suggested Fix:** Check `if (this.closed) throw new StaleKVTransactionException(this);` and catch/wrap FDBException in setTimeout(), and add `Preconditions.checkArgument(!key.startsWith(FoundationKVStore.MAX_KEY), "key starts with 0xff")` to watchKey() and FoundationKVStore.adjustCounter().

### permazen-kv-leveldb

_5 finding(s): 1 High, 2 Medium, 2 Low_

#### 1. [High] LevelDBAtomicKVStore.apply() uses `return` instead of `continue`, silently dropping the entire WriteBatch

- **Severity:** High
- **Category:** Logic / Silent Data Loss Bug
- **Location:** [`LevelDBAtomicKVStore.java:380-403`](permazen-kv-leveldb/src/main/java/io/permazen/kv/leveldb/LevelDBAtomicKVStore.java#L380-L403) (`permazen-kv-leveldb/src/main/java/io/permazen/kv/leveldb/LevelDBAtomicKVStore.java`)
- **Description:** In LevelDBAtomicKVStore.apply(Mutations, boolean), when decoding an existing counter value for a counter adjustment, catching IllegalArgumentException executes `return;` (line 394) instead of `continue;`. This immediately exits apply() BEFORE `this.db.write(batch, ...)` at line 403, silently discarding EVERY remove, put, and valid counter adjustment in the entire Mutations batch while returning normally as if all mutations succeeded.
- **Suggested Fix:** Change `return;` at line 394 to `continue;` so an invalid counter encoding only skips that adjustment and does not abort committing the entire WriteBatch.

#### 2. [Medium] Direct KVStore operations on LevelDBAtomicKVStore race with apply() and stop()

- **Severity:** Medium
- **Category:** Concurrency / Thread Safety Bug
- **Location:** [`LevelDBAtomicKVStore.java:305-333, 344-407`](permazen-kv-leveldb/src/main/java/io/permazen/kv/leveldb/LevelDBAtomicKVStore.java#L305-L333) (`permazen-kv-leveldb/src/main/java/io/permazen/kv/leveldb/LevelDBAtomicKVStore.java`)
- **Description:** LevelDBAtomicKVStore is annotated @ThreadSafe and synchronizes apply() and stop(), but extends ForwardingKVStore where delegate() releases the lock immediately after returning this.kv. Consequently, direct KVStore operations (get, put, remove, removeRange, adjustCounter) execute without holding LevelDBAtomicKVStore's lock. A concurrent put() or removeRange() can interleave between apply()'s removeRange scan or counter read and db.write(batch), breaking atomicity and KVStore linearizability; and a concurrent stop() can close this.db while another thread is actively inside native/Java DB operations.
- **Suggested Fix:** Synchronize mutating KVStore methods (or use a ReadWriteLock guarding reads/iterators against stop() and serializing writers with apply()).

#### 3. [Medium] LevelDBAtomicKVStore.apply() reads stale pre-batch values for counter adjustments

- **Severity:** Medium
- **Category:** Logic / Contract Violation
- **Location:** [`LevelDBAtomicKVStore.java:351-403`](permazen-kv-leveldb/src/main/java/io/permazen/kv/leveldb/LevelDBAtomicKVStore.java#L351-L403) (`permazen-kv-leveldb/src/main/java/io/permazen/kv/leveldb/LevelDBAtomicKVStore.java`)
- **Description:** AtomicKVStore.apply() and Mutations require mutations to be applied in order: removes, puts, then adjusts (so adjusts observe removes and puts from the same batch). In LevelDBAtomicKVStore.apply(), removes and puts are staged into a LevelDB WriteBatch, but the adjusts loop reads `this.kv.get(key)` (line 387) directly from the pre-batch LevelDB state. If a Mutations batch contains a put or remove and an adjust for the same key, the adjust reads the stale pre-batch value and overwrites the batch's put/remove with staleOldValue + diff.
- **Suggested Fix:** Resolve each adjusted key against the puts and remove ranges already processed in the current apply() batch before falling back to this.kv.get(key).

#### 4. [Low] LevelDBAtomicKVStore leaks JVM shutdown hook and strong reference after stop()

- **Severity:** Low
- **Category:** Memory / Resource Leak
- **Location:** [`LevelDBAtomicKVStore.java:298-300, 305-325, 416-424`](permazen-kv-leveldb/src/main/java/io/permazen/kv/leveldb/LevelDBAtomicKVStore.java#L298-L300) (`permazen-kv-leveldb/src/main/java/io/permazen/kv/leveldb/LevelDBAtomicKVStore.java`)
- **Description:** start() registers a JVM shutdown hook `new Thread(this::stop)` that is never unregistered in stop(). The shutdown hook retains a strong reference to the LevelDBAtomicKVStore instance until JVM exit, leaking memory for dynamically created/stopped instances and preventing finalize() (lines 416-424) from ever running after start() is called.
- **Suggested Fix:** Store the shutdown hook Thread reference and remove it via Runtime.getRuntime().removeShutdownHook() in stop() (catching IllegalStateException if JVM shutdown is already in progress), or use a WeakReference in the hook.

#### 5. [Low] LevelDBUtil.getDefaultDBFactory() fails to fall back on LinkageError/UnsatisfiedLinkError or null TCCL

- **Severity:** Low
- **Category:** Exception Handling / Classloading Bug
- **Location:** [`LevelDBUtil.java:62-72`](permazen-kv-leveldb/src/main/java/io/permazen/kv/leveldb/LevelDBUtil.java#L62-L72) (`permazen-kv-leveldb/src/main/java/io/permazen/kv/leveldb/LevelDBUtil.java`)
- **Description:** LevelDBUtil.getDefaultDBFactory() catches only Exception when attempting to load and instantiate JniDBFactory before falling back to Iq80DBFactory. If leveldbjni is on the classpath on an unsupported OS/architecture, native library loading in JniDBFactory's static initializer throws UnsatisfiedLinkError / ExceptionInInitializerError (or NoClassDefFoundError), which are LinkageError subclasses (Error, not Exception) and abort instead of falling back to pure-Java Iq80DBFactory. Additionally, if Thread.currentThread().getContextClassLoader() is null, Class.forName(className, false, null) uses only the bootstrap classloader and fails to find application classpath factories.
- **Suggested Fix:** Catch LinkageError alongside Exception when trying fallback factories, and fall back to LevelDBUtil.class.getClassLoader() when the thread context classloader is null.

### permazen-kv-lmdb

_4 finding(s): 1 High, 2 Medium, 1 Low_

#### 1. [High] LMDBKVTransaction releases lock before native LMDB operations, risking native use-after-free on concurrent commit/rollback/stop

- **Severity:** High
- **Category:** Concurrency / Native Use-After-Free Bug
- **Location:** [`LMDBKVTransaction.java:32-33, 73-96, 129-135`](permazen-kv-lmdb/src/main/java/io/permazen/kv/lmdb/LMDBKVTransaction.java#L32-L33) (`permazen-kv-lmdb/src/main/java/io/permazen/kv/lmdb/LMDBKVTransaction.java`)
- **Description:** LMDBKVTransaction is annotated @ThreadSafe and extends ForwardingKVStore, where synchronized delegate() (line 129) returns this.kv/this.delegate and releases the lock before ForwardingKVStore calls LMDBKVStore.get()/put()/remove()/getRange()/removeRange(). LMDBKVStore only checks the AtomicBoolean closed flag before invoking native liblmdb functions with this.tx. If another thread calls tx.commit(), tx.rollback(), or LMDBKVDatabase.stop() concurrently with an active KVStore operation, this.tx.abort()/commit() frees the native MDB_txn* pointer while the first thread is executing inside liblmdb, risking JVM SIGSEGV/use-after-free (and aborting a write transaction from a non-owner thread in stop() violates liblmdb's thread-owned write-mutex rule).
- **Suggested Fix:** Serialize all KVStore operations and commit()/rollback() using the transaction's monitor (or a read/write lock) so native MDB_txn* is never freed while in use by another thread, and clearly document single-thread write-transaction ownership constraints for LMDB.

#### 2. [Medium] LMDBKVDatabase.start() leaves closed non-null Env on openDbi() failure

- **Severity:** Medium
- **Category:** Lifecycle / State Corruption Bug
- **Location:** [`LMDBKVDatabase.java:209-219`](permazen-kv-lmdb/src/main/java/io/permazen/kv/lmdb/LMDBKVDatabase.java#L209-L219) (`permazen-kv-lmdb/src/main/java/io/permazen/kv/lmdb/LMDBKVDatabase.java`)
- **Description:** In LMDBKVDatabase.start(), after opening this.env (line 209), if this.env.openDbi(...) (line 214) throws an exception, the finally block closes this.env (line 218) but NEVER resets this.env to null. This leaves LMDBKVDatabase permanently stuck in a corrupted half-started state where this.env points to a closed Env and this.db is null: subsequent start() calls return immediately as no-ops, configuration setters throw IllegalStateException("already started"), and createTransaction() creates broken transactions with a closed Env and null Dbi.
- **Suggested Fix:** In the finally block when !ok, close this.env inside a try/finally that unconditionally sets this.env = null (and this.db = null).

#### 3. [Medium] LMDBKVTransaction leaks native LMDB Txn on initialization/cleanup failure and LMDBKVDatabase.stop() can leak Env

- **Severity:** Medium
- **Category:** Resource Leak / Deadlock Bug
- **Location:** [`LMDBKVTransaction.java:73-96, 141-151`](permazen-kv-lmdb/src/main/java/io/permazen/kv/lmdb/LMDBKVTransaction.java#L73-L96) (`permazen-kv-lmdb/src/main/java/io/permazen/kv/lmdb/LMDBKVTransaction.java`)
- **Description:** In LMDBKVTransaction.buildKV() (lines 146-148), this.tx is opened via env.txnRead()/txnWrite() before calling this.createKVStore(this.db, this.tx) and new MutableView(...). If createKVStore() throws, this.kv remains null while this.tx is open. Because rollback() (line 91) and commit() (line 78) check `if (this.kv != null)` before closing/aborting this.tx, the native LMDB transaction is permanently leaked (and permanently deadlocks all future write transactions if !readOnly). Similarly, in commit()/rollback() (lines 77-82, 90-95), this.closed is set to true before this.kv.close(), so if this.kv.close() throws, this.tx is never committed/aborted. Finally, in LMDBKVDatabase.stop() (lines 229-230), tx.rollback() is not wrapped in try/catch, so an exception from rolling back one transaction aborts stop() without rolling back remaining transactions or closing this.env.
- **Suggested Fix:** In buildKV(), wrap post-txn creation steps in try/finally and abort/null this.tx if initialization fails. Check `if (this.tx != null)` during cleanup and ensure this.tx.abort()/commit() runs even if this.kv.close() throws, and wrap tx.rollback() in try/catch inside LMDBKVDatabase.stop() (lines 229-230).

#### 4. [Low] LMDBKVDatabase misnames setEnvFlags() as setEnvBuilder(EnumSet<EnvFlags>)

- **Severity:** Low
- **Category:** API / Copy-Paste Bug
- **Location:** [`LMDBKVDatabase.java:133-173`](permazen-kv-lmdb/src/main/java/io/permazen/kv/lmdb/LMDBKVDatabase.java#L133-L173) (`permazen-kv-lmdb/src/main/java/io/permazen/kv/lmdb/LMDBKVDatabase.java`)
- **Description:** The setter for envFlags (matching getter getEnvFlags() at line 133) is mistakenly named setEnvBuilder(EnumSet<EnvFlags> flags) at line 147 instead of setEnvFlags(EnumSet<EnvFlags> flags), colliding with setEnvBuilder(Env.Builder<T> builder) at line 169. This breaks JavaBean property configuration (e.g., Spring/reflection looking for setEnvFlags) and makes setEnvBuilder(null) ambiguous at compile time.
- **Suggested Fix:** Rename setEnvBuilder(EnumSet<EnvFlags> flags) to setEnvFlags(EnumSet<EnvFlags> flags) (or add setEnvFlags and deprecate the misnamed overload if backward binary compatibility is needed).

### permazen-kv-mssql

_4 finding(s): 1 Critical, 1 High, 2 Medium_

#### 1. [Critical] MSSQLKVTransaction fails to override updateBatch() for 4-param MERGE PUT, causing data corruption, IndexOutOfBoundsException, and AssertionError

- **Severity:** Critical
- **Category:** Logic Bug
- **Location:** [`MSSQLKVTransaction.java:38-49`](permazen-kv-mssql/src/main/java/io/permazen/kv/mssql/MSSQLKVTransaction.java#L38-L49) (`permazen-kv-mssql/src/main/java/io/permazen/kv/mssql/MSSQLKVTransaction.java`)
- **Description:** MSSQLKVDatabase.createPutStatement() (lines 152-166) defines a 4-parameter SQL MERGE statement with placeholders in the order (?1=value, ?2=key, ?3=key, ?4=value). MSSQLKVTransaction overrides update(StmtType, ByteData...) (lines 38-49) to swizzle the 3 PUT parameters [key, value, value] into a 4-element array [value, key, key, value], which causes two severe bugs: (1) SQLKVTransaction.update() line 461 asserts `params.length == stmtType.getNumParams()`, where StmtType.PUT.getNumParams() is 3, so every single put() throws AssertionError whenever Java assertions (-ea) are enabled. (2) MSSQLKVTransaction does NOT override updateBatch(StmtType, List<ByteData>). When tx.apply(Mutations) runs SQLKVTransaction.applyBatch() (lines 231-239), putBatch contains 3 elements per put ([key0, val0, val0, key1, val1, val1, ...]), while SQLKVTransaction.updateBatch() (lines 483-511) reads numSqlParams (= 4) elements starting at paramIndex and advances paramIndex by numStmtParams (= 3). This binds ?1(value)=key0, ?2(key)=val0, ?3(key)=val0, ?4(value)=key1 — silently scrambling keys and values across adjacent entries (and executing corrupted batches if >1000 puts or >10MB) before throwing IndexOutOfBoundsException on the final entry, which bypasses `catch (SQLException)` and leaves earlier DELETE statements and any executed corrupted batches uncommitted in the open transaction.
- **Suggested Fix:** Rewrite `MSSQLKVDatabase.createPutStatement()` to use a 2-parameter MERGE statement (`MERGE ... USING (VALUES (?, ?)) AS source (k, v) ON target.k = source.k WHEN MATCHED THEN UPDATE SET v = source.v WHEN NOT MATCHED THEN INSERT (k, v) VALUES (source.k, source.v);` where `?1=key, ?2=value`) and remove the `update()` swizzle override in `MSSQLKVTransaction` (which works with both `update()`'s assertion and `updateBatch()`), or alternatively override `updateBatch()` in `MSSQLKVTransaction` and adjust `SQLKVTransaction.update()`'s parameter-count assertion.

#### 2. [High] MSSQLKVDatabase.setLargeKeys(true) always fails CREATE TABLE with SQL Server Error 1919 (VARBINARY(max) PRIMARY KEY)

- **Severity:** High
- **Category:** Logic Bug
- **Location:** [`MSSQLKVDatabase.java:119-135`](permazen-kv-mssql/src/main/java/io/permazen/kv/mssql/MSSQLKVDatabase.java#L119-L135) (`permazen-kv-mssql/src/main/java/io/permazen/kv/mssql/MSSQLKVDatabase.java`)
- **Description:** When `MSSQLKVDatabase.setLargeKeys(true)` is configured, `initializeDatabaseIfNecessary()` (lines 119-135) sets `keySize = "max"` and executes `create table ... (kv_key VARBINARY(max) NOT NULL PRIMARY KEY, ...)`. In Microsoft SQL Server, LOB types (`VARBINARY(max)`, `VARCHAR(max)`, `NVARCHAR(max)`) cannot be key columns in any index or `PRIMARY KEY` constraint, so `CREATE TABLE` unconditionally fails with SQL Server Error 1919 (`Column '...' in table '...' is of a type that is invalid for use as a key column in an index`).
- **Suggested Fix:** Remove `largeKeys` support for `PRIMARY KEY` `VARBINARY(max)` (or document/enforce SQL Server's actual index key byte limit — 900 bytes for clustered indexes / 1700 bytes for nonclustered indexes — and disallow `VARBINARY(max)` as a primary key column).

#### 3. [Medium] MSSQLKVDatabase ignores configured schema in DDL/DML and does not quote identifiers (SQL injection / reserved keyword breakage)

- **Severity:** Medium
- **Category:** Security
- **Location:** [`MSSQLKVDatabase.java:51-56, 119-135, 152-166`](permazen-kv-mssql/src/main/java/io/permazen/kv/mssql/MSSQLKVDatabase.java#L51-L56) (`permazen-kv-mssql/src/main/java/io/permazen/kv/mssql/MSSQLKVDatabase.java`)
- **Description:** `MSSQLKVDatabase` has two defects in table/column identifier handling: (1) `initializeDatabaseIfNecessary()` (lines 119-135) checks `sys.tables` joined with `sys.schemas` using `this.schema`, but the `create table` statement (line 127) and all DML statements (`createPutStatement()` and inherited `SQLKVDatabase` statements) omit the schema qualifier. If `setSchema()` is set to any schema other than the login's default schema, the table is created and queried in the default schema instead, and subsequent `start()` calls fail trying to re-create it. (2) `MSSQLKVDatabase` never overrides `SQLKVDatabase.quote(String)` and does not even call `this.quote(...)` in `initializeDatabaseIfNecessary()` (lines 127-129), leaving table/column names completely unquoted — breaking SQL on reserved words/spaces and permitting SQL injection if names are dynamically supplied.
- **Suggested Fix:** Override `quote(String name)` in `MSSQLKVDatabase` to validate non-null and return `"[" + name.replace("]", "]]") + "]"` (and use `this.quote(...)` in `initializeDatabaseIfNecessary()`), and qualify the table name with `this.quote(this.schema) + "." + this.quote(this.tableName)` consistently across DDL and DML.

#### 4. [Medium] MSSQLKVTransaction.setTimeout(0) sets LOCK_TIMEOUT 0 (immediate failure) instead of -1 (unlimited) and is unsynchronized

- **Severity:** Medium
- **Category:** API Contract Violation
- **Location:** [`MSSQLKVTransaction.java:28-35`](permazen-kv-mssql/src/main/java/io/permazen/kv/mssql/MSSQLKVTransaction.java#L28-L35) (`permazen-kv-mssql/src/main/java/io/permazen/kv/mssql/MSSQLKVTransaction.java`)
- **Description:** `KVTransaction.setTimeout(long timeout)` specifies `timeout` in milliseconds or `0` for unlimited. In `MSSQLKVTransaction.setTimeout(long)` (lines 28-35), calling `setTimeout(0)` executes `SET LOCK_TIMEOUT 0`. In Microsoft SQL Server, `SET LOCK_TIMEOUT 0` means do NOT wait at all (immediately fail with lock timeout error 1222 on any lock conflict), whereas unlimited waiting is `SET LOCK_TIMEOUT -1`. Furthermore, `timeout > Integer.MAX_VALUE` fails with SQL Server arithmetic overflow (Error 8115) because `LOCK_TIMEOUT` is a 32-bit signed integer. Finally, `setTimeout()` is unsynchronized (racing with other JDBC operations on `this.connection`) and does not check `this.stale` (executing SQL on a closed connection and throwing a generic `KVTransactionException` instead of `StaleKVTransactionException`).
- **Suggested Fix:** Synchronize `setTimeout(long)`, check `if (this.stale) throw new StaleKVTransactionException(this);` (via superclass), map `timeout == 0` to `-1`, and clamp positive values to `Integer.MAX_VALUE`: `final int lockTimeout = timeout == 0 ? -1 : (int)Math.min(timeout, Integer.MAX_VALUE);`.

### permazen-kv-mvstore

_4 finding(s): 1 Critical, 2 High, 1 Low_

#### 1. [Critical] MVStoreAtomicKVStore.apply() commits after each individual mutation (non-atomic) and ignores `sync`

- **Severity:** Critical
- **Category:** Atomicity / Durability Bug
- **Location:** [`MVStoreAtomicKVStore.java:78-95, 105-136`](permazen-kv-mvstore/src/main/java/io/permazen/kv/mvstore/MVStoreAtomicKVStore.java#L78-L95) (`permazen-kv-mvstore/src/main/java/io/permazen/kv/mvstore/MVStoreAtomicKVStore.java`)
- **Description:** MVStoreAtomicKVStore.apply(Mutations mutations, boolean sync) violates both the atomicity and durability contracts of AtomicKVStore.apply(): (1) It calls this::removeRange, this.put(), and this.adjustCounter() (which calls this.put()), and MVStoreAtomicKVStore overrides removeRange()/put() to invoke commitOrRollback() after every single call. Thus every individual range removal, put, and counter adjustment is committed as a separate MVStore version—concurrent readers observe partial batches, and an exception or crash mid-apply() leaves earlier mutations permanently committed and unrecoverable. (2) The `boolean sync` parameter is completely ignored; mvstore.sync() is never called when sync is true, so changes are only written to OS page cache by mvstore.commit() rather than durably fsynced.
- **Suggested Fix:** Validate mutations != null, apply all removes, puts, and counter adjustments directly against the underlying map without intermediate commits inside a try/finally that rolls back mvstore on any exception, commit once at the end, and call this.mvstore.sync() when sync is true. Ensure MVStore auto-commit cannot commit a half-applied batch concurrently.

#### 2. [High] MVMapSnapshot returns live mutable MVMap before first commit and registers version usage too late

- **Severity:** High
- **Category:** MVCC Isolation / Concurrency Bug
- **Location:** [`MVMapSnapshot.java:40-54`](permazen-kv-mvstore/src/main/java/io/permazen/kv/mvstore/MVMapSnapshot.java#L40-L54) (`permazen-kv-mvstore/src/main/java/io/permazen/kv/mvstore/MVMapSnapshot.java`)
- **Description:** MVMapSnapshot has two serious bugs: (1) When mvmap.getVersion() == -1 (true for any newly opened MVMap before its first commit, since MVStoreAtomicKVStore.doOpen() does not commit), line 41 passes the LIVE, MUTABLE mvmap directly to super(...) instead of a read-only versioned snapshot. Any snapshot taken before the first commit (including initial MVStoreKVDatabase transactions) sees subsequent live mutations (breaking MVCC isolation) and allows put()/remove() to mutate the live store. (2) When mvmap.getVersion() != -1, mvmap.openVersion(mvmap.getVersion()) executes in super(...) BEFORE mvmap.getStore().registerVersionUsage() at line 44; concurrent commits/compaction (including MVStore's background auto-commit/compaction thread) between those two steps can prune the version, causing openVersion() to fail or leaving the snapshot backed by an unregistered older version whose chunks may be reclaimed.
- **Suggested Fix:** Commit an initial version (version 0) in MVStoreAtomicKVStore.doOpen() (or handle version == -1 using an empty immutable KVStore), and register version usage via mvmap.getStore().registerVersionUsage() BEFORE reading mvmap.getVersion() and calling mvmap.openVersion() (deregistering if openVersion() throws).

#### 3. [High] MVStoreAtomicKVStore iterator.remove() violates MVMap.singleWriter() and leaves deletes uncommitted; adjustCounter() is unsynchronized

- **Severity:** High
- **Category:** Concurrency / Data Integrity Bug
- **Location:** [`MVStoreAtomicKVStore.java:38-41, 78-95`](permazen-kv-mvstore/src/main/java/io/permazen/kv/mvstore/MVStoreAtomicKVStore.java#L38-L41) (`permazen-kv-mvstore/src/main/java/io/permazen/kv/mvstore/MVStoreAtomicKVStore.java`)
- **Description:** MVStoreAtomicKVStore configures MAP_BUILDER with `.singleWriter()` (line 41), which disables H2 MVMap's internal write concurrency control and requires external serialization of all writers. However, MVStoreAtomicKVStore inherits getRange() from MVMapKVStore, returning a CursorIterator whose remove() method (CursorIterator.java line 80) calls `this.mvmap.remove(this.lastKey)` directly—bypassing MVStoreAtomicKVStore's synchronized lock (violating singleWriter() under concurrent writes) and bypassing commitOrRollback() (leaving deletions uncommitted). Additionally, adjustCounter() is inherited unsynchronized from AbstractKVStore (get then put), causing lost updates under concurrent counter adjustments.
- **Suggested Fix:** Override getRange() in MVStoreAtomicKVStore so iterator.remove() delegates to MVStoreAtomicKVStore.this.remove() (synchronized and committed), and override adjustCounter() as synchronized.

#### 4. [Low] MVMapKVStore.getRange() and removeRange() fail to throw IllegalArgumentException when minKey > maxKey

- **Severity:** Low
- **Category:** API Contract Violation
- **Location:** [`CursorIterator.java:46-52`](permazen-kv-mvstore/src/main/java/io/permazen/kv/mvstore/CursorIterator.java#L46-L52) (`permazen-kv-mvstore/src/main/java/io/permazen/kv/mvstore/CursorIterator.java`)
- **Description:** Neither MVMapKVStore.getRange() nor CursorIterator's constructor validates that minKey <= maxKey. When minKey > maxKey, H2 MVMap.cursor() silently yields an empty iteration instead of throwing IllegalArgumentException as required by KVStore.getRange() and KVStore.removeRange() (which delegates to getRange() via AbstractKVStore).
- **Suggested Fix:** Add `Preconditions.checkArgument(minKey == null || maxKey == null || minKey.compareTo(maxKey) <= 0, "minKey > maxKey");` in CursorIterator's constructor (and/or MVMapKVStore.getRange()).

### permazen-kv-mysql

_2 finding(s): 1 Medium, 1 Low_

#### 1. [Medium] MySQLKVTransaction.setTimeout(0) executes SET innodb_lock_wait_timeout = 0 (clamped to 1s) instead of unlimited, overflows on large values, and is unsynchronized

- **Severity:** Medium
- **Category:** API Contract Violation
- **Location:** [`MySQLKVTransaction.java:25-32`](permazen-kv-mysql/src/main/java/io/permazen/kv/mysql/MySQLKVTransaction.java#L25-L32) (`permazen-kv-mysql/src/main/java/io/permazen/kv/mysql/MySQLKVTransaction.java`)
- **Description:** `KVTransaction.setTimeout(0)` specifies an unlimited timeout, but `MySQLKVTransaction.setTimeout(long)` (lines 25-32) computes `(timeout + 999) / 1000` and executes `SET innodb_lock_wait_timeout = 0`. In MySQL, `innodb_lock_wait_timeout` has a valid range of `1` to `1073741824` seconds (`0` does NOT mean unlimited and is clamped to `1` second with a truncation warning), turning an unlimited timeout request into the shortest possible 1-second lock wait timeout. Additionally, values > `1073741824000L` exceed MySQL's maximum, values > `Long.MAX_VALUE - 999` overflow `(timeout + 999)` to negative, and `setTimeout()` is unsynchronized (racing on `this.connection`) and fails to check `this.stale`.
- **Suggested Fix:** Synchronize `setTimeout(long)`, check `stale`, map `timeout == 0` to MySQL's maximum `1073741824` (and clamp positive values with overflow-safe ceiling division `Math.min(1073741824L, (timeout - 1) / 1000 + 1)`).

#### 2. [Low] MySQLKVDatabase.quote() fails to escape embedded backticks (SQL injection / broken identifier quoting)

- **Severity:** Low
- **Category:** Security
- **Location:** [`MySQLKVDatabase.java:112-114`](permazen-kv-mysql/src/main/java/io/permazen/kv/mysql/MySQLKVDatabase.java#L112-L114) (`permazen-kv-mysql/src/main/java/io/permazen/kv/mysql/MySQLKVDatabase.java`)
- **Description:** `MySQLKVDatabase.quote(String name)` (lines 112-114) returns ``"`" + name + "`"`` without escaping embedded backtick characters (`` ` `` must be doubled as `` `` `` in MySQL) and without checking for null (violating `SQLKVDatabase.quote()`'s `@throws IllegalArgumentException if name is null`). Any table or column name containing a backtick breaks out of the identifier quoting, causing SQL syntax errors or SQL injection if dynamic names are supplied.
- **Suggested Fix:** Validate `Preconditions.checkArgument(name != null, "null name");` and escape embedded backticks: `return "`" + name.replace("`", "``") + "`";`.

### permazen-kv-raft

_34 finding(s): 3 Critical, 12 High, 10 Medium, 9 Low_

#### 1. [Critical] LeaderRole.updateLeaseTimeout() uses wrong majority index ((length + 1) / 2), causing minority/isolated leases, NPE, and AIOOBE

- **Severity:** Critical
- **Category:** Raft Linearizability / Off-by-One / NPE
- **Location:** [`LeaderRole.java:315-345`](permazen-kv-raft/src/main/java/io/permazen/kv/raft/LeaderRole.java#L315-L345) (`permazen-kv-raft/src/main/java/io/permazen/kv/raft/LeaderRole.java`)
- **Description:** In LeaderRole.updateLeaseTimeout(), the comment derives the majority-quorum index in the ascending-sorted leaderTimestamps array as (leaderTimestamps.length - 1) / 2, but line 341 indexes leaderTimestamps[(leaderTimestamps.length + 1) / 2]. This shifts the threshold above the majority boundary: whenever updateLeaseTimeout() runs (triggered by any AppendResponse advancing a follower's leaderTimestamp, including a stale response or a departing non-member follower), in a 2-node (length 2, index 1) or 3-node (length 3, index 2) cluster it selects index length - 1—the leader's own current Timestamp—ignoring all follower timestamps and granting an active lease with zero valid follower responses; in 4-, 5-, and 6-node clusters, a non-majority minority suffices to extend the lease, violating linearizability for read-only transactions. Additionally: (1) if currentConfig has size 1 while a departing follower is still in followerMap (retained until it acknowledges its removal), numFollowers != 0 passes and (1 + 1) / 2 == 1 throws ArrayIndexOutOfBoundsException; (2) leaderTimestamps contains nulls for followers that have not yet responded (sorted first by Timestamp.NULL_FIRST_SORT), so calling .offset(...) directly throws NullPointerException whenever that element is null (e.g., on the first follower response in a >=6-node cluster currently, or >=4-node cluster once the index is fixed).
- **Suggested Fix:** Compute final Timestamp minMajorityTimestamp = leaderTimestamps[(leaderTimestamps.length - 1) / 2]; return immediately if leaderTimestamps.length == 0 || minMajorityTimestamp == null, then compute newLeaseTimeout = minMajorityTimestamp.offset(...).

#### 2. [Critical] Role.applyCommittedLogEntries() always passes sync=false to AtomicKVStore.apply() due to pre-increment index check

- **Severity:** Critical
- **Category:** Durability / Crash Recovery / Logic Bug
- **Location:** [`Role.java:147-207`](permazen-kv-raft/src/main/java/io/permazen/kv/raft/Role.java#L147-L207) (`permazen-kv-raft/src/main/java/io/permazen/kv/raft/Role.java`)
- **Description:** In Role.applyCommittedLogEntries(), the loop condition is while (this.raft.log.getLastAppliedIndex() < this.raft.commitIndex), and this.raft.log.applyNextLogEntry() (which increments lastAppliedIndex) is not called until line 200. At line 192, the sync argument passed to this.raft.kv.apply(mutations, sync) checks this.raft.log.getLastAppliedIndex() == this.raft.commitIndex, which is provably always false inside the loop. Thus the state machine AtomicKVStore is never durably synced when applying committed log entries. Immediately afterward (line 207), discardAppliedLogEntries() deletes older applied log files from disk (retaining only MIN_APPLIED = 10 entries); on crash/power loss, an unsynced KV store can roll back to an earlier lastAppliedIndex whose subsequent log files have already been deleted, causing permanent data loss or unrecoverable log gaps.
- **Suggested Fix:** Change line 192 to check logEntry.getIndex() == this.raft.commitIndex (equivalently this.raft.log.getLastAppliedIndex() + 1 == this.raft.commitIndex) so the final entry in the batch is durably synced when !this.raft.disableSync.

#### 3. [Critical] Role.advanceReadyTransaction() prematurely disables rebasing for read-only linearizable transactions, skipping conflict checks and committing stale reads

- **Severity:** Critical
- **Category:** Raft Linearizability / MVCC Conflict Detection
- **Location:** [`Role.java:378-394`](permazen-kv-raft/src/main/java/io/permazen/kv/raft/Role.java#L378-L394) (`permazen-kv-raft/src/main/java/io/permazen/kv/raft/Role.java`)
- **Description:** For read-only LINEARIZABLE transactions on a follower (!tx.addsLogEntry()), FollowerRole.checkSendCommitRequest() sends readsData = null so the leader performs no read-conflict checking; instead, the follower must keep rebasing tx up to tx.getCommitIndex() to check conflicts against log entries [baseIndex + 1 .. commitIndex]. However, Role.advanceReadyTransaction() unconditionally calls tx.setNoLongerRebasable() at line 389 when transitioning COMMIT_READY -> COMMIT_WAITING, even when !tx.addsLogEntry() && tx.getBaseIndex() < tx.getCommitIndex(). This clears tx.view.reads and sets rebasable = false, making case COMMIT_WAITING in Role.rebaseTransaction() (lines 642-645) unreachable and bypassing the rebase guard in Role.checkCommittable() (line 520). Consequently, a read-only LINEARIZABLE transaction on a follower that enters COMMIT_WAITING before receiving log entries up to its commitIndex skips all conflict checks and silently commits stale reads.
- **Suggested Fix:** In Role.advanceReadyTransaction(), only call tx.setNoLongerRebasable() if tx.addsLogEntry() || tx.getBaseIndex() >= tx.getCommitIndex(), allowing read-only transactions in COMMIT_WAITING to remain rebasable until rebased through tx.getCommitIndex().

#### 4. [High] FollowerRole.caseAppendRequest() dereferences null logDirChannel on Windows during log overwrite

- **Severity:** High
- **Category:** NullPointerException / Platform Bug (Windows)
- **Location:** [`FollowerRole.java:587-592`](permazen-kv-raft/src/main/java/io/permazen/kv/raft/FollowerRole.java#L587-L592) (`permazen-kv-raft/src/main/java/io/permazen/kv/raft/FollowerRole.java`)
- **Description:** RaftKVDatabase.start() intentionally leaves this.logDirChannel == null on Windows (RaftKVDatabase.java:476, 1055-1060), and appendLogEntry() guards its call with if (this.logDirChannel != null && !this.disableSync) (line 2060). However, FollowerRole.caseAppendRequest() calls this.raft.logDirChannel.force(true) unconditionally at line 589 after discarding conflicting log entries. On Windows, any log conflict overwrite throws NullPointerException after discardLogEntries() has already mutated this.raft.log, aborting caseAppendRequest() before rebuilding this.raft.currentConfig, failing invalidated transactions, appending the new entry, or sending AppendResponse — leaving currentConfig out of sync with the log. It also ignores this.raft.disableSync on all platforms.
- **Suggested Fix:** Guard line 589 with if (this.raft.logDirChannel != null && !this.raft.disableSync) before calling this.raft.logDirChannel.force(true).

#### 5. [High] Crash during log truncation combined with loadLog() keeping only the last contiguous range deletes committed unapplied log entries

- **Severity:** High
- **Category:** Crash Recovery / Data Loss
- **Location:** [`RaftKVDatabase.java:1370-1385`](permazen-kv-raft/src/main/java/io/permazen/kv/raft/RaftKVDatabase.java#L1370-L1385) (`permazen-kv-raft/src/main/java/io/permazen/kv/raft/RaftKVDatabase.java`)
- **Description:** Log.discardLogEntries() (Log.java:364-370) deletes overwritten unapplied log files in ascending index order (startingIndex, startingIndex + 1, ...). If a node crashes mid-truncation after unlinking startingIndex (e.g., index 5) before unlinking a higher index (e.g., index 6) while lastAppliedIndex is 3 and index 4 is an already-committed unapplied entry, disk contains [4, 6]. On restart, RaftKVDatabase.loadLog() (lines 1371-1376) scans backward from the end of entryList to keep only the LAST contiguous range, deleting entry 4 as 'non-contiguous' and keeping [6]; then line 1379 sees entryList.get(0).getIndex() > lastAppliedIndex + 1 (6 > 4) and deletes [6] too, permanently destroying committed log entry 4 that this node already acknowledged. The same total wipeout occurs if any single unapplied log file at index k > lastAppliedIndex + 1 is unreadable (IOException at line 1338).
- **Suggested Fix:** Delete overwritten entries in Log.discardLogEntries() in reverse index order (highest to lowest), and in RaftKVDatabase.loadLog() anchor the retained contiguous range at lastAppliedIndex (scanning backward from lastAppliedIndex for applied entries and forward from lastAppliedIndex + 1 for unapplied entries, discarding only entries outside that contiguous span).

#### 6. [High] RaftKVDatabase.setHighPriority() accepts non-rebasable transactions, causing persistent NPE on all subsequent leader writes

- **Severity:** High
- **Category:** NullPointerException / Transaction Lifecycle Bug
- **Location:** [`RaftKVDatabase.java:1568-1614`](permazen-kv-raft/src/main/java/io/permazen/kv/raft/RaftKVDatabase.java#L1568-L1614) (`permazen-kv-raft/src/main/java/io/permazen/kv/raft/RaftKVDatabase.java`)
- **Description:** RaftKVDatabase.setHighPriority(tx, true) does not verify tx.isRebasable() and explicitly accepts COMMIT_READY and COMMIT_WAITING states (where rebasable may already be false) as well as EXECUTING read-only LINEARIZABLE transactions that have already received commit info (e.g., on a leader, calling tx.setReadOnly(true) immediately calls setNoLongerRebasable() -> view.disableReadTracking(), setting tx.view.reads = null). Setting this.highPrioTx = tx when !tx.isRebasable() violates assert this.rebasable || this != this.raft.highPrioTx (RaftKVTransaction.java:876) and causes LeaderRole.checkHighPriorityConflict() (LeaderRole.java:773-774) to throw NullPointerException on reads.findConflict(writes) for every subsequent local or remote write commit. Worse, cleanupTransaction() only clears this.highPrioTx inside tx.setNoLongerRebasable() guarded by if (this.rebasable), so once tx closes, this.highPrioTx remains permanently stuck pointing to the closed transaction, breaking all future leader writes.
- **Suggested Fix:** In setHighPriority(tx, true), return false if !tx.isRebasable() (and only allow states where rebasable can be true). Also unconditionally clear this.highPrioTx = null if tx == this.highPrioTx inside cleanupTransaction() and cleanup().

#### 7. [High] RaftKVTransaction constructor fails to initialize readOnly for non-LINEARIZABLE consistency levels

- **Severity:** High
- **Category:** API Contract / Transaction State Bug
- **Location:** [`RaftKVTransaction.java:200-212`](permazen-kv-raft/src/main/java/io/permazen/kv/raft/RaftKVTransaction.java#L200-L212) (`permazen-kv-raft/src/main/java/io/permazen/kv/raft/RaftKVTransaction.java`)
- **Description:** RaftKVTransaction's constructor never initializes this.readOnly from consistency.isReadOnly() (Consistency.isReadOnly() is never called anywhere in the codebase), nor does RaftKVDatabase.createTransaction() set it. As a result, UNCOMMITTED, EVENTUAL, and EVENTUAL_COMMITTED transactions are created with readOnly == false despite the documented contract that non-LINEARIZABLE transactions are always read-only. This immediately breaks RaftKVTransaction.checkStateOpen() assertions (lines 888, 895, 904, 916) on any subsequent checkState() (such as commit(), rollback(), or the next createTransaction()), allows configChange() on non-LINEARIZABLE transactions, causes setReadOnly(true) (as called by FallbackKVDatabase.createSourceTransaction()) to fail its LINEARIZABLE assertion at line 420 and invoke handleLinearizableReadOnlyChange(), and (with assertions disabled) allows mutations on UNCOMMITTED transactions to have addsLogEntry() == true while view.getReads() == null (causing NPE on followers or committing mutations to the Raft log on leaders).
- **Suggested Fix:** Initialize this.readOnly = consistency.isReadOnly(); in the RaftKVTransaction constructor.

#### 8. [High] RaftKVTransaction.setState() closes snapshotRefs without locking this.view and before clearing executing, racing with concurrent reads

- **Severity:** High
- **Category:** Concurrency / Use-After-Close
- **Location:** [`RaftKVTransaction.java:235-248, 488-510`](permazen-kv-raft/src/main/java/io/permazen/kv/raft/RaftKVTransaction.java#L235-L248) (`permazen-kv-raft/src/main/java/io/permazen/kv/raft/RaftKVTransaction.java`)
- **Description:** RaftKVTransaction read methods (get, getAtLeast, getAtMost, getRange) call fastVerifyExecuting() — which returns immediately without locking if volatile executing is true — and then invoke this.view.* (which locks this.view and reads from the underlying CloseableKVStore snapshot). When a background Raft thread fails an EXECUTING transaction (e.g., on rebase conflict or database stop()), RaftKVTransaction.setState() calls this.view.setReadOnly() (which does NOT block reads on MutableView), then calls this.snapshotRefs.unref() WITHOUT holding synchronized (this.view) and BEFORE setting this.executing = false (line 246). A concurrent reader thread that passed fastVerifyExecuting() can read from the closed underlying CloseableKVStore snapshot (causing backend errors or native crashes on RocksDB/LevelDB snapshots instead of TransactionConflictException or StaleKVTransactionException).
- **Suggested Fix:** In setState(), set this.executing = false first and perform the snapshotRefs.unref() inside synchronized (this.view) (respecting lock order raft -> view) after swapping or invalidating the view's underlying KVStore so concurrent reads cannot access a closed snapshot.

#### 9. [High] RaftKVTransaction.readOnlySnapshot() reads raw unprefixed KV store instead of transaction's state-machine view and races with rebase

- **Severity:** High
- **Category:** Data Corruption / Prefixing / Concurrency Bug
- **Location:** [`RaftKVTransaction.java:683-696`](permazen-kv-raft/src/main/java/io/permazen/kv/raft/RaftKVTransaction.java#L683-L696) (`permazen-kv-raft/src/main/java/io/permazen/kv/raft/RaftKVTransaction.java`)
- **Description:** RaftKVTransaction.readOnlySnapshot() constructs the returned snapshot view using new MutableView(this.snapshotRefs.getTarget(), writes) (line 692). However, this.snapshotRefs.getTarget() is the raw, unprefixed AtomicKVStore snapshot of raft.kv — NOT the state machine PrefixKVStore layered with unapplied log entries (this.view.getBaseKVStore()). As a result, the returned snapshot exposes raw internal Raft metadata keys (0x0001..0x0007) and raw flip-flopped state machine prefixes (0x80/0x81), misses all user keys stored under the state machine prefix, omits all unapplied log entries, and layers unprefixed transaction writes on top of raw prefixed keys. Additionally, writes is cloned under synchronized (this.view) before releasing this.view and acquiring synchronized (this.raft), allowing a concurrent rebase or mutation between the two lock acquisitions to pair writes with a mismatched snapshot.
- **Suggested Fix:** Acquire synchronized (this.raft) first and then synchronized (this.view) (matching the documented lock order), verifyExecuting(), ref snapshotRefs, and construct new MutableView(this.view.getBaseKVStore(), this.view.getWrites().clone()).

#### 10. [High] Role.checkReadyTransaction() and checkWaitingTransaction() break commit() for UNCOMMITTED, EVENTUAL, and EVENTUAL_COMMITTED transactions

- **Severity:** High
- **Category:** Transaction Commit / Logic Bug
- **Location:** [`Role.java:311-327, 414-420`](permazen-kv-raft/src/main/java/io/permazen/kv/raft/Role.java#L311-L327) (`permazen-kv-raft/src/main/java/io/permazen/kv/raft/Role.java`)
- **Description:** Non-LINEARIZABLE transactions fail during commit() in Role.checkReadyTransaction() and Role.checkWaitingTransaction(): (1) For Consistency.UNCOMMITTED (and EVENTUAL/EVENTUAL_COMMITTED on an unconfigured node where baseIndex == 0), tx.hasCommitInfo() is false while tx.isCommittable() is true. Role.checkReadyTransaction() (line 318) only checks if (tx.hasCommitInfo()), so UNCOMMITTED falls through to assert !tx.isCommittable(), assert tx.getConsistency().equals(Consistency.LINEARIZABLE), and checkReadyTransactionNeedingCommitInfo(tx) — failing with AssertionError under -ea (uncaught by AbstractTransactionService.run(), leaving commit() blocked until timeout) or contacting the leader / hanging until commit timeout when partitioned under -da. (2) For Consistency.EVENTUAL and Consistency.EVENTUAL_COMMITTED, checkReadyTransaction() advances to checkWaitingTransaction(), where line 418 asserts tx.getConsistency().isGuaranteesUpToDateReads(), which is false for both, throwing AssertionError under -ea and leaving commit() blocked until timeout.
- **Suggested Fix:** In checkReadyTransaction(), if tx.isCommittable() && tx.getCommitLeaderLeaseTimeout() == null (or if tx.isCommittable() || tx.hasCommitInfo()), advance directly to COMMIT_WAITING / succeed(tx) without requiring commit info from the leader. In checkWaitingTransaction(), remove or relax the assertion on line 418 (e.g., assert tx.getConsistency().isWaitsForLogEntryToBeCommitted() || tx.isCommittable()).

#### 11. [High] NullPointerException in FallbackKVDatabase.setMaximumTargetIndex() when database is not started

- **Severity:** High
- **Category:** NullPointerException
- **Location:** [`FallbackKVDatabase.java:283-290`](permazen-kv-raft/src/main/java/io/permazen/kv/raft/fallback/FallbackKVDatabase.java#L283-L290) (`permazen-kv-raft/src/main/java/io/permazen/kv/raft/fallback/FallbackKVDatabase.java`)
- **Description:** FallbackKVDatabase.setMaximumTargetIndex(int) updates this.maximumTargetIndex and then unconditionally calls this.executor.submit(new MigrationCheckTask()) at line 288 without checking whether this.started is true or this.executor != null. Unlike other setters (setStateFile, setStandaloneTarget, etc.), setMaximumTargetIndex is a runtime/configuration property (default Integer.MAX_VALUE) that can be called before start() (e.g., via Spring/bean configuration) or after stop(). Calling it while stopped leaves this.maximumTargetIndex mutated and throws NullPointerException.
- **Suggested Fix:** Check if (this.executor != null) (or if (this.started)) before calling this.executor.submit(new MigrationCheckTask()).

#### 12. [High] Unconditional NullPointerException in FallbackKVDatabase.getLastStandaloneActiveTime() when standalone mode was never active

- **Severity:** High
- **Category:** NullPointerException
- **Location:** [`FallbackKVDatabase.java:306-308`](permazen-kv-raft/src/main/java/io/permazen/kv/raft/fallback/FallbackKVDatabase.java#L306-L308) (`permazen-kv-raft/src/main/java/io/permazen/kv/raft/fallback/FallbackKVDatabase.java`)
- **Description:** FallbackKVDatabase.getLastStandaloneActiveTime() unconditionally executes return (Date)this.lastStandaloneActiveTime.clone(); without checking for null. this.lastStandaloneActiveTime is initialized to null (and explicitly documented as returning null if standalone mode has never been active, matching FallbackTarget.getLastActiveTime()). Calling getLastStandaloneActiveTime() before standalone mode has ever been active reliably throws NullPointerException.
- **Suggested Fix:** Guard against null just like FallbackTarget.getLastActiveTime(): return this.lastStandaloneActiveTime != null ? (Date)this.lastStandaloneActiveTime.clone() : null;

#### 13. [High] Key watch resource and memory leaks in FallbackFuture and FallbackKVDatabase.registerFallbackFutures()

- **Severity:** High
- **Category:** Resource Leak
- **Location:** [`FallbackKVDatabase.java:578-587, 920-961`](permazen-kv-raft/src/main/java/io/permazen/kv/raft/fallback/FallbackKVDatabase.java#L578-L587) (`permazen-kv-raft/src/main/java/io/permazen/kv/raft/fallback/FallbackKVDatabase.java`)
- **Description:** FallbackKVDatabase.FallbackFuture and FallbackKVDatabase.registerFallbackFutures() leak key watches in two ways: (1) FallbackFuture never retains a reference to innerFuture and never forwards cancellation to it. When an application cancels a key watch via FallbackFuture.cancel() (as required by KVTransaction.watchKey() to prevent memory leaks), or when a migration spuriously completes oldFutures via future.set(null), the underlying innerFuture remains registered in the underlying database's KeyWatchTracker (consuming capacity and memory until the key changes, 30-day expiration, or eviction of other watches). (2) In registerFallbackFutures() (line 585), FallbackKVDatabase.this.futures.addAll(futureList) unconditionally inserts all futures without checking !future.isDone(). Because FallbackFuture attaches its callback to innerFuture in watchKey() before commit() calls registerFallbackFutures(), if the watched key changes or the caller cancels the FallbackFuture before registerFallbackFutures() runs, forget() executes as a no-op before registration and will never execute again, permanently leaking the completed/canceled FallbackFuture in FallbackKVDatabase.futures until a fallback migration occurs.
- **Suggested Fix:** Store innerFuture in FallbackFuture and call this.innerFuture.cancel(mayInterruptIfRunning) in cancel() and this.innerFuture.cancel(false) when set()/setException() completes it during migration/shutdown. In registerFallbackFutures(), only add futures where !future.isDone() (or remove them if they complete concurrently while holding synchronized (this)).

#### 14. [High] Inverted hysteresis condition in FallbackKVDatabase.checkMigration() bypasses minAvailableTime and can migrate to an unavailable target

- **Severity:** High
- **Category:** Logic Bug
- **Location:** [`FallbackKVDatabase.java:669-694`](permazen-kv-raft/src/main/java/io/permazen/kv/raft/fallback/FallbackKVDatabase.java#L669-L694) (`permazen-kv-raft/src/main/java/io/permazen/kv/raft/fallback/FallbackKVDatabase.java`)
- **Description:** In FallbackKVDatabase.checkMigration(), line 674 computes final boolean previousAvailable = bestIndex >= this.currentTargetIndex;. Because this.targets is ordered in increasing order of preference (-1 = standalone, 0..N-1 = increasingly preferred Raft targets), any bestIndex > this.currentTargetIndex was previously unavailable (otherwise it would already be active), not available. In the standard single-target configuration (targets.size() == 1), bestIndex is always 0 and currentTargetIndex is 0 or -1, so previousAvailable is always true. This breaks hysteresis in two ways: (1) When failing back from standalone (-1) or a lower-priority target to a higher-priority target (bestIndex > currentTargetIndex), hysteresisAvailable = previousAvailable || timeSinceChange >= target.getMinAvailableTime() short-circuits to true, completely bypassing minAvailableTime hysteresis. (2) If a higher-priority target (bestIndex > currentTargetIndex) transitions from available to unavailable (currentAvailable == false with timeSinceChange < target.getMinUnavailableTime()), hysteresisAvailable = previousAvailable && timeSinceChange < target.getMinUnavailableTime() evaluates to true, causing FallbackKVDatabase to attempt migrating to an unavailable target.
- **Suggested Fix:** Change line 674 to final boolean previousAvailable = bestIndex == this.currentTargetIndex; (or track each target's hysteresis-filtered availability state explicitly on FallbackTarget) so that only a target previously considered available is treated as previousAvailable = true.

#### 15. [High] Unvalidated map size in InstallSnapshot.getSnapshotConfig() allows remote OOM DoS and silent int truncation

- **Severity:** High
- **Category:** Security
- **Location:** [`InstallSnapshot.java:139-145`](permazen-kv-raft/src/main/java/io/permazen/kv/raft/msg/InstallSnapshot.java#L139-L145) (`permazen-kv-raft/src/main/java/io/permazen/kv/raft/msg/InstallSnapshot.java`)
- **Description:** In InstallSnapshot.getSnapshotConfig(ByteBuffer), the map entry count is read with final int count = (int)LongEncoder.read(buf); and passed directly to new HashMap<>(count) without any bounds validation. This has two consequences: (1) Remote OOM DoS: a tiny (~30-byte) crafted InstallSnapshot message with pairIndex == 0, an encoded count of 0x40000000 (1,073,741,824), and a single 2-byte empty key/value pair (0x00, 0x00) sets HashMap's threshold to 1 << 30; on the first config.put("", ""), HashMap.resize() attempts to allocate a Node[1 << 30] array (4–8 GB), throwing OutOfMemoryError (which RaftKVDatabase.handle() does not catch, and this decoding occurs before clusterId/sender validation). (2) Silent 64-to-32-bit truncation: a 64-bit value such as 1L << 32 silently truncates to 0, accepting a malformed length as an empty configuration map instead of throwing IllegalArgumentException.
- **Suggested Fix:** Read final long count = LongEncoder.read(buf); and validate count >= 0 && count <= buf.remaining() / 2 (each key/value pair requires at least two NUL terminator bytes), throwing IllegalArgumentException if out of range, and cap or lazily size the HashMap initial capacity.

#### 16. [Medium] FileWriter.close() leaks FileOutputStream file descriptor if flush() or force() throws IOException

- **Severity:** Medium
- **Category:** Resource Leak
- **Location:** [`FileWriter.java:95-101`](permazen-kv-raft/src/main/java/io/permazen/kv/raft/FileWriter.java#L95-L101) (`permazen-kv-raft/src/main/java/io/permazen/kv/raft/FileWriter.java`)
- **Description:** FileWriter.close() calls this.out.flush(), this.fileOutput.getChannel().force(false), and then this.out.close() without a try/finally block. If flush() or force(false) throws an IOException, this.out.close() is never executed and the underlying FileOutputStream file descriptor leaks. Subsequent cleanup attempts via Util.closeIfPossible(fileWriter) (e.g., FollowerRole.java:641) re-invoke flush()/force() and fail again without closing the stream.
- **Suggested Fix:** Wrap flush() and force(false) in a try block whose finally block unconditionally closes this.out (using try-with-resources or suppressing secondary close exceptions).

#### 17. [Medium] LeaderRole.updateKnownFollowers() ignores address updates for existing followers, breaking outputQueueEmpty wakeups and backpressure

- **Severity:** Medium
- **Category:** Cluster Configuration Change Bug
- **Location:** [`LeaderRole.java:417-462`](permazen-kv-raft/src/main/java/io/permazen/kv/raft/LeaderRole.java#L417-L462) (`permazen-kv-raft/src/main/java/io/permazen/kv/raft/LeaderRole.java`)
- **Description:** LogEntry.applyConfigChange() supports changing the network address of an existing cluster member via configChange(existingIdentity, newAddress), and RaftKVDatabase.sendMessage() sends messages to the updated address from currentConfig and tracks newAddress in transmitting. However, LeaderRole.updateKnownFollowers() only compares followerMap.keySet() against currentConfig.keySet() and Follower.address is final, so follower.getAddress() remains stuck on the old address. Consequently, LeaderRole.outputQueueEmpty(newAddress) (line 191) fails to match the follower and never wakes updateFollower() (stalling pipelined updates and multi-chunk snapshot transfers), while updateFollower() (line 501) checks isTransmitting(oldAddress) instead of newAddress.
- **Suggested Fix:** In LeaderRole.updateKnownFollowers(), detect when an existing follower's address in currentConfig differs from follower.getAddress() and update the follower's address (or replace the Follower instance, preserving/resetting state appropriately).

#### 18. [Medium] IOThread.deleteFile() missing return causes synchronous deletion plus duplicate NoSuchFileException warnings on every file deletion

- **Severity:** Medium
- **Category:** Logic Bug / I/O Threading
- **Location:** [`RaftKVDatabase.java:2383-2400`](permazen-kv-raft/src/main/java/io/permazen/kv/raft/RaftKVDatabase.java#L2383-L2400) (`permazen-kv-raft/src/main/java/io/permazen/kv/raft/RaftKVDatabase.java`)
- **Description:** In RaftKVDatabase.IOThread.deleteFile(), after enqueuing the file onto this.filesToDelete and calling this.notifyAll() (lines 2390-2391), there is no return statement. Execution falls through to Util.delete(file, description) at line 2399, synchronously deleting every file on the caller's thread while holding the RaftKVDatabase monitor. The background IOThread then wakes up, dequeues the same file, and attempts to delete it a second time via Files.delete(), failing with NoSuchFileException and logging a WARN message for every deleted log or temporary file.
- **Suggested Fix:** Add return; immediately after this.notifyAll(); on line 2391 so Util.delete() is only called as a fallback when shutting down or when filesToDelete is full.

#### 19. [Medium] RaftKVTransaction.setReadOnly(true) after configChange() violates !readOnly || configChange == null invariant

- **Severity:** Medium
- **Category:** Transaction State Invariant Violation
- **Location:** [`RaftKVTransaction.java:412-426`](permazen-kv-raft/src/main/java/io/permazen/kv/raft/RaftKVTransaction.java#L412-L426) (`permazen-kv-raft/src/main/java/io/permazen/kv/raft/RaftKVTransaction.java`)
- **Description:** RaftKVTransaction.configChange() forbids calling it when readOnly is true, and checkStateOpen() asserts !this.readOnly || this.configChange == null (line 917). However, if a caller invokes tx.configChange(...) first and then tx.setReadOnly(true), setReadOnly() neither rejects the call nor clears this.configChange, leaving readOnly == true with configChange != null and causing AssertionError in checkStateOpen().
- **Suggested Fix:** In setReadOnly(true), either clear this.configChange = null (consistent with read-only transactions discarding mutations on commit) or reject the call with Preconditions.checkState(this.configChange == null, ...).

#### 20. [Medium] Role.setup() omits triggerKeyWatchesService, dropping pending key watch notifications on role transitions

- **Severity:** Medium
- **Category:** KeyWatch Liveness / Role Transition Bug
- **Location:** [`Role.java:74-79`](permazen-kv-raft/src/main/java/io/permazen/kv/raft/Role.java#L74-L79) (`permazen-kv-raft/src/main/java/io/permazen/kv/raft/Role.java`)
- **Description:** RaftKVDatabase.changeRole() removes all role-bound services (service.getRole() != null) from pendingService (line 2019). Role.setup() re-schedules checkReadyTransactionsService, checkWaitingTransactionsService, and applyCommittedLogEntriesService, but omits triggerKeyWatchesService. Whenever a role change occurs with keyWatchIndex < commitIndex — which happens deterministically during cluster bootstrap (FollowerRole.java:385-391 queues triggerKeyWatchesService and immediately calls changeRole(new LeaderRole)) and leader self-removal step-down (LeaderRole.java:275-283), as well as when an election timeout or higher-term message arrives before triggerKeyWatchesService runs — key watch notifications for those commits are dropped and watchers hang until a future unrelated commit occurs.
- **Suggested Fix:** Schedule this.raft.requestService(this.triggerKeyWatchesService) in Role.setup() BEFORE this.applyCommittedLogEntriesService (so watches can inspect unapplied log writes before they are discarded).

#### 21. [Medium] SnapshotTransmit.close() closes snapshot before iterator and throws NPE on duplicate close()

- **Severity:** Medium
- **Category:** Resource Lifecycle Bug
- **Location:** [`SnapshotTransmit.java:159-166`](permazen-kv-raft/src/main/java/io/permazen/kv/raft/SnapshotTransmit.java#L159-L166) (`permazen-kv-raft/src/main/java/io/permazen/kv/raft/SnapshotTransmit.java`)
- **Description:** SnapshotTransmit.close() closes this.snapshot before this.iterator (lines 161-162). Because this.iterator is a CloseableIterator opened over a view backed by this.snapshot, closing the underlying snapshot first violates resource nesting (risking native crashes or errors in backends like RocksDB/LevelDB) and leaks the iterator if snapshot.close() throws. Additionally, close() is not idempotent: calling it a second time throws NullPointerException because this.snapshot and this.iterator are nulled out without null checks.
- **Suggested Fix:** Close this.iterator first (in a try/finally so this.snapshot is always closed even if iterator.close() throws), and guard both with null checks to make close() idempotent.

#### 22. [Medium] FallbackKVDatabase.getFallbackTarget() leaks live unsynchronized FallbackTarget, enabling concurrent NPE in FallbackTarget.getLastChangeTime()

- **Severity:** Medium
- **Category:** Concurrency/Race Condition
- **Location:** [`FallbackKVDatabase.java:185-187`](permazen-kv-raft/src/main/java/io/permazen/kv/raft/fallback/FallbackKVDatabase.java#L185-L187) (`permazen-kv-raft/src/main/java/io/permazen/kv/raft/fallback/FallbackKVDatabase.java`)
- **Description:** Unlike FallbackKVDatabase.getFallbackTargets() (lines 197-202), which clones every FallbackTarget under synchronized (this) to return a thread-safe snapshot, FallbackKVDatabase.getFallbackTarget() (lines 185-187) returns the live internal FallbackTarget instance without cloning. Because FallbackTarget's runtime fields (available, lastActiveTime, lastChangeTimestamp) are neither volatile nor synchronized, callers accessing the returned target experience data races and can mutate configuration on a running database. Specifically, FallbackTarget.getLastChangeTime() (lines 268-271) reads this.lastChangeTimestamp twice without storing it in a local variable (return this.lastChangeTimestamp != null ? new Date(System.currentTimeMillis() + this.lastChangeTimestamp.offsetFromNow()) : null;), so if FallbackKVDatabase.performCheck() (line 629) or cleanup() (line 476) concurrently resets target.lastChangeTimestamp = null, getLastChangeTime() throws NullPointerException.
- **Suggested Fix:** Return a clone in FallbackKVDatabase.getFallbackTarget(): return !this.targets.isEmpty() ? this.targets.get(this.targets.size() - 1).clone() : null;, and in FallbackTarget.getLastChangeTime() copy this.lastChangeTimestamp into a local variable before the null check (matching FallbackTarget.getLastActiveTime()).

#### 23. [Medium] FallbackKVDatabase.cleanup() leaves pending FallbackFutures incomplete on shutdown and races with notifyAsync()

- **Severity:** Medium
- **Category:** Concurrency/Race Condition
- **Location:** [`FallbackKVDatabase.java:493-514, 963-972`](permazen-kv-raft/src/main/java/io/permazen/kv/raft/fallback/FallbackKVDatabase.java#L493-L514) (`permazen-kv-raft/src/main/java/io/permazen/kv/raft/fallback/FallbackKVDatabase.java`)
- **Description:** In FallbackKVDatabase.cleanup() (lines 493-511), this.executor.shutdownNow() and this.executor = null are executed before stopping the underlying Raft and standalone databases, and this.futures is never explicitly failed or cleared. When target.getRaftKVDatabase().stop() closes its KeyWatchTracker and calls failAll(), FallbackFuture's callback invokes notifyAsync(t), which removes the future from this.futures via forget() and then sees notifyExecutor == null (line 969) and returns silently without calling setException(t). Consequently, any thread blocked on FallbackFuture.get() hangs indefinitely after stop() (and any watches not failed by the underlying DB on stop() remain in this.futures across stop()/start()). Furthermore, if notifyAsync(t) reads a non-null notifyExecutor just before cleanup() acquires the lock and calls this.executor.shutdownNow(), notifyExecutor.submit(...) at line 971 throws an uncaught RejectedExecutionException on MoreExecutors.directExecutor() inside the underlying database's notification thread.
- **Suggested Fix:** In cleanup(), extract and clear this.futures and fail all pending FallbackFutures (e.g., via setException(new Exception("database closed"))) and cancel their innerFutures. In FallbackFuture.notifyAsync(), handle RejectedExecutionException (or fall back to completing the future directly if the executor is shut down).

#### 24. [Medium] FallbackKVDatabase.checkMigration() invokes migrationCompleted() while migrating==true and fires all key watches / rewrites state file on failed migrations

- **Severity:** Medium
- **Category:** Logic Bug
- **Location:** [`FallbackKVDatabase.java:755-799`](permazen-kv-raft/src/main/java/io/permazen/kv/raft/fallback/FallbackKVDatabase.java#L755-L799) (`permazen-kv-raft/src/main/java/io/permazen/kv/raft/fallback/FallbackKVDatabase.java`)
- **Description:** In FallbackKVDatabase.checkMigration() (lines 755-799): (1) this.migrationCompleted(currIndex, bestIndex) (line 767) is invoked before this.migrating is cleared to false (line 781) and inside the try/catch block that logs "migration from ... failed" on any Throwable. Any transaction opened and committed by a subclass override of migrationCompleted() fails with RetryKVTransactionException("fallback migration in progress") (livelocking if retried), and calling stop() from migrationCompleted() deadlocks forever in cleanup() waiting for this.migrating to become false. (2) In the finally block and lines 789-799, this.futures is cleared and every registered key watch is spuriously notified (future.set(null)) and writeStateFile() is executed even when the migration failed (e.g., on RetryKVTransactionException). If a migration repeatedly fails and retries every second, it rewrites the state file and fires every key watch in the database every second.
- **Suggested Fix:** Track a boolean migrated flag; only clear this.futures, trigger oldFutures, call writeStateFile(), and invoke this.migrationCompleted(currIndex, bestIndex) when migrated is true, and invoke this.migrationCompleted(currIndex, bestIndex) after this.migrating = false and this.notifyAll() (and outside the migration-failure catch block).

#### 25. [Medium] AppendRequest.checkArguments() fails to enforce leaderCommit <= prevLogIndex invariant for probe requests

- **Severity:** Medium
- **Category:** API Contract Violation
- **Location:** [`AppendRequest.java:102-111`](permazen-kv-raft/src/main/java/io/permazen/kv/raft/msg/AppendRequest.java#L102-L111) (`permazen-kv-raft/src/main/java/io/permazen/kv/raft/msg/AppendRequest.java`)
- **Description:** AppendRequest documents a Raft safety invariant on its probe constructor (lines 41-42) and getLeaderCommit() (line 127): for probe requests (logEntryTerm == 0), leaderCommit must be <= prevLogIndex, because the follower cannot verify whether its log entry at prevLogIndex + 1 matches the leader's log. However, AppendRequest.checkArguments() (lines 103-111) never checks this.logEntryTerm > 0 || this.leaderCommit <= this.prevLogIndex. Consequently, both the 11-argument public constructor and wire deserialization (AppendRequest(ByteBuffer, int)) accept probe requests with leaderCommit > prevLogIndex. FollowerRole.caseAppendRequest() (line 687) trusts msg.getLeaderCommit() and advances commitIndex up to Math.min(Math.max(leaderCommitIndex, this.raft.commitIndex), lastLogIndex), which can commit unverified log entries past prevLogIndex.
- **Suggested Fix:** Add Preconditions.checkArgument(this.logEntryTerm > 0 || this.leaderCommit <= this.prevLogIndex); to AppendRequest.checkArguments().

#### 26. [Low] CandidateRole.setup() does not persist self-vote to VOTED_FOR_KEY and LeaderRole.doStepDown() clears votedFor in the same term

- **Severity:** Low
- **Category:** Raft Protocol Compliance / Vote Persistence
- **Location:** [`CandidateRole.java:60-80`](permazen-kv-raft/src/main/java/io/permazen/kv/raft/CandidateRole.java#L60-L80) (`permazen-kv-raft/src/main/java/io/permazen/kv/raft/CandidateRole.java`)
- **Description:** RaftKVDatabase.advanceTerm() removes VOTED_FOR_KEY from persistent storage (line 1942), and CandidateRole.setup() increments currentTerm and counts its own vote without persisting VOTED_FOR_KEY = this.raft.identity to disk. Similarly, LeaderRole.doStepDown() (line 137) reverts to new FollowerRole(this.raft) with votedFor = null in the same term. If a candidate crashes and restarts in the same term (or a leader steps down after failing to append its initial term-T dummy log entry at LeaderRole.java:158-161), it can grant a vote to another candidate in the same term, violating the Raft invariant of voting at most once per term. (In normal operation, LeaderRole.setup()'s dummy log entry in term T prevents a restarted leader from voting for a term-T candidate.)
- **Suggested Fix:** Persist VOTED_FOR_KEY = this.raft.identity atomically alongside CURRENT_TERM_KEY when becoming a candidate, and preserve votedFor = this.raft.identity when stepping down from LeaderRole in the same term.

#### 27. [Low] NewLogEntry temporary file leaked when applyNewLogEntry() or appendLogEntry() throws

- **Severity:** Low
- **Category:** Resource Leak (Temporary Files)
- **Location:** [`LeaderRole.java:158, 713`](permazen-kv-raft/src/main/java/io/permazen/kv/raft/LeaderRole.java#L158) (`permazen-kv-raft/src/main/java/io/permazen/kv/raft/LeaderRole.java`)
- **Description:** NewLogEntry requires callers to call cleanup(raft) if the temporary file is not consumed by appendLogEntry(). While RaftKVDatabase.handle() does this in a finally block, LeaderRole.checkReadyTransactionNeedingCommitInfo() (line 713), LeaderRole.setup() (line 158), and FollowerRole.checkSendCommitRequest() (line 362) pass new NewLogEntry(...) directly without calling cleanup() if applyNewLogEntry()/appendLogEntry() throws (e.g., IllegalArgumentException when attempting to remove the last cluster node, IllegalStateException, or IOException during Files.move), leaking temp-*.tmp files on disk until restart.
- **Suggested Fix:** Assign new NewLogEntry(...) to a local variable and call newLogEntry.cleanup(this.raft) in a finally block at LeaderRole.java:158, LeaderRole.java:713, and FollowerRole.java:362.

#### 28. [Low] LeaderRole.updateLeaseTimeout() uses inclusive headSet() while isLeaderLeaseActiveAt() requires strict inequality

- **Severity:** Low
- **Category:** Off-by-One Boundary Mismatch
- **Location:** [`LeaderRole.java:351-358`](permazen-kv-raft/src/main/java/io/permazen/kv/raft/LeaderRole.java#L351-L358) (`permazen-kv-raft/src/main/java/io/permazen/kv/raft/LeaderRole.java`)
- **Description:** In LeaderRole.updateLeaseTimeout() (line 353), follower.getCommitLeaseTimeouts().headSet(this.leaseTimeout, true) uses an inclusive upper bound (<= this.leaseTimeout) to trigger follower.updateNow() and clear waiting lease timeouts. However, Role.isLeaderLeaseActiveAt(time) (Role.java:692) requires leaderLeaseTimeout.compareTo(time) > 0 (strictly greater). If this.leaseTimeout advances to the exact millisecond of a follower's commitLeaseTimeout, the leader notifies the follower once (which cannot yet commit) and clears the entry, delaying the follower's read-only transaction until the next heartbeat.
- **Suggested Fix:** Use exclusive bound headSet(this.leaseTimeout, false) to match the strict > 0 comparison in Role.isLeaderLeaseActiveAt().

#### 29. [Low] RaftKVDatabase.cleanup() asserts openTransactions.isEmpty() after stop() times out waiting for them, aborting shutdown cleanup

- **Severity:** Low
- **Category:** Shutdown / Cleanup Bug
- **Location:** [`RaftKVDatabase.java:1212-1218, 1261-1263`](permazen-kv-raft/src/main/java/io/permazen/kv/raft/RaftKVDatabase.java#L1212-L1218) (`permazen-kv-raft/src/main/java/io/permazen/kv/raft/RaftKVDatabase.java`)
- **Description:** In RaftKVDatabase.stop(), if open transactions do not finish cleaning up within the 5-second TimedWait (lines 1213-1218) or if the thread is interrupted, stop() logs a warning and continues to cleanup(). However, cleanup() immediately executes assert this.openTransactions.isEmpty() (line 1263). With assertions enabled, this throws AssertionError and aborts cleanup() before shutting down this.role, this.kv, this.logDirChannel, and this.network, leaving shuttingDown == true permanently. Even with assertions disabled, cleanup() never clears this.openTransactions, causing a subsequent start() to fail checkState().
- **Suggested Fix:** In cleanup(), force-close and clear any lingering openTransactions instead of asserting openTransactions.isEmpty() after a non-fatal timeout warning.

#### 30. [Low] RaftKVDatabase.followerProbingEnabled defaults to false despite documented default of true

- **Severity:** Low
- **Category:** Configuration Default Mismatch
- **Location:** [`RaftKVDatabase.java:438, 505`](permazen-kv-raft/src/main/java/io/permazen/kv/raft/RaftKVDatabase.java#L438) (`permazen-kv-raft/src/main/java/io/permazen/kv/raft/RaftKVDatabase.java`)
- **Description:** RaftKVDatabase.followerProbingEnabled (line 438) is left at Java's default false, contradicting both the class Javadoc (line 278) and setFollowerProbingEnabled() Javadoc (line 734) which state that follower probing is enabled by default. Similarly, performanceLogging (line 505) is initialized to true while setPerformanceLogging() Javadoc (line 835) states 'Default false'.
- **Suggested Fix:** Initialize boolean followerProbingEnabled = true; (or update documentation if intentional) and align performanceLogging's initial value with its documented default.

#### 31. [Low] RaftFallbackStatusCommand.printStatus() never displays standalone mode's Last Active time and omits null argument checks

- **Severity:** Low
- **Category:** Logic Bug
- **Location:** [`RaftFallbackStatusCommand.java:51-55, 92-100`](permazen-kv-raft/src/main/java/io/permazen/kv/raft/cmd/RaftFallbackStatusCommand.java#L51-L55) (`permazen-kv-raft/src/main/java/io/permazen/kv/raft/cmd/RaftFallbackStatusCommand.java`)
- **Description:** In RaftFallbackStatusCommand.printStatus() (lines 92-100), when printing the row for standalone mode (i == -1, where target == null) and standalone is not currently active (active == false), line 99 evaluates RaftFallbackStatusCommand.date(target != null ? target.getLastActiveTime() : null), which always passes null and prints "N/A" instead of calling db.getLastStandaloneActiveTime(). Additionally, lines 51-55 document @throws IllegalArgumentException if either parameter is null (matching RaftStatusCommand.printStatus()), but omit null checks and throw NullPointerException instead.
- **Suggested Fix:** Add Preconditions.checkArgument(out != null, "null out"); and Preconditions.checkArgument(db != null, "null db"); at the start of printStatus(), and on line 99 use target != null ? target.getLastActiveTime() : db.getLastStandaloneActiveTime() (after fixing the null check in FallbackKVDatabase.getLastStandaloneActiveTime()).

#### 32. [Low] TOCTOU double-reads in RaftStatusCommand.printStatus() can throw NPE or print inconsistent probe count

- **Severity:** Low
- **Category:** Concurrency/Race Condition
- **Location:** [`RaftStatusCommand.java:144-145, 158-159, 179-181`](permazen-kv-raft/src/main/java/io/permazen/kv/raft/cmd/RaftStatusCommand.java#L144-L145) (`permazen-kv-raft/src/main/java/io/permazen/kv/raft/cmd/RaftStatusCommand.java`)
- **Description:** RaftStatusCommand.printStatus() performs unlocked double-reads of concurrently mutable Raft state: (1) lines 144-145 check leader.getLeaseTimeout() != null and then call leader.getLeaseTimeout().offsetFromNow(); (2) lines 158-159 check follower.getLeaderTimestamp() != null and then call follower.getLeaderTimestamp().offsetFromNow(); (3) lines 179-181 save final int probed = follower.getNodesProbed() but then call follower.getNodesProbed() a second time when formatting. Because LeaderRole.scrubTimestamps() can concurrently reset leaseTimeout and follower.leaderTimestamp to null, cases (1) and (2) can throw NullPointerException, and case (3) can print -1 / N if probing ends concurrently.
- **Suggested Fix:** Capture leader.getLeaseTimeout() and follower.getLeaderTimestamp() into local variables before checking for null, and reuse the already-captured probed local variable on line 181.

#### 33. [Low] AppendResponse.checkArguments() allows negative matchIndex and lastLogIndex (-1)

- **Severity:** Low
- **Category:** API Contract Violation
- **Location:** [`AppendResponse.java:62-68`](permazen-kv-raft/src/main/java/io/permazen/kv/raft/msg/AppendResponse.java#L62-L68) (`permazen-kv-raft/src/main/java/io/permazen/kv/raft/msg/AppendResponse.java`)
- **Description:** AppendResponse.checkArguments() checks Preconditions.checkArgument(this.matchIndex >= -1) and Preconditions.checkArgument(this.matchIndex <= this.lastLogIndex), permitting matchIndex == -1 and lastLogIndex == -1. In Permazen Raft, log indices are non-negative (>= 0). If a malformed AppendResponse with matchIndex == -1 and lastLogIndex == -1 is decoded and processed by LeaderRole.caseAppendResponse() (line 849: follower.setNextIndex(Math.min(msg.getLastLogIndex() + 1, follower.getNextIndex()))), it sets follower.nextIndex to 0, violating LeaderRole.updateFollower()'s invariant assert nextIndex >= 1 (AssertionError when assertions are enabled).
- **Suggested Fix:** Change Preconditions.checkArgument(this.matchIndex >= -1); to Preconditions.checkArgument(this.matchIndex >= 0); (which together with matchIndex <= lastLogIndex also guarantees lastLogIndex >= 0).

#### 34. [Low] GrantVote constructors omit checkArguments(), bypassing header validation on construction and decoding

- **Severity:** Low
- **Category:** API Contract Violation
- **Location:** [`GrantVote.java:25-31`](permazen-kv-raft/src/main/java/io/permazen/kv/raft/msg/GrantVote.java#L25-L31) (`permazen-kv-raft/src/main/java/io/permazen/kv/raft/msg/GrantVote.java`)
- **Description:** Unlike all other Message subclasses (AppendRequest, AppendResponse, CommitRequest, CommitResponse, InstallSnapshot, RequestVote, PingRequest, PingResponse), GrantVote fails to call this.checkArguments() in both its public constructor (lines 25-27) and its deserialization constructor GrantVote(ByteBuffer, int) (lines 29-31). As a result, new GrantVote(0, null, null, -1) succeeds instead of throwing IllegalArgumentException, and Message.decode() accepts malformed GrantVote messages with clusterId == 0 or term <= 0 (violating Message.checkArguments(), which requires clusterId != 0 and term > 0). On an unconfigured node (currentTerm == 0), a decoded GrantVote with term == 0 bypasses the msg.getTerm() < this.currentTerm filter in RaftKVDatabase.receiveMessage().
- **Suggested Fix:** Invoke this.checkArguments(); at the end of both GrantVote constructors (with @SuppressWarnings("this-escape") on the public constructor, matching the other Message subclasses).

### permazen-kv-simple

_9 finding(s): 2 Critical, 4 High, 3 Medium_

#### 1. [Critical] Non-unique Lock comparators in TreeSet drop concurrent read locks and remove wrong owners' locks

- **Severity:** Critical
- **Category:** Concurrency / Locking Bug
- **Location:** [`Lock.java:28-38`](permazen-kv-simple/src/main/java/io/permazen/kv/simple/Lock.java#L28-L38) (`permazen-kv-simple/src/main/java/io/permazen/kv/simple/Lock.java`)
- **Description:** `Lock.MIN_COMPARATOR` and `Lock.MAX_COMPARATOR` compare only `min` (or `max`) and `isWrite`, omitting `owner` and the opposite bound (`max`/`min`). `LockManager` stores all active locks in `TreeSet<Lock> locksByMin` and `TreeSet<Lock> locksByMax` (`LockManager.java:62-63`). Because `TreeSet` treats elements comparing as `0` as duplicates, when two owners acquire read locks sharing the same `min` (or `max`) key, the second lock is silently discarded from `locksByMin`/`locksByMax` on `add()`, breaking conflict detection for subsequent writers. Worse, when the second owner calls `doRelease()`, `locksByMin.remove(lock)` removes the *first* owner's lock even though the first owner's transaction is still active.
- **Suggested Fix:** Include a total-ordering tie-breaker in `MIN_COMPARATOR` and `MAX_COMPARATOR` (comparing the other bound and a unique monotonic owner ID or identity tie-breaker) while ensuring search keys (`getMinKey`/`getMaxKey`) bound below/above all real locks, or map each bound to a `Set<Lock>`.

#### 2. [Critical] LockManager timeout calculation breaks holdTimeout=0 (1ms timeout), waitTimeout=0 (infinite wait), and multi-holder waits

- **Severity:** Critical
- **Category:** Concurrency / Locking Bug
- **Location:** [`LockManager.java:163-175, 272-277, 335-341`](permazen-kv-simple/src/main/java/io/permazen/kv/simple/LockManager.java#L163-L175) (`permazen-kv-simple/src/main/java/io/permazen/kv/simple/LockManager.java`)
- **Description:** Three interrelated timeout bugs exist in `LockManager.lock()` and `checkLock()`: (1) When `holdTimeout == 0` (documented as unlimited and the default in `new LockManager()`), `checkHoldTimeout(other.owner)` returns `0`, `checkLock()` returns `Math.max(0, 1) = 1`, and `lock()` computes `timeToWait = Math.min(waitTimeout, 1) = 1` ms — causing contested locks to fail with `WAIT_TIMEOUT_EXPIRED` after ~1ms instead of waiting `waitTimeout`. (2) When `waitTimeout == 0` (documented as unlimited), `Math.min(0, lockChecker.getTimeRemaining())` evaluates to `0`, causing `TimedWait.wait(lockObject, 0, lockChecker)` to wait indefinitely without waking up when the conflicting owner's `holdTimeout` expires. (3) When multiple owners hold conflicting locks, `checkLock()` returns only the first conflicting owner's remaining hold time; if that timeout is shorter than `waitTimeout` and another owner still blocks the lock, `TimedWait.wait()` returns `false` early (`WAIT_TIMEOUT_EXPIRED`) before `waitTimeout` has elapsed.
- **Suggested Fix:** Distinguish unlimited timeouts (`0`) from finite durations when computing `timeToWait` (treat `0` as `Long.MAX_VALUE` in `Math.min`), return a sentinel (e.g., `Long.MAX_VALUE`) from `checkLock()` when the conflicting holder has no hold timeout, and loop until `waitTimeout` actually expires or the lock is acquired.

#### 3. [High] SimpleKVDatabase loses holdTimeout across Java serialization, resetting it to 0

- **Severity:** High
- **Category:** Serialization Bug
- **Location:** [`SimpleKVDatabase.java:93-96, 129, 672-676`](permazen-kv-simple/src/main/java/io/permazen/kv/simple/SimpleKVDatabase.java#L93-L96) (`permazen-kv-simple/src/main/java/io/permazen/kv/simple/SimpleKVDatabase.java`)
- **Description:** `SimpleKVDatabase` implements `Serializable`, but `holdTimeout` is stored solely inside the `transient LockManager lockManager` field rather than in a serializable field. In `readObject()`, `this.lockManager = new LockManager(this)` reconstructs `lockManager` with `holdTimeout == 0`. Combined with the `LockManager` `holdTimeout == 0` bug, any deserialized `SimpleKVDatabase` silently loses its configured hold timeout and fails contested locks after 1ms.
- **Suggested Fix:** Store `holdTimeout` in a non-transient field on `SimpleKVDatabase` (or serialize it explicitly via `writeObject`/`readObject`) and restore `this.lockManager.setHoldTimeout(this.holdTimeout)` in `readObject()`.

#### 4. [High] SimpleKVTransaction.readOnlySnapshot() races outside database monitor, skips staleness checks, and leaks snapshot on error

- **Severity:** High
- **Category:** Concurrency / Resource Leak
- **Location:** [`SimpleKVTransaction.java:134-155`](permazen-kv-simple/src/main/java/io/permazen/kv/simple/SimpleKVTransaction.java#L134-L155) (`permazen-kv-simple/src/main/java/io/permazen/kv/simple/SimpleKVTransaction.java`)
- **Description:** `readOnlySnapshot()` acquires `this.kvdb.kv.readOnlySnapshot()` outside `synchronized (this.kvdb)`, allowing concurrent commits to mutate the underlying store between taking the snapshot and checking/applying `this.mutations`. It also omits `checkUsable(this)` and `checkState(this)`, permitting stale or expired transactions to return snapshots. Finally, if `mutation.apply(snapshot)` throws a runtime exception, the acquired `snapshot` is never closed.
- **Suggested Fix:** Synchronize the entire `readOnlySnapshot()` method on `this.kvdb`, invoke `checkUsable(this)` and `checkState(this)` before taking the snapshot, and close `snapshot` in a `catch`/`try` block if applying mutations throws.

#### 5. [High] XMLKVDatabase leaves memory inconsistent on readXML()/writeXML() failure and leaks non-atomic OutputStreams

- **Severity:** High
- **Category:** Data Integrity / Resource Leak
- **Location:** [`XMLKVDatabase.java:254-264, 266-318, 320-339`](permazen-kv-simple/src/main/java/io/permazen/kv/simple/XMLKVDatabase.java#L254-L264) (`permazen-kv-simple/src/main/java/io/permazen/kv/simple/XMLKVDatabase.java`)
- **Description:** (1) `readXML()` calls `this.kv.removeRange(null, null)` at line 269 before opening or parsing the XML input; if opening or parsing fails, the in-memory `kv` is left empty or partially populated while `generation` is not incremented. (2) In `writeXML()` (lines 323-335), if `write()` or `sync()` throws, the `finally` block only calls `cancel()` when `output instanceof AtomicUpdateFileOutputStream`; any other `OutputStream` returned by `StreamRepository` is never closed, leaking file descriptors. (3) If `writeXML()` throws during `postCommit()`, the in-memory `this.kv` retains the committed mutations while the backing XML file does not, causing memory/disk divergence.
- **Suggested Fix:** Load into a temporary `MemoryKVStore` in `readXML()` and atomically replace `this.kv` only after parsing succeeds; always close `output` in `writeXML()`'s `finally` block when `!successful` (calling `cancel()` first if `AtomicUpdateFileOutputStream`); and reload `readXML()` if `writeXML()` fails in `postCommit()`.

#### 6. [High] XXE and DTD expansion exposure in XMLKVDatabase.readXML()

- **Severity:** High
- **Category:** Security
- **Location:** [`XMLKVDatabase.java:300-312`](permazen-kv-simple/src/main/java/io/permazen/kv/simple/XMLKVDatabase.java#L300-L312) (`permazen-kv-simple/src/main/java/io/permazen/kv/simple/XMLKVDatabase.java`)
- **Description:** `XMLKVDatabase.readXML()` parses the XML database file via `new XMLSerializer(this.kv).read(new BufferedInputStream(input))`, which uses a default `XMLInputFactory` with DTD and external entity resolution enabled (see `permazen-kv`'s `XMLSerializer` finding). Loading an untrusted XML database file exposes the application to XXE file disclosure, SSRF, and billion-laughs DoS.
- **Suggested Fix:** Harden `XMLInputFactory` in `XMLSerializer` (disable `SUPPORT_DTD` and `IS_SUPPORTING_EXTERNAL_ENTITIES`) or pass a hardened `XMLStreamReader` from `XMLKVDatabase.readXML()`.

#### 7. [Medium] SimpleKVDatabase.start() and stop() do not start or stop the underlying AtomicKVStore

- **Severity:** Medium
- **Category:** Lifecycle / Resource Management
- **Location:** [`SimpleKVDatabase.java:185-197`](permazen-kv-simple/src/main/java/io/permazen/kv/simple/SimpleKVDatabase.java#L185-L197) (`permazen-kv-simple/src/main/java/io/permazen/kv/simple/SimpleKVDatabase.java`)
- **Description:** `SimpleKVDatabase.start()` is completely empty and `SimpleKVDatabase.stop()` only closes `this.keyWatchTracker`, never delegating to `this.kv.start()` or `this.kv.stop()`. While harmless when `kv` is an in-memory `MemoryKVStore`, passing a lifecycle-managed `AtomicKVStore` (such as `AtomicArrayKVStore` or `MVStoreAtomicKVStore`) leaves the underlying store unstarted or unclosed (leaking threads, locks, and file handles).
- **Suggested Fix:** Delegate `this.kv.start()` in `SimpleKVDatabase.start()` and `this.kv.stop()` in `SimpleKVDatabase.stop()` (or clearly document that callers own the `AtomicKVStore` lifecycle).

#### 8. [Medium] Unsynchronized write to waitTimeout in setTimeout() and missing staleness checks in setTimeout()/watchKey()

- **Severity:** Medium
- **Category:** Concurrency / API Contract Violation
- **Location:** [`SimpleKVTransaction.java:42, 67-75`](permazen-kv-simple/src/main/java/io/permazen/kv/simple/SimpleKVTransaction.java#L42) (`permazen-kv-simple/src/main/java/io/permazen/kv/simple/SimpleKVTransaction.java`)
- **Description:** `SimpleKVTransaction` documents that all fields are protected by `this.kvdb`'s monitor, yet `waitTimeout` is non-volatile and `setTimeout()` writes `this.waitTimeout = timeout` without synchronizing on `this.kvdb` (a data race with `SimpleKVDatabase.getLock()` reading `tx.waitTimeout` under `synchronized (this)`). Additionally, `watchKey()` does not verify `!this.stale`, violating the `KVTransaction.watchKey()` contract to throw `StaleKVTransactionException` on closed transactions.
- **Suggested Fix:** Synchronize `setTimeout()` and `watchKey()` on `this.kvdb` and check `tx.stale` (via `checkUsable` / `checkState`) in `watchKey()`.

#### 9. [Medium] XMLKVDatabase.checkState() throws RetryKVTransactionException without rolling back transaction or releasing locks

- **Severity:** Medium
- **Category:** Transaction / Locking Bug
- **Location:** [`XMLKVDatabase.java:243-251`](permazen-kv-simple/src/main/java/io/permazen/kv/simple/XMLKVDatabase.java#L243-L251) (`permazen-kv-simple/src/main/java/io/permazen/kv/simple/XMLKVDatabase.java`)
- **Description:** When an out-of-band XML file update increments `this.generation`, `XMLKVDatabase.checkState(tx)` throws `RetryKVTransactionException` without calling `this.rollback(tx)`. Callers in `SimpleKVDatabase` (`get`, `getAtLeast`, `getAtMost`, `put`, `remove`, `removeRange`, `commit`) do not catch `RetryKVTransactionException` from `checkState(tx)`, so the failed transaction remains non-stale and continues holding all previously acquired locks until `holdTimeout` expires or the caller explicitly rolls back.
- **Suggested Fix:** Call `this.rollback(tx)` before throwing `RetryKVTransactionException` in `XMLKVDatabase.checkState(tx)`.

### permazen-kv-spanner

_8 finding(s): 3 High, 2 Medium, 3 Low_

#### 1. [High] SpannerKVTransaction.getTimestamp() always returns null after commit() because cleanup() nulls this.context

- **Severity:** High
- **Category:** Logic Bug / Transaction Lifecycle
- **Location:** [`SpannerKVTransaction.java:136-157, 313-317`](permazen-kv-spanner/src/main/java/io/permazen/kv/spanner/SpannerKVTransaction.java#L136-L157) (`permazen-kv-spanner/src/main/java/io/permazen/kv/spanner/SpannerKVTransaction.java`)
- **Description:** SpannerKVTransaction.getTimestamp() is documented to return the commit timestamp for read-write transactions after commit() (and throws IllegalStateException in INITIAL and ACCESSED states). However, commit() calls cleanup() in its finally block, which sets this.context = null (line 315). In CLOSED state, both `this.context instanceof TransactionContext` (line 149) and `this.context instanceof ReadOnlyTransaction` (line 151) evaluate to false, making lines 149-150 unreachable dead code; getTimestamp() unconditionally returns null for every committed read-write transaction (and every closed read-only transaction), and also returns null instead of throwing IllegalStateException for rolled-back or aborted read-write transactions.
- **Suggested Fix:** Capture the read timestamp (for read-only transactions) or commit timestamp (for committed read-write transactions) into a dedicated field before cleanup() clears this.context, and track whether a read-write transaction committed successfully so getTimestamp() throws IllegalStateException if it was rolled back or aborted.

#### 2. [High] SpannerKVTransaction.delegate() leaks Spanner session and triggers AssertionError on rollback() after partial initialization failure

- **Severity:** High
- **Category:** Resource Leak / Error Handling
- **Location:** [`SpannerKVTransaction.java:259-265, 429-453`](permazen-kv-spanner/src/main/java/io/permazen/kv/spanner/SpannerKVTransaction.java#L259-L265) (`permazen-kv-spanner/src/main/java/io/permazen/kv/spanner/SpannerKVTransaction.java`)
- **Description:** In SpannerKVTransaction.delegate(), this.transactionManager (line 439) and this.context (line 433/440) are assigned directly to fields before transactionManager.begin() and new ReadWriteSpannerView(...) complete and before this.state is updated to State.ACCESSED (line 452). Because DatabaseClient.transactionManager() already checks out a pooled Spanner session, if begin() throws SpannerException or ReadWriteSpannerView construction fails (e.g., if SpannerKVDatabase.stop() ran concurrently so getExecutorService() returns null), this.state remains INITIAL while this.transactionManager and/or this.context are non-null. A subsequent rollback() (including the immediate rollback() inside get/getAtLeast/getAtMost/getRange's catch block) enters case INITIAL (lines 260-265), where `assert this.context == null` and `assert this.transactionManager == null` fail with AssertionError (with assertions enabled), or silently returns without closing them, leaking the pooled Spanner session.
- **Suggested Fix:** Construct transactionManager, context, and view in local variables inside a try block, closing them if any step throws, and only assign the fields and set this.state = State.ACCESSED once all initialization succeeds.

#### 3. [High] SpannerKVTransaction read catch(SpannerException) blocks are dead code, preventing implicit rollback on failed reads

- **Severity:** High
- **Category:** Transaction / Exception Handling / Resource Leak
- **Location:** [`SpannerKVTransaction.java:362-400, 446-447`](permazen-kv-spanner/src/main/java/io/permazen/kv/spanner/SpannerKVTransaction.java#L362-L400) (`permazen-kv-spanner/src/main/java/io/permazen/kv/spanner/SpannerKVTransaction.java`)
- **Description:** SpannerKVTransaction.delegate() passes this::wrapException as exceptionMapper into ReadWriteSpannerView -> ReadOnlySpannerView (wrapped by CachingKVStore). As a result, any SpannerException (including AbortedException) occurring during get(), getAtLeast(), getAtMost(), or getRange() is already converted into KVTransactionException / RetryKVTransactionException inside ReadOnlySpannerView (and CachingKVStore also wraps non-KVException errors in KVException) before propagating out. Therefore, the `catch (SpannerException e)` blocks in SpannerKVTransaction.get/getAtLeast/getAtMost/getRange (lines 362-400) are never entered for read failures, and this.rollback() is never called. This leaves this.state as ACCESSED and this.transactionManager unclosed/unrolled-back, violating KVTransaction's implicit rollback contract and leaking pooled Spanner sessions if the caller relies on implicit rollback. Additionally, SpannerExceptions thrown inside delegate() (e.g., begin()) when invoked from un-overridden write methods (put/remove/removeRange/adjustCounter/apply) escape unwrapped.
- **Suggested Fix:** Catch KVTransactionException (and SpannerException) on transaction operations and in getRange() iteration to ensure this.rollback() is invoked whenever a transaction fails, and catch/wrap SpannerException inside delegate().

#### 4. [Medium] ReadOnlySpannerView inconsistently caps forward scans at 0xff and fails to reject minKey > maxKey in getRange()

- **Severity:** Medium
- **Category:** Logic Bug / API Contract Violation
- **Location:** [`ReadOnlySpannerView.java:45-46, 136-161`](permazen-kv-spanner/src/main/java/io/permazen/kv/spanner/ReadOnlySpannerView.java#L45-L46) (`permazen-kv-spanner/src/main/java/io/permazen/kv/spanner/ReadOnlySpannerView.java`)
- **Description:** ReadOnlySpannerView.getPairs() (lines 157-161) hardcodes TOP_KEY = Key.of(0xff) as the exclusive upper bound when maxKey is null, whereas get(), getAtMost(), reverse getRange(..., true), and ReadWriteSpannerView.put()/removeRange() (which uses KeyRange.closedClosed(minKey, Key.of())) do not reject or exclude keys starting with 0xff. If any key starting with 0xff is stored, forward scans silently omit it while reverse scans and point lookups return it, violating KVStore consistency and CachingKVStore's invariant that forward and reverse reads agree. Additionally, ReadOnlySpannerView.getRange() never validates minKey <= maxKey and fails to throw IllegalArgumentException when minKey > maxKey as required by KVStore.getRange().
- **Suggested Fix:** Use KeyRange.closedClosed(min, Key.of()) when maxKey == null in getPairs() (matching ReadWriteSpannerView.bufferMutations()), or reject 0xff keys consistently across all read/write methods; and add `Preconditions.checkArgument(minKey == null || maxKey == null || minKey.compareTo(maxKey) <= 0, "minKey > maxKey")` in getRange() (plus early null return on minKey >= maxKey in getAtLeast()/getAtMost()).

#### 5. [Medium] SpannerKVDatabase initializes RTT moving average in milliseconds instead of nanoseconds

- **Severity:** Medium
- **Category:** Logic Bug / Unit Mismatch
- **Location:** [`SpannerKVDatabase.java:147, 286, 358-366`](permazen-kv-spanner/src/main/java/io/permazen/kv/spanner/SpannerKVDatabase.java#L147) (`permazen-kv-spanner/src/main/java/io/permazen/kv/spanner/SpannerKVDatabase.java`)
- **Description:** SpannerKVDatabase.getRttEstimate() and CachingKVStore expect RTT estimates in nanoseconds (compared against System.nanoTime()). However, SpannerKVDatabase.start() initializes `this.rtt = new MovingAverage(RTT_ESTIMATE_DECAY_FACTOR, INITIAL_RTT_ESTIMATE_MILLIS)` with the raw millisecond constant 50 instead of converting it to nanoseconds (50,000,000 ns), understating the initial RTT by 1,000,000x (compare CachingKVDatabase.java line 63 which uses TimeUnit.MILLISECONDS.toNanos). With decay factor 0.025, CachingKVStore severely underestimates RTT across many initial transactions and spawns redundant parallel Spanner RPCs instead of waiting for in-flight read-ahead loaders.
- **Suggested Fix:** Initialize this.rtt using TimeUnit.MILLISECONDS.toNanos(INITIAL_RTT_ESTIMATE_MILLIS).

#### 6. [Low] Unvalidated and unquoted tableName concatenated into SQL queries in ReadOnlySpannerView

- **Severity:** Low
- **Category:** Security (SQL Injection) / SQL Quoting
- **Location:** [`ReadOnlySpannerView.java:63-70, 120, 144`](permazen-kv-spanner/src/main/java/io/permazen/kv/spanner/ReadOnlySpannerView.java#L63-L70) (`permazen-kv-spanner/src/main/java/io/permazen/kv/spanner/ReadOnlySpannerView.java`)
- **Description:** ReadOnlySpannerView is a public class whose constructors accept any non-null tableName without validating it or quoting it as a SQL identifier, and concatenate it directly into SQL queries in getAtMost() (line 120) and getRange(..., true) (line 144) via `"SELECT key, val FROM " + this.tableName`. This allows SQL injection if an untrusted table name is passed directly to ReadOnlySpannerView, and even via SpannerKVDatabase.setTableName() (which permits any identifier matching [A-Za-z][_A-Za-z0-9]*), GoogleSQL reserved keywords (e.g., ORDER, GROUP, SELECT) cause SQL syntax errors in both ReadOnlySpannerView queries and SpannerKVDatabase.getCreateTableDDL() (line 420).
- **Suggested Fix:** Validate tableName against a strict identifier pattern in ReadOnlySpannerView's constructor and quote it with backticks (`...`) in SQL queries (and handle backticks appropriately in SpannerKVDatabase DDL / normalizeDDL).

#### 7. [Low] ReadWriteSpannerView.getRttEstimate() throws ClassCastException when constructed without batching

- **Severity:** Low
- **Category:** Logic Bug / ClassCastException
- **Location:** [`ReadWriteSpannerView.java:61-64, 77-88, 95-97`](permazen-kv-spanner/src/main/java/io/permazen/kv/spanner/ReadWriteSpannerView.java#L61-L64) (`permazen-kv-spanner/src/main/java/io/permazen/kv/spanner/ReadWriteSpannerView.java`)
- **Description:** ReadWriteSpannerView.getRttEstimate() unconditionally casts `(CachingKVStore)this.getBaseKVStore()`. When constructed with the public non-batching constructor ReadWriteSpannerView(String, ReadContext, Function) (lines 61-64), the base KVStore is a ReadOnlySpannerView, so calling getRttEstimate() throws ClassCastException. Additionally, the batching constructor at line 80 passes null for this.exceptionMapper, and the exceptionMapper field is never applied in bufferMutations().
- **Suggested Fix:** Guard the cast with `this.getBaseKVStore() instanceof CachingKVStore` (returning Double.NaN or throwing UnsupportedOperationException if batching is not enabled), and either apply exceptionMapper in bufferMutations() (passing it in the batching constructor too) or remove the unused field.

#### 8. [Low] SpannerKVTransaction.setReadOnly() fails to throw StaleKVTransactionException when closed

- **Severity:** Low
- **Category:** API Contract Violation / Transaction State
- **Location:** [`SpannerKVTransaction.java:183-190`](permazen-kv-spanner/src/main/java/io/permazen/kv/spanner/SpannerKVTransaction.java#L183-L190) (`permazen-kv-spanner/src/main/java/io/permazen/kv/spanner/SpannerKVTransaction.java`)
- **Description:** SpannerKVTransaction.setReadOnly(boolean) checks `this.state == State.INITIAL || readOnly == this.readOnly` without first checking for State.CLOSED. On a closed transaction, calling setReadOnly() with the current flag silently succeeds instead of throwing StaleKVTransactionException, and calling it with the opposite flag throws IllegalStateException("data already accessed") instead of StaleKVTransactionException, violating KVTransaction.setReadOnly().
- **Suggested Fix:** Add `if (this.state == State.CLOSED) throw new StaleKVTransactionException(this);` before checking state == State.INITIAL.

### permazen-kv-sql

_9 finding(s): 2 High, 3 Medium, 3 Low, 1 Info_

#### 1. [High] JDBC Connection leaked on exception in SQLKVDatabase.createTransaction() and createTransactionConnection()

- **Severity:** High
- **Category:** Resource Leak
- **Location:** [`SQLKVDatabase.java:286-296, 375-379`](permazen-kv-sql/src/main/java/io/permazen/kv/sql/SQLKVDatabase.java#L286-L296) (`permazen-kv-sql/src/main/java/io/permazen/kv/sql/SQLKVDatabase.java`)
- **Description:** In `SQLKVDatabase.createTransaction(Map<String, ?>)` (lines 286-296), after acquiring a JDBC `Connection` via `createTransactionConnection()`, if `setTransactionIsolation()`, `preBeginTransaction()`, `beginTransaction()`, `postBeginTransaction()`, or `createSQLKVTransaction()` throws a `SQLException` or `RuntimeException`, the `Connection` is never rolled back or closed. Similarly, in `createTransactionConnection()` (lines 375-379), if `configureConnection(connection)` throws an exception (e.g., MySQL `SET`, MSSQL `SET LOCK_TIMEOUT`, or SQLite `PRAGMA` failure), the `Connection` obtained from `this.dataSource.getConnection()` is leaked without closing (which also leaks on failure during `start()` at line 233). With any connection pool, repeated failures will exhaust the pool.
- **Suggested Fix:** Wrap both `createTransactionConnection()` and `createTransaction()` in try/catch blocks that close (and rollback if autoCommit is false) the `Connection` on any `Throwable` before rethrowing, attaching any cleanup exception via `Throwable.addSuppressed()`.

#### 2. [High] SQLKVTransaction.setReadOnly(true) crashes with IllegalArgumentException when rollbackForReadOnly is false (default for CockroachKVDatabase)

- **Severity:** High
- **Category:** Logic Bug
- **Location:** [`SQLKVTransaction.java:366-381`](permazen-kv-sql/src/main/java/io/permazen/kv/sql/SQLKVTransaction.java#L366-L381) (`permazen-kv-sql/src/main/java/io/permazen/kv/sql/SQLKVTransaction.java`)
- **Description:** In SQLKVTransaction, `this.view` is lazily initialized in `delegate()` (lines 366-370) rather than in the constructor (lines 72-77). In `setReadOnly(boolean readOnly)` (lines 373-381), when `!this.database.rollbackForReadOnly` is true, line 379 executes `this.view = new MutableView(this.view)`. If `setReadOnly(true)` is called on a newly created transaction before any KVStore operation (the standard lifecycle, including Spring `@Transactional(readOnly = true)` via `PermazenTransactionManager.configureTransaction()`), `this.view` is `null`, causing `MutableView`'s constructor (`Preconditions.checkArgument(kv != null, "null kv")`) to immediately throw `IllegalArgumentException: null kv`. Because `CockroachKVDatabase` calls `this.setRollbackForReadOnly(false)` in its constructor, every read-only CockroachDB transaction crashes on `setReadOnly(true)`. Additionally, line 376 uses `Preconditions.checkArgument(readOnly, ...)` (throwing `IllegalArgumentException`) instead of `IllegalStateException` when attempting to make a read-only transaction writable again, contradicting `KVTransaction.setReadOnly()`'s documented contract.
- **Suggested Fix:** Check `if (this.stale) throw new StaleKVTransactionException(this);`, change `Preconditions.checkArgument(readOnly, ...)` to `Preconditions.checkState(readOnly, ...)`, and replace `new MutableView(this.view)` with `new MutableView(this.delegate(), false)` (using `delegate()` to ensure initialization and disabling unnecessary read-tracking).

#### 3. [Medium] Thread-safety races on JDBC Connection in ResultSetIterator/handleException/closeConnection and premature remove() failure on iterator exhaustion

- **Severity:** Medium
- **Category:** Concurrency/Race Condition
- **Location:** [`SQLKVTransaction.java:298-337, 698-768`](permazen-kv-sql/src/main/java/io/permazen/kv/sql/SQLKVTransaction.java#L298-L337) (`permazen-kv-sql/src/main/java/io/permazen/kv/sql/SQLKVTransaction.java`)
- **Description:** `SQLKVTransaction` and its inner `ResultSetIterator` have multiple synchronization and iterator-lifecycle flaws: (1) `ResultSetIterator.hasNext()`, `next()`, and `close()` (lines 699, 715, 742, and `finalize()` at line 762) synchronize on `ResultSetIterator.this` instead of `SQLKVTransaction.this`, allowing JDBC calls on `this.resultSet`/`this.preparedStatement` to execute concurrently with `getSQL`/`putSQL`/`commit`/`rollback` on the same non-thread-safe JDBC `Connection`, violating `KVStore`'s thread-safety guarantee (which explicitly covers `CloseableIterator` access). (2) `handleException()` (lines 298-310) releases `synchronized (this)` before calling `this.connection.rollback()` and `this.closeConnection()`, while `closeConnection()` (lines 316-325) reads and writes non-volatile `this.closed` without synchronization (and is also invoked from `finalize()` at line 333 on the finalizer thread). (3) In `ResultSetIterator.hasNext()` (lines 709-710) and `remove()` (line 733), if `hasNext()` is called after `next()` on the last row (e.g., by a peeking/filtering iterator adapter), `hasNext()` auto-closes the iterator (`this.closed = true`), causing a subsequent `remove()` of that last element to throw `IllegalStateException` even though `this.removeKey` is valid and the transaction is open.
- **Suggested Fix:** Synchronize `ResultSetIterator` JDBC operations on `SQLKVTransaction.this` (avoiding lock inversion), make `closeConnection()` synchronized on `SQLKVTransaction.this` (and keep `handleException()`'s rollback/close synchronized), and distinguish explicit user `close()` from `ResultSet` exhaustion in `ResultSetIterator` so `remove()` remains valid for the last yielded key after exhaustion.

#### 4. [Medium] SQLKVTransaction fails to set mutated=true on adjustCounter() and single-key getRange().remove(), and violates Iterator.remove() contract

- **Severity:** Medium
- **Category:** Transaction/MVCC Bug
- **Location:** [`SQLKVTransaction.java:341-363, 608-640`](permazen-kv-sql/src/main/java/io/permazen/kv/sql/SQLKVTransaction.java#L341-L363) (`permazen-kv-sql/src/main/java/io/permazen/kv/sql/SQLKVTransaction.java`)
- **Description:** `SQLKVTransaction` tracks mutations via `this.mutated = true` in `put()`, `remove()`, `removeRange()`, and `apply()` (lines 341-363) so that `setReadOnly(true)` can reject already-mutated transactions when `rollbackForReadOnly == false`. However: (1) `SQLKVTransaction` does not override `adjustCounter(ByteData, long)`, so `ForwardingKVStore.adjustCounter()` invokes `SQLView` -> `AbstractKVStore.adjustCounter()` -> `SQLView.put()` -> `putSQL()`, mutating the database without setting `this.mutated = true`. (2) In `SQLView.getRange()` (line 638), the single-key consecutive range iterator calls `SQLView.this.remove(minKey)` directly instead of `SQLKVTransaction.this.remove(minKey)`, bypassing `this.mutated = true` (and bypassing `MutableView` if `setReadOnly(true)` is called after creating the iterator). If `setReadOnly(true)` is subsequently called when `rollbackForReadOnly == false`, it succeeds and `commit()` commits those mutations to the database on a read-only transaction. (3) Both anonymous single-key iterators in `SQLView.getRange()` (lines 608-611, 634-639) throw `NoSuchElementException` instead of `IllegalStateException` if `remove()` is called before `next()`, and the non-empty iterator permits calling `remove()` repeatedly after a single `next()` without throwing `IllegalStateException`.
- **Suggested Fix:** Override `adjustCounter(ByteData, long)` in `SQLKVTransaction` to set `this.mutated = true` (or set `this.mutated = true` inside `putSQL`/`removeSQL`/`removeRangeSQL`/`applyBatch`), call `SQLKVTransaction.this.remove(minKey)` in the single-key iterator, throw `IllegalStateException` in `remove()`, and track a `removed` flag to forbid duplicate `remove()` calls.

#### 5. [Medium] Stale SQLKVTransaction silently accepts operations when backed by MutableView and in setTimeout()/setReadOnly()

- **Severity:** Medium
- **Category:** API Contract Violation
- **Location:** [`SQLKVTransaction.java:85-88, 341-381`](permazen-kv-sql/src/main/java/io/permazen/kv/sql/SQLKVTransaction.java#L85-L88) (`permazen-kv-sql/src/main/java/io/permazen/kv/sql/SQLKVTransaction.java`)
- **Description:** `SQLKVTransaction` only checks `this.stale` inside `getSQL`/`putSQL`/etc. (invoked via `SQLView`), not in `delegate()` (lines 366-370), `put`/`remove`/`removeRange`/`apply` (lines 341-363), `setTimeout()` (lines 85-88), or `setReadOnly()` (lines 373-381). When a read-only transaction uses a `MutableView` (`rollbackForReadOnly == false`), after `commit()` or `rollback()` marks the transaction stale and closes the connection, subsequent `put()`, `remove()`, `removeRange()`, `apply()`, `adjustCounter()`, and `get()` (for keys buffered in `MutableView.writes`) silently succeed against the in-memory `MutableView` instead of throwing `StaleKVTransactionException`. Similarly, `setTimeout()` and `setReadOnly()` on a stale transaction silently succeed instead of throwing `StaleKVTransactionException` as required by `KVTransaction`.
- **Suggested Fix:** Synchronize `setTimeout()` (or make `this.stale` volatile) and check `if (this.stale) throw new StaleKVTransactionException(this);` in `delegate()`, `setTimeout()`, and `setReadOnly()`.

#### 6. [Low] SQLDriverKVImplementation loads JDBC driver with initialize=false, preventing static DriverManager registration

- **Severity:** Low
- **Category:** Logic Bug
- **Location:** [`SQLDriverKVImplementation.java:74-86`](permazen-kv-sql/src/main/java/io/permazen/kv/sql/SQLDriverKVImplementation.java#L74-L86) (`permazen-kv-sql/src/main/java/io/permazen/kv/sql/SQLDriverKVImplementation.java`)
- **Description:** `SQLDriverKVImplementation.createKVDatabase()` (line 75) loads the JDBC driver with `Class.forName(this.driverClassName, false, Thread.currentThread().getContextClassLoader())`, passing `initialize = false` and discarding the return value, and then instantiates `new DriverManagerDataSource(jdbcUri.toString())` without setting `driverClassName`. Because `initialize` is `false`, the driver class's static initializer (which registers the driver with `DriverManager`) is not executed, breaking driver registration for any alternative/legacy JDBC driver passed to the constructor that does not rely on `META-INF/services/java.sql.Driver` or is added to the context class loader after `DriverManager` initialization.
- **Suggested Fix:** Pass `true` as the `initialize` argument to `Class.forName(this.driverClassName, true, Thread.currentThread().getContextClassLoader())` (or configure `driverClassName` on `DriverManagerDataSource`).

#### 7. [Low] SQLKVTransaction.getRange() and removeRange() do not throw IllegalArgumentException when minKey > maxKey

- **Severity:** Low
- **Category:** API Contract Violation
- **Location:** [`SQLKVTransaction.java:141-159, 176-189, 590-648`](permazen-kv-sql/src/main/java/io/permazen/kv/sql/SQLKVTransaction.java#L141-L159) (`permazen-kv-sql/src/main/java/io/permazen/kv/sql/SQLKVTransaction.java`)
- **Description:** `KVStore.getRange()` and `KVStore.removeRange()` specify `@throws IllegalArgumentException if minKey > maxKey`. `SQLKVTransaction.getRangeSQL()` (lines 141-159), `SQLView.getRange()` (lines 590-648), and `removeRangeSQL()` (lines 176-189) never validate `minKey.compareTo(maxKey) <= 0`, silently executing a SQL query or `DELETE` returning/affecting zero rows instead of throwing `IllegalArgumentException`.
- **Suggested Fix:** Add `if (minKey != null && maxKey != null) Preconditions.checkArgument(minKey.compareTo(maxKey) <= 0, "minKey > maxKey");` in `getRangeSQL()` and `removeRangeSQL()` (and before the consecutive-key shortcut in `SQLView.getRange()`).

#### 8. [Low] Integer overflow in SQLKVTransaction.setQueryTimeout() calculation for large timeout values

- **Severity:** Low
- **Category:** Encoding/Ordering Bug
- **Location:** [`SQLKVTransaction.java:433, 469, 492`](permazen-kv-sql/src/main/java/io/permazen/kv/sql/SQLKVTransaction.java#L433) (`permazen-kv-sql/src/main/java/io/permazen/kv/sql/SQLKVTransaction.java`)
- **Description:** `SQLKVTransaction.query()` (line 433), `update()` (line 469), and `updateBatch()` (line 492) convert the `long` millisecond timeout to seconds via `(int)((this.timeout + 999) / 1000)` and pass it to `PreparedStatement.setQueryTimeout(int)`. If `this.timeout > Integer.MAX_VALUE * 1000L` (or `> Long.MAX_VALUE - 999`, e.g., `Long.MAX_VALUE`), the arithmetic overflows `long` or wraps when narrowed to `int`, producing a negative (or silently truncated) timeout that causes `PreparedStatement.setQueryTimeout()` to throw `SQLException` and abort the transaction.
- **Suggested Fix:** Compute query timeout with overflow protection and clamping: `final int seconds = this.timeout == 0 ? 0 : (int)Math.min((this.timeout - 1) / 1000 + 1, Integer.MAX_VALUE);`.

#### 9. [Info] Orphaned createTable-oracle.sql resource contains invalid Oracle SQL (VARBINARY)

- **Severity:** Info
- **Category:** Build/POM Issue
- **Location:** [`createTable-oracle.sql:1-5`](permazen-kv-sql/src/main/resources/io/permazen/kv/sql/createTable-oracle.sql#L1-L5) (`permazen-kv-sql/src/main/resources/io/permazen/kv/sql/createTable-oracle.sql`)
- **Description:** `permazen-kv-sql/src/main/resources/io/permazen/kv/sql/createTable-oracle.sql` is an unreferenced, orphaned resource file containing invalid Oracle SQL (`VARBINARY(4194304)`, which is not an Oracle SQL data type; Oracle uses `RAW` up to 2000 bytes or `BLOB`).
- **Suggested Fix:** Remove the unused `createTable-oracle.sql` resource or replace it with valid Oracle DDL if Oracle support is intended.

### permazen-kv-sqlite

_4 finding(s): 1 High, 1 Medium, 2 Low_

#### 1. [High] SQLiteKVDatabase MEMORY_FILE creates an on-disk ':memory' file and URI construction corrupts file paths with spaces/special characters

- **Severity:** High
- **Category:** Logic Bug
- **Location:** [`SQLiteKVDatabase.java:48, 134-140`](permazen-kv-sqlite/src/main/java/io/permazen/kv/sqlite/SQLiteKVDatabase.java#L48) (`permazen-kv-sqlite/src/main/java/io/permazen/kv/sqlite/SQLiteKVDatabase.java`)
- **Description:** `SQLiteKVDatabase.MEMORY_FILE` (line 48) is defined as `new File(":memory")` (missing SQLite's required trailing colon `:memory:`), and `start()` (line 136) constructs the JDBC URL as `"jdbc:sqlite:" + this.file.toURI().toString().substring("file:".length())`. This causes two failures: (1) Passing `MEMORY_FILE` calls `new File(":memory").toURI()`, which resolves it relative to the current working directory (`"file:/cwd/:memory"`) and strips `"file:"`, producing `"jdbc:sqlite:/cwd/:memory"` — creating a persistent file named `:memory` on disk instead of an in-memory database (and even `"jdbc:sqlite::memory:"` with `SQLiteDataSource` would open a distinct empty database per `getConnection()` call unless shared-cache mode + a retained connection is used). (2) For normal files whose path contains spaces or URI-special characters (` `, `#`, `?`, `%`), `File.toURI()` percent-encodes them (e.g., `%20`), and `.substring("file:".length())` strips the `file:` scheme prefix; per SQLite's URI filename rules, `SQLITE_OPEN_URI` only decodes percent-escapes when the filename begins with `file:`, so SQLite treats `%20` literally and opens the wrong file or fails with `SQLITE_CANTOPEN`.
- **Suggested Fix:** Change `MEMORY_FILE` to `new File(":memory:")` and handle `MEMORY_FILE.equals(this.file)` explicitly (using a shared-cache URI such as `jdbc:sqlite:file:permazen?mode=memory&cache=shared` with a sentinel connection held open until `stop()`, or a single-connection DataSource). For regular files with `SQLiteOpenMode.OPEN_URI`, preserve the `file:` prefix (`"jdbc:sqlite:" + this.file.toURI()`) so SQLite properly decodes URI-escaped paths.

#### 2. [Medium] SQLiteKVDatabase never overrides createSQLKVTransaction(), leaving SQLiteKVTransaction dead and PRAGMA busy_timeout unset

- **Severity:** Medium
- **Category:** Logic Bug
- **Location:** [`SQLiteKVDatabase.java:37-215`](permazen-kv-sqlite/src/main/java/io/permazen/kv/sqlite/SQLiteKVDatabase.java#L37-L215) (`permazen-kv-sqlite/src/main/java/io/permazen/kv/sqlite/SQLiteKVDatabase.java`)
- **Description:** `SQLiteKVTransaction` overrides `setTimeout(long)` to configure SQLite's `PRAGMA busy_timeout`, and `SQLiteKVDatabase` declares `DEFAULT_LOCK_TIMEOUT = 10` (line 50). However, `SQLiteKVDatabase` never overrides `SQLKVDatabase.createSQLKVTransaction(Connection)` (unlike MySQL, MSSQL, and CockroachDB). Consequently, `SQLiteKVDatabase.createTransaction()` always instantiates the base `SQLKVTransaction`, `SQLiteKVTransaction` is completely unreachable dead code, `PRAGMA busy_timeout` is never executed when `tx.setTimeout()` is called, and `DEFAULT_LOCK_TIMEOUT` is never applied. (Additionally, `SQLiteKVTransaction.setTimeout(0)` passes `0` to `PRAGMA busy_timeout=0`, which disables SQLite's busy handler and fails immediately with `SQLITE_BUSY` rather than implementing `KVTransaction.setTimeout(0)`'s unlimited timeout contract, and is unsynchronized without checking `stale`.)
- **Suggested Fix:** Override `createSQLKVTransaction(Connection)` in `SQLiteKVDatabase` to return `new SQLiteKVTransaction(this, connection)`, apply the default `busy_timeout` in `configureConnection()`/`SQLiteConfig`, and fix `SQLiteKVTransaction.setTimeout(long)` to synchronize, check `stale`, map `timeout == 0` to `Integer.MAX_VALUE` (or document SQLite's limitation), and clamp values > `Integer.MAX_VALUE`.

#### 3. [Low] SQLiteKVDatabase.initializeDatabaseIfNecessary() commits via raw SQL COMMIT instead of connection.commit()

- **Severity:** Low
- **Category:** Transaction/MVCC Bug
- **Location:** [`SQLiteKVDatabase.java:156-161`](permazen-kv-sqlite/src/main/java/io/permazen/kv/sqlite/SQLiteKVDatabase.java#L156-L161) (`permazen-kv-sqlite/src/main/java/io/permazen/kv/sqlite/SQLiteKVDatabase.java`)
- **Description:** `SQLiteKVDatabase.initializeDatabaseIfNecessary(Connection)` (lines 156-161) starts a transaction via JDBC `this.beginTransaction(connection)` (`connection.setAutoCommit(false)`), executes `CREATE TABLE IF NOT EXISTS`, and then commits using raw SQL `statement.execute("COMMIT")` instead of `connection.commit()`. Bypassing `connection.commit()` leaves the JDBC driver/connection pool believing a transaction is still active with `autoCommit == false` (which can cause pooled `DataSource`s configured via `setDataSource()` to issue a failing `rollback()` when the connection is returned to the pool), and does not roll back if `statement.execute(sql)` throws.
- **Suggested Fix:** Use `connection.commit()` instead of `statement.execute("COMMIT")`, and roll back on `SQLException` (or omit manual transaction wrapping since DDL in autocommit mode is already transactional in SQLite).

#### 4. [Low] SQLiteKVDatabase.quote() fails to escape embedded double quotes (SQL injection / broken identifier quoting)

- **Severity:** Low
- **Category:** Security
- **Location:** [`SQLiteKVDatabase.java:193-195`](permazen-kv-sqlite/src/main/java/io/permazen/kv/sqlite/SQLiteKVDatabase.java#L193-L195) (`permazen-kv-sqlite/src/main/java/io/permazen/kv/sqlite/SQLiteKVDatabase.java`)
- **Description:** `SQLiteKVDatabase.quote(String name)` (lines 193-195) returns `"\"" + name + "\""` without escaping embedded double-quote characters (`"` must be doubled as `""` in SQLite) and without checking for null (violating `SQLKVDatabase.quote()`'s `@throws IllegalArgumentException if name is null`). Any table or column name containing `"` breaks out of the identifier quoting, causing SQL syntax errors or SQL injection if dynamic names are supplied.
- **Suggested Fix:** Validate `Preconditions.checkArgument(name != null, "null name");` and escape embedded double quotes: `return "\"" + name.replace("\"", "\"\"") + "\"";`.

### permazen-kv-test

_4 finding(s): 3 Medium, 1 Low_

#### 1. [Medium] KVDatabaseTest.testSortOrder does not check total count of returned pairs

- **Severity:** Medium
- **Category:** Broken test assertion / masked DB bug
- **Location:** [`KVDatabaseTest.java:328-341`](permazen-kv-test/src/main/java/io/permazen/kv/test/KVDatabaseTest.java#L328-L341) (`permazen-kv-test/src/main/java/io/permazen/kv/test/KVDatabaseTest.java`)
- **Description:** In testSortOrder(), after writing pairs.length (20) key/value pairs and iterating tx.getRange(null, null, false), the loop verifies each returned KVPair against pairs[index2++] but never asserts that index2 == pairs.length after the loop terminates. If getRange() returns an empty iterator or stops prematurely before yielding all entries, the test silently passes.
- **Suggested Fix:** Assert Assert.assertEquals(index2, pairs.length) immediately after the while (i.hasNext()) loop inside the verification transaction.

#### 2. [Medium] KVDatabaseTest.testConflictingTransactions accepts any RuntimeException from showKV and breaks thread affinity

- **Severity:** Medium
- **Category:** Broken exception check / masked DB bug / thread-affinity violation
- **Location:** [`KVDatabaseTest.java:487-496, 540-545`](permazen-kv-test/src/main/java/io/permazen/kv/test/KVDatabaseTest.java#L487-L496) (`permazen-kv-test/src/main/java/io/permazen/kv/test/KVDatabaseTest.java`)
- **Description:** In testConflictingTransactions(), write-time failures (lines 475-476) and commit-time failures (line 518) strictly require RetryKVTransactionException, but showKV() at lines 489-494 catches any RuntimeException and testConflictingTransactions records fails[i] = "" + e without verifying e instanceof RetryKVTransactionException. Any unexpected RuntimeException (e.g., NullPointerException, IllegalStateException, StaleKVTransactionException) thrown during getRange() in showKV() is accepted as a valid conflict failure, masking real KVStore/KVTransaction bugs. Additionally, showKV(txs[i], ...) (line 489), showKV(tx2, ...) (line 541), and tx2.rollback() (line 544) execute on the main test thread instead of this.threads[i] / this.threads[0], violating single-thread transaction affinity for databases with transactionsAreThreadSafe() == false (such as XodusKVDatabaseTest).
- **Suggested Fix:** Run showKV() and rollback() on the corresponding transaction executor thread (this.threads[i] / this.threads[0]), and assert that any exception returned by showKV() at line 490 is an instance of RetryKVTransactionException.

#### 3. [Medium] KVDatabaseTest.testNonconflictingTransactions commits empty transaction on read/write retry and drops wf Future

- **Severity:** Medium
- **Category:** Broken retry logic / swallowed exception / thread-affinity violation
- **Location:** [`KVDatabaseTest.java:570-614`](permazen-kv-test/src/main/java/io/permazen/kv/test/KVDatabaseTest.java#L570-L614) (`permazen-kv-test/src/main/java/io/permazen/kv/test/KVDatabaseTest.java`)
- **Description:** In testNonconflictingTransactions(), when rf.get() or wf.get() throws ExecutionException wrapping RetryKVTransactionException (lines 581-586), txs[i] is replaced with a fresh empty transaction via this.createKVTransaction(store) and the loop breaks. Execution then immediately enters the commit loop (lines 592-613), which commits the brand-new empty transaction (without having run Reader or Writer on it) and sets txs[i] = null, silently skipping that transaction's work. In addition, breaking after rf fails leaves the already-submitted wf Future unawaited (swallowing any exception from wf), omits updateRetryStats(), and invokes createKVTransaction(store) on the main test thread rather than on this.threads[i] (inconsistent with lines 569 and 609 and breaking thread affinity for implementations where transactionsAreThreadSafe() is false).
- **Suggested Fix:** On RetryKVTransactionException during Reader/Writer, await/cancel or drain any remaining Future on threads[i], call updateRetryStats(), recreate txs[i] on threads[i], and skip committing that empty transaction in the current iteration (e.g., continue/re-run its read+write before committing).

#### 4. [Low] AtomicKVStoreTest leaks earlier DataProvider temp directories and can NPE in cleanup()

- **Severity:** Low
- **Category:** Resource leak / NPE in cleanup
- **Location:** [`AtomicKVStoreTest.java:47-82`](permazen-kv-test/src/main/java/io/permazen/kv/test/AtomicKVStoreTest.java#L47-L82) (`permazen-kv-test/src/main/java/io/permazen/kv/test/AtomicKVStoreTest.java`)
- **Description:** genAtomicKVStores() is a TestNG @DataProvider invoked separately for each @Test method (testAtomicKVStore and testChangeUnderneath). Each invocation creates a new temporary directory and overwrites the single instance field this.dir (line 69). @AfterClass cleanup() only deletes the final this.dir, leaking the temporary directory created for the first test method on disk. Additionally, if cleanup() runs when this.dir is null (e.g., if genAtomicKVStores() was skipped or failed before creating the directory), this.dir.toPath() throws NullPointerException.
- **Suggested Fix:** Track all created temporary directories in a collection (e.g., List<File> dirs) and delete all non-null existing directories in cleanup() after checking for null.

### permazen-kv-xodus

_7 finding(s): 1 High, 4 Medium, 2 Low_

#### 1. [High] First transaction being read-only on a new XodusKVDatabase throws ReadonlyTransactionException

- **Severity:** High
- **Category:** Lifecycle / Transaction Bug
- **Location:** [`XodusKVDatabase.java:152-170`](permazen-kv-xodus/src/main/java/io/permazen/kv/xodus/XodusKVDatabase.java#L152-L170) (`permazen-kv-xodus/src/main/java/io/permazen/kv/xodus/XodusKVDatabase.java`)
- **Description:** XodusKVDatabase.start() opens the Xodus Environment (line 169) without creating/opening the configured Store. Instead, XodusKVStore's constructor (lines 82-87) calls `env.openStore(storeName, StoreConfig.WITHOUT_DUPLICATES_WITH_PREFIXING, this.tx)` lazily inside each transaction. If the very first transaction on a brand-new XodusKVDatabase is set read-only (`tx.setReadOnly(true)`), Xodus attempts to create the missing store inside a read-only transaction (`beginReadonlyTransaction()`) and throws `ReadonlyTransactionException`.
- **Suggested Fix:** Create/open the store once inside a write transaction during XodusKVDatabase.start() (e.g., via env.executeInTransaction()), or handle StoreConfig.USE_EXISTING in XodusKVStore for read-only transactions when the store does not yet exist.

#### 2. [Medium] XodusKVDatabase.stop() fails to close Environment if any open transaction rollback throws

- **Severity:** Medium
- **Category:** Resource Leak / Exception Handling Bug
- **Location:** [`XodusKVDatabase.java:174-208`](permazen-kv-xodus/src/main/java/io/permazen/kv/xodus/XodusKVDatabase.java#L174-L208) (`permazen-kv-xodus/src/main/java/io/permazen/kv/xodus/XodusKVDatabase.java`)
- **Description:** XodusKVDatabase.stop() iterates over open transactions and invokes `tx.rollback()` (line 180) without a try/catch block. If rolling back any transaction throws an exception (e.g., ExodusException on cross-thread abort or corrupted transaction state), stop() aborts immediately without rolling back remaining transactions and without closing this.env, leaking the Xodus Environment and leaving this.env non-null.
- **Suggested Fix:** Wrap each `tx.rollback()` call in a try/catch (Throwable) block that logs and continues, ensuring all open transactions are attempted and `this.env.close()` always runs.

#### 3. [Medium] XodusKVStore.close(true) leaks Xodus Transaction if tx.commit() throws an exception

- **Severity:** Medium
- **Category:** Resource Leak
- **Location:** [`XodusKVStore.java:290-303`](permazen-kv-xodus/src/main/java/io/permazen/kv/xodus/XodusKVStore.java#L290-L303) (`permazen-kv-xodus/src/main/java/io/permazen/kv/xodus/XodusKVStore.java`)
- **Description:** In XodusKVStore.close(boolean commit) (lines 290-303), `this.closed` is atomically set to true before calling `this.tx.commit()`. If `this.tx.commit()` throws a RuntimeException (e.g., ExodusException or I/O failure), `this.tx.abort()` is never called, and subsequent close()/rollback() calls return immediately because `this.closed` is already true. The leaked Xodus Transaction blocks Xodus GC and causes Environment.close() to fail with ExodusException.
- **Suggested Fix:** Wrap `this.tx.commit()` in a try/finally block so that `this.tx.abort()` is always invoked if commit returns false or throws an exception.

#### 4. [Medium] XodusKVTransaction is annotated @ThreadSafe but releases its lock before executing Xodus Transaction operations

- **Severity:** Medium
- **Category:** Concurrency / Thread Safety Bug
- **Location:** [`XodusKVTransaction.java:27-28, 58-77, 111-118`](permazen-kv-xodus/src/main/java/io/permazen/kv/xodus/XodusKVTransaction.java#L27-L28) (`permazen-kv-xodus/src/main/java/io/permazen/kv/xodus/XodusKVTransaction.java`)
- **Description:** XodusKVTransaction is annotated @ThreadSafe and extends ForwardingKVStore, where synchronized delegate() (line 112) returns this.delegate and immediately releases the lock before ForwardingKVStore executes operations on the underlying non-thread-safe Xodus Transaction inside XodusKVStore. Concurrent operations or concurrent commit()/rollback()/stop() race on the underlying Xodus Transaction.
- **Suggested Fix:** Either synchronize all forwarded KVStore methods on XodusKVTransaction (or remove the misleading @ThreadSafe claim and guard against concurrent commit/rollback/stop).

#### 5. [Medium] XodusKVTransaction.readOnlySnapshot() omits in-transaction mutations on read-only transactions

- **Severity:** Medium
- **Category:** Logic / API Contract Violation
- **Location:** [`XodusKVTransaction.java:92-97, 122-131`](permazen-kv-xodus/src/main/java/io/permazen/kv/xodus/XodusKVTransaction.java#L92-L97) (`permazen-kv-xodus/src/main/java/io/permazen/kv/xodus/XodusKVTransaction.java`)
- **Description:** When an XodusKVTransaction is configured read-only (`setReadOnly(true)`), mutations are allowed per the KVTransaction contract and buffered in `this.delegate = new MutableView(this.kv, false)` (line 128). However, XodusKVTransaction.readOnlySnapshot() (lines 93-97) calls `this.buildKV().readOnlySnapshot()`, which snapshots `this.kv` directly and silently drops all mutations made in the read-only transaction, violating KVTransaction.readOnlySnapshot().
- **Suggested Fix:** When `this.transactionType.isReadOnly()`, apply/overlay a cloned copy of the MutableView's buffered Writes onto the underlying XodusKVStore read-only snapshot (wrapped as a read-only CloseableKVStore).

#### 6. [Low] XodusKVStore.getRange() leaks an open Xodus Cursor when minKey > maxKey

- **Severity:** Low
- **Category:** Resource Leak
- **Location:** [`XodusKVStore.java:204-207, 320-325`](permazen-kv-xodus/src/main/java/io/permazen/kv/xodus/XodusKVStore.java#L204-L207) (`permazen-kv-xodus/src/main/java/io/permazen/kv/xodus/XodusKVStore.java`)
- **Description:** XodusKVStore.getRange() calls `this.store.openCursor(this.tx)` (line 206) before new XodusIter(...) validates `minKey <= maxKey` (lines 323-324). If minKey > maxKey, IllegalArgumentException is thrown and the opened Xodus Cursor is leaked until the entire transaction (or long-lived readOnlySnapshot) is closed.
- **Suggested Fix:** Check `Preconditions.checkArgument(minKey == null || maxKey == null || minKey.compareTo(maxKey) <= 0, "minKey > maxKey");` before calling `this.store.openCursor(this.tx)`.

#### 7. [Low] XodusKVStore.removeRange() fails to throw IllegalArgumentException when minKey > maxKey

- **Severity:** Low
- **Category:** API Contract Violation
- **Location:** [`XodusKVStore.java:224-237`](permazen-kv-xodus/src/main/java/io/permazen/kv/xodus/XodusKVStore.java#L224-L237) (`permazen-kv-xodus/src/main/java/io/permazen/kv/xodus/XodusKVStore.java`)
- **Description:** XodusKVStore.removeRange(ByteData minKey, ByteData maxKey) never validates that minKey <= maxKey. When minKey > maxKey, it silently performs no deletions instead of throwing IllegalArgumentException as required by KVStore.removeRange().
- **Suggested Fix:** Add `Preconditions.checkArgument(minKey == null || maxKey == null || minKey.compareTo(maxKey) <= 0, "minKey > maxKey");` at the start of removeRange().

### permazen-main

_39 finding(s): 13 High, 20 Medium, 6 Low_

#### 1. [High] @ReferencePath bytecode passes Object.class instead of model interface to parseReferencePath()

- **Severity:** High
- **Category:** Bytecode Generation / Logic Bug
- **Location:** [`ClassGenerator.java:516-526`](permazen-main/src/main/java/io/permazen/ClassGenerator.java#L516-L526) (`permazen-main/src/main/java/io/permazen/ClassGenerator.java`)
- **Description:** In ClassGenerator.addReferencePathMethod(), the generated lazy-initialization bytecode resolves the ReferencePath by calling `this.$tx.getPermazen().parseReferencePath(this.getClass().getSuperclass(), path.toString())`. However, when the @PermazenType model type is an interface (e.g., `@PermazenType public interface TreeNode`), the generated subclass extends `java.lang.Object` and implements the model interface, so `this.getClass().getSuperclass()` evaluates to `Object.class` instead of `this.modelClass`. As a result, `parseReferencePath(Object.class, ...)` resolves the path across all model classes in the database (plus UntypedPermazenObject) instead of the interface type. Whenever another model class defines a reference field with the same name as a forward step in the path (and a different storage ID), invoking the @ReferencePath method throws `IllegalArgumentException: path is ambiguous due to traversal of different fields in different types` at runtime even though ReferencePathScanner validated the path against `this.modelClass` at startup; for empty or inverse paths, the parsed path also gets overly broad starting types.
- **Suggested Fix:** Load `this.modelClass` directly onto the stack via `mv.visitLdcInsn(Type.getObjectType(Type.getInternalName(this.modelClass)))` (as already done in `getModelClass()` at line 434) instead of invoking `Object.getClass()` and `Class.getSuperclass()`.

#### 2. [High] DetachedPermazenTransaction.reset() leaves stale cached simple field values on existing PermazenObjects

- **Severity:** High
- **Category:** State Corruption / Caching Bug
- **Location:** [`DetachedPermazenTransaction.java:88-91`](permazen-main/src/main/java/io/permazen/DetachedPermazenTransaction.java#L88-L91) (`permazen-main/src/main/java/io/permazen/DetachedPermazenTransaction.java`)
- **Description:** Generated model classes cache simple field values in instance fields (`$cached_*` / `$cacheflags*`), which must be cleared via `PermazenObject.resetCachedFieldValues()` whenever the underlying object is deleted or overwritten out-of-band. `DetachedPermazenTransaction.reset()` calls `((DetachedTransaction)this.tx).reset()`, which wipes all object data directly in the underlying `KVStore` via `Layout.deleteObjectData(this.kvt)`, without resetting cached field values on live `PermazenObject` instances held in `PermazenTransaction.pobjectCache`. After `reset()`, calling simple field getters on any previously accessed `PermazenObject` (or an instance re-fetched via `dtx.get(id)`) silently returns stale pre-reset cached values instead of throwing `DeletedObjectException`, and recreating the object via `recreate()` continues returning those stale pre-reset values instead of default field values.
- **Suggested Fix:** Add a method on `PermazenObjectCache` to iterate over all live weak references in its cache (under `synchronized (this.cache)`) and call `resetCachedFieldValues()` on each, and invoke it from `DetachedPermazenTransaction.reset()`.

#### 3. [High] ImportContext.importPlain() throws IllegalArgumentException instead of returning null when objectIdMapper returns null

- **Severity:** High
- **Category:** Null Handling / API Contract Violation
- **Location:** [`ImportContext.java:131-144`](permazen-main/src/main/java/io/permazen/ImportContext.java#L131-L144) (`permazen-main/src/main/java/io/permazen/ImportContext.java`)
- **Description:** `ImportContext.importPlain(Object)` documents `@return imported object, or null if the objectIdMapper returned null for obj`. When `objectIdMapper.apply(obj)` returns `null`, `doImportPlain(obj)` records the null mapping and returns `null`, but line 143 unconditionally invokes `return this.ptx.get(id)`. `PermazenTransaction.get(ObjId)` delegates to `PermazenObjectCache.get(ObjId)`, which rejects `null` with `IllegalArgumentException("null id")` instead of returning `null`.
- **Suggested Fix:** Change line 143 to `return id != null ? this.ptx.get(id) : null;`.

#### 4. [High] @OnChange methods with raw FieldChange parameter types are silently never invoked

- **Severity:** High
- **Category:** Reflection / Generics Bug
- **Location:** [`OnChangeScanner.java:109-116, 460-462`](permazen-main/src/main/java/io/permazen/OnChangeScanner.java#L109-L116) (`permazen-main/src/main/java/io/permazen/OnChangeScanner.java`)
- **Description:** When an @OnChange method declares a raw parameter type (e.g., `FieldChange change`, `SimpleFieldChange change`), method.getGenericParameterTypes()[0] is a Class<?> rather than a ParameterizedType, so line 116 sets `this.genericTypes = new Class<?>[] { genericParameterType.getRawType() }` (e.g., `{ FieldChange.class }`). At runtime, checkTypes() (line 460-462) tests `this.genericTypes[0].isInstance(pobj)` where pobj is the changed PermazenObject, not the FieldChange. Because a PermazenObject is never an instance of FieldChange (or its subclasses), checkTypes() always returns null and the @OnChange method is silently never invoked.
- **Suggested Fix:** When firstParameterType is not a ParameterizedType, set `this.genericTypes = new Class<?>[] { Object.class }` (or resolve the FieldChange type arguments via TypeToken.getSupertype(FieldChange.class) for custom FieldChange subclasses).

#### 5. [High] Static @OnChange methods are erroneously scoped to method.getDeclaringClass() instead of all model types

- **Severity:** High
- **Category:** Logic Bug
- **Location:** [`OnChangeScanner.java:88-100`](permazen-main/src/main/java/io/permazen/OnChangeScanner.java#L88-L100) (`permazen-main/src/main/java/io/permazen/OnChangeScanner.java`)
- **Description:** Per @OnChange documentation (including the HouseStats and User Javadoc examples), static @OnChange methods have an empty path and monitor changes across all matching objects in the database. However, line 97 unconditionally parses `this.path = pdb.parseReferencePath(method.getDeclaringClass(), annotation.path())`, restricting targetTypes and pathKeyRanges to method.getDeclaringClass(). Any static @OnChange method on class A monitoring fields of another class B fails at startup with IllegalArgumentException ("field not found in A"), and a static wildcard @OnChange(FieldChange<Object>) on A silently misses all changes on non-A objects.
- **Suggested Fix:** When the @OnChange method is static, parse the empty ReferencePath starting from Object.class (or all model classes in pdb) instead of method.getDeclaringClass().

#### 6. [High] Non-static 1-parameter @OnCreate methods register listeners on unrelated types and fail with IllegalArgumentException at runtime

- **Severity:** High
- **Category:** Reflection / Logic Bug
- **Location:** [`OnCreateScanner.java:70-85`](permazen-main/src/main/java/io/permazen/OnCreateScanner.java#L70-L85) (`permazen-main/src/main/java/io/permazen/OnCreateScanner.java`)
- **Description:** For non-static 1-parameter @OnCreate methods, CreateMethodInfo sets invokeStyle to `Util.invoke(method, created, created)` (using `created` as the receiver `this`), but line 80 sets `this.pclasses = pdb.getPermazenClasses(acceptedRawType)` without restricting to subtypes of method.getDeclaringClass(). If class Foo declares `@OnCreate private void onCreate(Object obj)` or `@OnCreate private void onCreate(Bar bar)`, listeners are registered on unrelated model classes (e.g., Bar); creating a Bar then calls `Util.invoke(Foo.onCreate, bar, bar)` and throws IllegalArgumentException ("object is not an instance of declaring class").
- **Suggested Fix:** When !staticMethod, filter this.pclasses to those where `method.getDeclaringClass().isAssignableFrom(pclass.type)` (and throw IllegalArgumentException if none match).

#### 7. [High] Static @OnDelete methods are erroneously scoped to method.getDeclaringClass() instead of all model types

- **Severity:** High
- **Category:** Logic Bug
- **Location:** [`OnDeleteScanner.java:102-108`](permazen-main/src/main/java/io/permazen/OnDeleteScanner.java#L102-L108) (`permazen-main/src/main/java/io/permazen/OnDeleteScanner.java`)
- **Description:** Per @OnDelete documentation (including the Account and HouseStats Javadoc examples), static @OnDelete methods have an empty path and monitor deletions of every object compatible with the method parameter. However, line 104 unconditionally parses `this.path = pdb.parseReferencePath(method.getDeclaringClass(), annotation.path())`, restricting targetTypes and pathKeyRanges to method.getDeclaringClass(). A static @OnDelete method on class A accepting class B throws IllegalArgumentException ("no target object types matching") at startup, and a static @OnDelete(Object) method on A only fires for A deletions, ignoring all other model types.
- **Suggested Fix:** When staticMethod is true, parse the ReferencePath starting from Object.class (or this.acceptedRawType) instead of method.getDeclaringClass().

#### 8. [High] Duplicate inherited fields leave superseded PermazenField (storageId == 0) in uniqueConstraintFields and upgradeConversionFields

- **Severity:** High
- **Category:** Logic Bug
- **Location:** [`PermazenClass.java:234-238, 256-264, 541-563`](permazen-main/src/main/java/io/permazen/PermazenClass.java#L234-L238) (`permazen-main/src/main/java/io/permazen/PermazenClass.java`)
- **Description:** When a model class inherits the same @PermazenField from two mutually unassignable superinterfaces, PermazenClass.addField() allows it if other.isSameAs(pfield) and replaces `other` with `pfield` in fieldsByName and simpleFieldsByName. However, createFields() already appended `other` to uniqueConstraintFields (line 260) and/or upgradeConversionFields (lines 235, 264) on the first iteration, and appends `pfield` on the second. Because Permazen.doInitialize() only visits and replaces schema items reachable via fieldsByName, `other.storageId` remains 0 (when auto-assigned) and `other.schemaItem` remains null. At validation time, PermazenTransaction.doValidate() iterates uniqueConstraintFields and calls this.tx.querySimpleIndex(pfield.storageId) with storageId 0 on `other`, crashing; upgradeConversionFields also processes the field twice during schema migration.
- **Suggested Fix:** Either return a boolean from addField() indicating whether a previous identical field was replaced (removing `other` or skipping re-addition), or populate uniqueConstraintFields and upgradeConversionFields by iterating fieldsByName.values() after all fields are scanned.

#### 9. [High] Generated simple-field setter corrupts cached field value when synchronous @OnChange listener mutates the field or deletes the object

- **Severity:** High
- **Category:** Bytecode Generation / Caching Bug
- **Location:** [`PermazenSimpleField.java:372-397`](permazen-main/src/main/java/io/permazen/PermazenSimpleField.java#L372-L397) (`permazen-main/src/main/java/io/permazen/PermazenSimpleField.java`)
- **Description:** The generated setter bytecode invalidates the field's cached flag (line 373), pushes `this` and the setter argument onto the operand stack, invokes Transaction.writeSimpleField() (line 390), and then unconditionally writes that original argument into the cached field and sets the cached flag to true (lines 393-396). If a synchronous @OnChange listener invoked during writeSimpleField() modifies the same field (e.g., normalizing the value via this.setX(...)) or deletes the object (calling resetCachedFieldValues()), the outer setter overwrites the cache with the stale pre-callback value and marks it valid. Subsequent getter calls then return the stale value (or succeed on a deleted object instead of throwing DeletedObjectException).
- **Suggested Fix:** Do not unconditionally populate the cache from the pre-write stack operand after writeSimpleField(); either leave the cache invalidated when listeners may have fired (or re-verify/track modification epoch) so the next getter reads the authoritative post-callback value from the transaction.

#### 10. [High] doValidate() exits early instead of continuing on UntypedPermazenObject, skipping remaining validation queue

- **Severity:** High
- **Category:** Logic Bug
- **Location:** [`PermazenTransaction.java:1835-1838`](permazen-main/src/main/java/io/permazen/PermazenTransaction.java#L1835-L1838) (`permazen-main/src/main/java/io/permazen/PermazenTransaction.java`)
- **Description:** In doValidate(), inside the while (true) loop draining validationQueue, when pclass == null (an UntypedPermazenObject whose type does not exist in the current schema), line 1838 executes `return;` instead of `continue;`. If an UntypedPermazenObject is enqueued (e.g., via pobj.revalidate() or ptx.revalidate(id)), doValidate() exits prematurely and silently skips validation of all remaining objects in validationQueue, allowing commit() to persist invalid data.
- **Suggested Fix:** Change `return;` at line 1838 to `continue;`.

#### 11. [High] Cached pdb.listenerSets permanently fails with IllegalArgumentException when SchemaBundle differs or changes

- **Severity:** High
- **Category:** Transaction / Schema Compatibility Bug
- **Location:** [`PermazenTransaction.java:272-280`](permazen-main/src/main/java/io/permazen/PermazenTransaction.java#L272-L280) (`permazen-main/src/main/java/io/permazen/PermazenTransaction.java`)
- **Description:** The PermazenTransaction constructor caches a single Transaction.ListenerSet per (automaticValidation, isDetached) slot in pdb.listenerSets[listenerSetIndex] without checking SchemaBundle compatibility. Transaction.setListeners() throws IllegalArgumentException ("listener set was created from a transaction having an incompatible schema") whenever fieldMonitors or deleteMonitors are present and !listeners.schemaBundle.matches(this.schemaBundle). If a detached transaction is created from a multi-schema transaction (via ptx.getDetachedTransaction(), bundle {V1, V2}) and another is later created via pdb.createDetachedTransaction(ValidationMode.MANUAL) (fresh MemoryKVStore, bundle {V2}), or if the database's SchemaBundle changes at runtime (unused schema removal or new schema registration), PermazenTransaction construction throws IllegalArgumentException and stays permanently broken for the lifetime of the Permazen instance.
- **Suggested Fix:** Verify compatibility with tx.getSchemaBundle() (or key cached ListenerSets by SchemaBundle / catch IllegalArgumentException and re-register and update the cached ListenerSet under proper synchronization).

#### 12. [High] SchemaUtilityImpl.verifySchemas() removes current schema before checking conflicts, making conflict verification a no-op

- **Severity:** High
- **Category:** Logic Bug
- **Location:** [`SchemaUtilityImpl.java:216-225`](permazen-main/src/main/java/io/permazen/SchemaUtilityImpl.java#L216-L225) (`permazen-main/src/main/java/io/permazen/SchemaUtilityImpl.java`)
- **Description:** In configure(), this.pdb.initialize() registers this.schema in an empty MemoryKVDatabase containing zero objects. In verifySchemas(), each otherSchema is checked via `TransactionConfig.builder().schemaModel(otherSchema).build().newTransaction(this.pdb.getDatabase()).rollback()`. Because TransactionConfig.Builder defaults schemaRemoval to SchemaRemoval.CONFIG_CHANGE, Database.validateSchemas() runs removeUnusedSchemas() before adding otherSchema, which removes the unused this.schema (zero objects exist). Consequently, otherSchema is added to an empty SchemaBundle and is never checked for conflicts with this.schema, so verifySchemas() silently returns true even for conflicting schemas.
- **Suggested Fix:** Explicitly configure `.schemaRemoval(TransactionConfig.SchemaRemoval.NEVER)` on the TransactionConfig.Builder in verifySchemas().

#### 13. [High] Util.hasValidationAnnotation() returns early on first non-matching @Constraint group, missing subsequent default-group constraints

- **Severity:** High
- **Category:** Logic Bug
- **Location:** [`Util.java:236-257`](permazen-main/src/main/java/io/permazen/Util.java#L236-L257) (`permazen-main/src/main/java/io/permazen/Util.java`)
- **Description:** In hasValidationAnnotation(AnnotatedElement, Class<?>[]), line 254 executes `return validationGroups == null || Util.isAnyGroupBeingValidated(groups, validationGroups);` inside the loop over obj.getAnnotations(). If the first @Constraint annotation encountered has explicit non-Default groups (e.g., @Size(groups = CustomGroup.class)), the method immediately returns false without checking subsequent annotations on the same element (such as @NotNull in the Default group). As a result, requiresDefaultValidation() returns false and default-group constraints are silently skipped in ValidationMode.AUTOMATIC.
- **Suggested Fix:** Replace `return validationGroups == null || Util.isAnyGroupBeingValidated(groups, validationGroups);` with `if (validationGroups == null || Util.isAnyGroupBeingValidated(groups, validationGroups)) return true;`.

#### 14. [Medium] maven-shade-plugin *:* filter strips META-INF/MANIFEST.MF (including Automatic-Module-Name: io.permazen) from permazen-main JAR

- **Severity:** Medium
- **Category:** Build/POM Issue
- **Location:** [`pom.xml:150-161`](permazen-main/pom.xml#L150-L161) (`permazen-main/pom.xml`)
- **Description:** Root pom.xml configures maven-jar-plugin (lines 348-360) to add Automatic-Module-Name: ${automatic.module.name} (io.permazen, defined at permazen-main/pom.xml:23) and default Implementation-* entries to META-INF/MANIFEST.MF. However, permazen-main/pom.xml runs maven-shade-plugin during package (to shade org.ow2.asm:asm) with <filter><artifact>*:*</artifact><excludes>...<exclude>META-INF/MANIFEST.MF</exclude>...</excludes></filter> and no ManifestResourceTransformer. Because <artifact>*:*</artifact> matches the project's own artifact (io.permazen:permazen-main) as well as org.ow2.asm:asm, DefaultShader strips META-INF/MANIFEST.MF from both JARs and produces a shaded permazen-main JAR with no META-INF/MANIFEST.MF at all. JPMS consumers declaring 'requires io.permazen;' fail to resolve the module (the JVM falls back to deriving permazen.main from the JAR filename), and Package.getImplementationVersion() returns null.
- **Suggested Fix:** Change <artifact>*:*</artifact> to <artifact>org.ow2.asm:asm</artifact> in permazen-main/pom.xml's maven-shade-plugin filter so only ASM's module-info.class, META-INF/MANIFEST.MF, and signature files are excluded while preserving permazen-main's own manifest.

#### 15. [Medium] AbstractPermazenFieldScanner.hasPermazenTransientAnnotation() ignores @PermazenTransient on overriding subclass methods

- **Severity:** Medium
- **Category:** Reflection / Annotation Scanning Bug
- **Location:** [`AbstractPermazenFieldScanner.java:110-124`](permazen-main/src/main/java/io/permazen/AbstractPermazenFieldScanner.java#L110-L124) (`permazen-main/src/main/java/io/permazen/AbstractPermazenFieldScanner.java`)
- **Description:** `AbstractPermazenFieldScanner.hasPermazenTransientAnnotation(Method)` only inspects `TypeToken.of(method.getDeclaringClass()).getTypes()` (supertypes of the method's declaring class), unlike `isOverriddenByConcreteMethod()` immediately above it (line 94), which inspects `TypeToken.of(this.pclass.type).getTypes()`. When a `@PermazenType(autogenNonAbstract = true)` subclass overrides a concrete superclass (or default interface) getter and annotates the override with `@PermazenTransient`, `MethodAnnotationScanner` skips the subclass method, then visits the superclass method where `hasPermazenTransientAnnotation()` fails to see `@PermazenTransient` on the subclass override and auto-generates a persistent database field for the method anyway.
- **Suggested Fix:** Iterate over `TypeToken.of(this.pclass.type).getTypes()` in `hasPermazenTransientAnnotation()` (matching `isOverriddenByConcreteMethod()`) so `@PermazenTransient` on an overriding subclass method suppresses auto-generation of the overridden superclass/interface method as well.

#### 16. [Medium] AbstractPermazenFieldScanner.hasAnnotatedMethod() misses protected methods and meta-annotations, shadowing superclass field annotations

- **Severity:** Medium
- **Category:** Reflection / Annotation Scanning Bug
- **Location:** [`AbstractPermazenFieldScanner.java:49-66`](permazen-main/src/main/java/io/permazen/AbstractPermazenFieldScanner.java#L49-L66) (`permazen-main/src/main/java/io/permazen/AbstractPermazenFieldScanner.java`)
- **Description:** `AbstractPermazenFieldScanner.hasAnnotatedMethod()` checks `klass.getMethod(name, parameterTypes).isAnnotationPresent(this.annotationType)` to avoid shadowing an overridden annotated getter with `getDefaultAnnotation()`. This has two bugs: (1) `Class.getMethod()` only finds `public` methods, even though Permazen explicitly supports `protected` getters (line 77) and `hasAnnotatedOverriddenMethod()` already recursively traverses superclasses and interfaces; (2) `Method.isAnnotationPresent()` ignores Spring meta-annotations, unlike `Util.getAnnotation()` used by `AnnotationScanner.getAnnotation()`. When a subclass overrides a `protected` annotated getter or a meta-annotated getter without repeating the annotation (with `autogenFields = true`), `hasAnnotatedOverriddenMethod()` returns `false`, `getAnnotation()` returns `getDefaultAnnotation()`, and `MethodAnnotationScanner.findAnnotatedMethods()` discards the superclass's real annotation in favor of the subclass's default annotation — silently losing `indexed`, `unique`, `name`, `inverseDelete`, `encoding`, `storageId`, etc.
- **Suggested Fix:** Replace line 62 with `return Util.getAnnotation(klass.getDeclaredMethod(name, parameterTypes), this.annotationType) != null;`.

#### 17. [Medium] Unsynchronized concurrent ArrayList mutation and unsafe Constructor publication in ClassGenerator.getConstructor()/generateClass()

- **Severity:** Medium
- **Category:** Concurrency / Thread-Safety
- **Location:** [`ClassGenerator.java:247-284`](permazen-main/src/main/java/io/permazen/ClassGenerator.java#L247-L284) (`permazen-main/src/main/java/io/permazen/ClassGenerator.java`)
- **Description:** `ClassGenerator` is shared across all transactions of a `@ThreadSafe` `Permazen` instance, and `PermazenObjectCache.createPermazenObject()` invokes `classGenerator.getConstructor()` concurrently without holding any lock on `ClassGenerator`. During `Permazen.doInitialize()`, `generateClass()` is called directly (populating `this.simpleFieldNames`), but it never assigns `this.subclass` or `this.constructor`. Consequently, when multiple threads concurrently instantiate objects of that model class for the first time, they both see `this.constructor == null` and `this.subclass == null` and invoke `this.generateClass()` concurrently, performing unsynchronized `ArrayList.add()` mutations on `this.simpleFieldNames` (risking `ArrayIndexOutOfBoundsException` or list corruption, and even single-threaded duplicating all entries in `simpleFieldNames`). In addition, `getConstructor()` assigns `this.constructor = this.subclass.getConstructor(...)` (line 252) before calling `this.constructor.setAccessible(true)` (line 256) on a non-volatile field, allowing another thread to observe and use `this.constructor` before `setAccessible(true)` completes.
- **Suggested Fix:** Synchronize `getConstructor()` and `generateClass()` (or initialize `this.subclass` and `this.constructor` under `synchronized (this)`), ensure `this.simpleFieldNames` is populated only once when `this.subclass == null`, and invoke `setAccessible(true)` on a local `Constructor` variable before publishing it to a `volatile` `this.constructor` field.

#### 18. [Medium] IndexQuery map value query throws NPE/CCE for non-map fields and silently skips validation when keyType is null

- **Severity:** Medium
- **Category:** Null Handling / API Contract Violation
- **Location:** [`IndexQuery.java:117-122, 135-136, 389-398, 443-449`](permazen-main/src/main/java/io/permazen/IndexQuery.java#L117-L122) (`permazen-main/src/main/java/io/permazen/IndexQuery.java`)
- **Description:** `PermazenTransaction.queryMapValueIndex(targetType, fieldName, valueType, keyType)` builds the `IndexQuery` via `pdb.getIndexQuery(new IndexQuery.Key(fieldName, false, targetType, valueType, keyType))` before checking whether the resolved field is a map value sub-field. Inside `IndexQuery`'s 5-argument constructor (lines 117-122), when `keyType != null`, line 118 unconditionally casts `(PermazenMapField)pfield.getParentField()` and line 119 calls `parent.getKeyField()`. Passing a non-sub-field simple field throws `NullPointerException` at line 119, and passing a list/set element sub-field throws `ClassCastException` at line 118, instead of the documented `IllegalArgumentException`. Conversely, passing `keyType == null` to `queryMapValueIndex()` bypasses the `if (keyType != null)` block completely, silently skipping key-type validation and reference-type filtering instead of throwing `IllegalArgumentException`. In addition, the composite index constructor (lines 135-136) does not check elements of `valueTypes` for `null` (causing NPE at line 310), and `IndexQuery.Key.hashCode()` (lines 443-449) dereferences `name` and `targetType` before `IndexQuery`'s `Preconditions` checks execute.
- **Suggested Fix:** Validate in `IndexQuery` that map value queries resolve to a `PermazenMapField`'s `valueField` (throwing `IllegalArgumentException`), explicitly reject `null` `keyType` for map value queries (e.g., via a separate flag or factory rather than overloading `null` to mean non-map query), check each `valueTypes[i] != null` in the composite constructor, and validate `name != null` and `targetType != null` with `Preconditions.checkArgument` in `IndexQuery.Key`.

#### 19. [Medium] IndexQuery.getTypeTokens() mixes field types from unrelated classes that do not have the queried index

- **Severity:** Medium
- **Category:** Logic Bug
- **Location:** [`IndexQuery.java:120-121, 143-176, 193-214`](permazen-main/src/main/java/io/permazen/IndexQuery.java#L120-L121) (`permazen-main/src/main/java/io/permazen/IndexQuery.java`)
- **Description:** For map value index queries (lines 120-121) and composite index queries (lines 172-176), `IndexQuery` validates expected key/value types by calling `this.getTypeTokens(pdb, this.targetType, fieldName)` (lines 193-214), which collects `field.typeToken` across *all* `PermazenClass`es assignable to `targetType` that have a field of that name — even classes that do not define the queried composite index or do not have the map value field indexed. If `ClassA` defines `@PermazenCompositeIndex(name = "idx", fields = { "a", "b" })` where `a` is `String`, and an unrelated `ClassB` (without `"idx"`) defines `int a` or `Integer a`, querying `queryCompositeIndex(Object.class, "idx", String.class, ...)` computes `TypeTokens.findLowestCommonAncestors({ String, int })` (empty set) or `{ String, Integer }` (`{ Serializable, Comparable }`), causing `ValueCheck` to reject the valid `String.class` query with `IllegalArgumentException`. The same false rejection occurs in `queryMapValueIndex()` when another subtype of `targetType` has an unindexed map of the same name with a different key type.
- **Suggested Fix:** Derive expected key types in map value queries solely from the matched indexed `pfields` (`pfields.stream().map(pf -> ((PermazenMapField)pf.getParentField()).keyField.getTypeToken())`), and for composite index queries collect all matched `PermazenCompositeIndex` instances and derive expected types for position `i` solely from those matched indexes.

#### 20. [Medium] OnSchemaChangeScanner accepts 0-parameter @OnSchemaChange methods that crash at runtime during migration

- **Severity:** Medium
- **Category:** Logic / Validation Bug
- **Location:** [`OnSchemaChangeScanner.java:38-42, 69-81`](permazen-main/src/main/java/io/permazen/OnSchemaChangeScanner.java#L38-L42) (`permazen-main/src/main/java/io/permazen/OnSchemaChangeScanner.java`)
- **Description:** @OnSchemaChange requires 1 to 3 parameters, but OnSchemaChangeScanner.includeMethod() validates parameters against `paramTypes.subList(0, Math.min(method.getParameterTypes().length, 3))`. For a 0-parameter method, subList(0, 0) is empty so the method is accepted at startup. When a schema migration actually runs, SchemaChangeMethodInfo.invoke() switches on parameter count with only cases 1, 2, and 3 and throws `RuntimeException("internal error")`.
- **Suggested Fix:** Reject 0-parameter methods in includeMethod() (e.g., use `Math.max(1, Math.min(method.getParameterTypes().length, 3))`), or add `case 0: Util.invoke(method, pobj); break;` if 0-parameter methods are intended to be allowed.

#### 21. [Medium] PermazenMapField.exportPlain() returns HashMap for SortedMap/ConcurrentMap POJO properties, failing setter invocation

- **Severity:** Medium
- **Category:** Reflection / Type Bug
- **Location:** [`PermazenMapField.java:236-239`](permazen-main/src/main/java/io/permazen/PermazenMapField.java#L236-L239) (`permazen-main/src/main/java/io/permazen/PermazenMapField.java`)
- **Description:** In PermazenMapField.exportPlain(), lines 237-238 check `ConcurrentNavigableMap.class.isAssignableFrom(mapType)` and `NavigableMap.class.isAssignableFrom(mapType)`. When a POJO setter accepts SortedMap (an explicitly allowed @PermazenMapField type) or ConcurrentMap, both checks return false and a HashMap is instantiated, causing `objSetter.invoke(obj, objMap)` to fail with IllegalArgumentException ("argument type mismatch"), wrapped in RuntimeException.
- **Suggested Fix:** Check `ConcurrentMap.class.isAssignableFrom(mapType)` for ConcurrentSkipListMap/ConcurrentHashMap and `SortedMap.class.isAssignableFrom(mapType)` for TreeMap.

#### 22. [Medium] PermazenObjectCache.get() swallows thread interruption on cache-hit wakeup and exception paths

- **Severity:** Medium
- **Category:** Concurrency Bug
- **Location:** [`PermazenObjectCache.java:89-160`](permazen-main/src/main/java/io/permazen/PermazenObjectCache.java#L89-L160) (`permazen-main/src/main/java/io/permazen/PermazenObjectCache.java`)
- **Description:** In PermazenObjectCache.get(ObjId id), when a thread waiting on this.cache.wait() for another thread to finish constructing an object is interrupted, it sets `interrupted = true` (line 125). However, `if (interrupted) Thread.currentThread().interrupt();` is at lines 157-158 outside the synchronized loop and outside a finally block. Once the other thread populates the cache and notifies, the waiting thread hits `if (pobj != null) return pobj;` at line 105 and returns without restoring its interrupt status. The interrupt flag is likewise lost if createPermazenObject() throws an exception.
- **Suggested Fix:** Wrap the method body after initializing `boolean interrupted = false;` in a try/finally block that executes `if (interrupted) Thread.currentThread().interrupt();` on all exit paths.

#### 23. [Medium] PermazenSetField.createPojoCollection() returns HashSet for SortedSet POJO properties, failing exportPlain()

- **Severity:** Medium
- **Category:** Reflection / Type Bug
- **Location:** [`PermazenSetField.java:112-115`](permazen-main/src/main/java/io/permazen/PermazenSetField.java#L112-L115) (`permazen-main/src/main/java/io/permazen/PermazenSetField.java`)
- **Description:** In PermazenSetField.createPojoCollection(Class<?> collectionType), `NavigableSet.class.isAssignableFrom(collectionType)` is false when collectionType is SortedSet (an explicitly allowed @PermazenSetField type), so it returns a HashSet instead of a TreeSet. Invoking the POJO setter expecting SortedSet in PermazenCollectionField.exportPlain() then fails with IllegalArgumentException ("argument type mismatch"), wrapped in RuntimeException.
- **Suggested Fix:** Check `SortedSet.class.isAssignableFrom(collectionType)` (instead of NavigableSet) to instantiate a TreeSet when a SortedSet or NavigableSet is required.

#### 24. [Medium] PermazenTransaction field access methods with migrateSchema=false throw UnknownTypeException on UntypedPermazenObject

- **Severity:** Medium
- **Category:** API Contract / Schema Migration Bug
- **Location:** [`PermazenTransaction.java:1208-1212, 1237-1244, 1264-1353`](permazen-main/src/main/java/io/permazen/PermazenTransaction.java#L1208-L1212) (`permazen-main/src/main/java/io/permazen/PermazenTransaction.java`)
- **Description:** UntypedPermazenObject's Javadoc states that untyped objects are accessible via PermazenTransaction's field access methods with migrateSchema = false (e.g., `ptx.readSimpleField(acct.getObjId(), "accountId", false)`), and those methods document `@throws TypeNotInSchemaException if migrateSchema is true ...`. However, readSimpleField(), writeSimpleField(), readCounterField(), readSetField(), readListField(), and readMapField() all unconditionally call `this.pdb.getField(id, fieldName, ...)`, which only searches pdb.typeFieldMap (current schema) and immediately throws UnknownTypeException for any UntypedPermazenObject (or UnknownFieldException for fields removed in the current schema).
- **Suggested Fix:** When migrateSchema is false and the object's type/field is not in the current Permazen schema, fall back to reading via this.tx and converting values using OldSchemaValueConverterBuilder (or document that core Transaction methods must be used directly).

#### 25. [Medium] PermazenTransaction.writeSimpleField() does not invalidate cached field values on PermazenObject

- **Severity:** Medium
- **Category:** Caching / Consistency Bug
- **Location:** [`PermazenTransaction.java:1237-1244`](permazen-main/src/main/java/io/permazen/PermazenTransaction.java#L1237-L1244) (`permazen-main/src/main/java/io/permazen/PermazenTransaction.java`)
- **Description:** PermazenTransaction.writeSimpleField(PermazenObject pobj, String fieldName, Object value, boolean migrateSchema) (also called by PermazenSimpleField.setValue()) writes the new value to this.tx.writeSimpleField(...) without calling pobj.resetCachedFieldValues(). Because generated simple field getters cache values in instance fields guarded by $cacheflags bits, if the field was previously read via the generated getter on pobj in the same transaction, subsequent getter calls (including inside synchronous @OnChange callbacks) return the stale cached value instead of the newly written value.
- **Suggested Fix:** Invoke pobj.resetCachedFieldValues() before calling this.tx.writeSimpleField(...) in PermazenTransaction.writeSimpleField() (clearing cached values prior to synchronous @OnChange listeners, matching generated setter behavior).

#### 26. [Medium] PermazenTransaction.commit() leaves commitInvoked permanently true if validate() throws a non-ValidationException

- **Severity:** Medium
- **Category:** Transaction Lifecycle Bug
- **Location:** [`PermazenTransaction.java:1666-1687`](permazen-main/src/main/java/io/permazen/PermazenTransaction.java#L1666-L1687) (`permazen-main/src/main/java/io/permazen/PermazenTransaction.java`)
- **Description:** PermazenTransaction.commit() sets `this.commitInvoked = true` (line 1674) and never resets it in a finally block. If this.validate() throws any non-ValidationException RuntimeException (for example, an application exception from an @OnValidate method or a JSR 303 ValidationException), the transaction is neither rolled back nor closed, yet commitInvoked remains permanently true so any subsequent commit() attempt fails with `IllegalStateException("commit() invoked re-entrantly")`.
- **Suggested Fix:** Reset `this.commitInvoked = false` in a finally block around validation/commit (or roll back the transaction on any failure during commit()).

#### 27. [Medium] findUniqueConflictors() leaks CloseableIterator on early break and throws NPE if index lookup returns null

- **Severity:** Medium
- **Category:** Resource Leak / Null Handling
- **Location:** [`PermazenTransaction.java:1996-2006`](permazen-main/src/main/java/io/permazen/PermazenTransaction.java#L1996-L2006) (`permazen-main/src/main/java/io/permazen/PermazenTransaction.java`)
- **Description:** findUniqueConflictors(ObjId id, NavigableSet<ObjId> ids) iterates `ids` (an IndexSet extending AbstractKVNavigableSet whose iterator() returns a CloseableIterator backed by AbstractKVIterator) using an enhanced for-loop and breaks early once MAX_UNIQUE_CONFLICTORS (5) entries are found without closing the iterator, leaking KVStore range iterator resources. Additionally, if `ids` is null (possible when index.asMap().get(value) returns null, e.g., validating an unmigrated object whose field was not indexed in its old schema, since doValidate() reads with migrateSchema = false), the for-each loop throws NullPointerException.
- **Suggested Fix:** Return an empty list if ids == null, and iterate using `try (CloseableIterator<ObjId> i = CloseableIterator.wrap(ids.iterator()))`.

#### 28. [Medium] doOnSchemaChange() fails to throw UpgradeConversionException under REQUIRE for complex-to-simple and null-numeric-to-counter migrations

- **Severity:** Medium
- **Category:** Schema Migration Bug
- **Location:** [`PermazenTransaction.java:2100-2136`](permazen-main/src/main/java/io/permazen/PermazenTransaction.java#L2100-L2136) (`permazen-main/src/main/java/io/permazen/PermazenTransaction.java`)
- **Description:** In doOnSchemaChange(), automatic upgrade conversion does not honor UpgradeConversionPolicy.REQUIRE in two cases: (1) For a PermazenSimpleField, when the old field with the same name is a complex field (SetField/ListField/MapField), lines 2135-2136 silently `continue` without checking `pfield.upgradeConversion.isRequireConversion()` and throwing UpgradeConversionException (unlike PermazenCounterField at lines 2112-2117). (2) For a PermazenCounterField migrating from a nullable numeric simple field (e.g., Integer) whose old value is null, lines 2104-2107 silently `continue` (leaving the counter at 0) instead of throwing UpgradeConversionException under REQUIRE, even though line 2116 explicitly formats `"null "` for this error case.
- **Suggested Fix:** Throw UpgradeConversionException when `upgradeConversion.isRequireConversion()` is true for both complex-to-simple conversions and null-numeric-to-counter conversions (move `continue;` inside `if (value != null)` at lines 2105-2107).

#### 29. [Medium] DefaultValidationListener.revalidateIfNeeded() throws uncaught UnknownTypeException/UnknownFieldException on core-API writes to untyped/unmigrated objects

- **Severity:** Medium
- **Category:** Exception Handling Bug
- **Location:** [`PermazenTransaction.java:317-321, 2367-2373`](permazen-main/src/main/java/io/permazen/PermazenTransaction.java#L317-L321) (`permazen-main/src/main/java/io/permazen/PermazenTransaction.java`)
- **Description:** DefaultValidationListener is registered with pathKeyRanges == null on every storage ID in pdb.fieldsRequiringDefaultValidation (lines 319-320). In revalidateIfNeeded() (line 2370), it calls `ptx.pdb.getField(id, field.getName(), PermazenField.class)` with no try/catch. If a field sharing that storage ID is modified via the core API on an UntypedPermazenObject (whose type is not in the current schema) or an unmigrated object whose old field was removed/renamed, pdb.getField() throws an uncaught UnknownTypeException or UnknownFieldException, aborting the core-API mutation.
- **Suggested Fix:** Catch UnknownTypeException and UnknownFieldException in revalidateIfNeeded() and return cleanly when the modified object/field is not in the current Permazen schema.

#### 30. [Medium] ReferencePath drops UntypedPermazenObject targets on forward PermazenObject/Object refs and NPEs in getPathKeyRanges() on partial null sets

- **Severity:** Medium
- **Category:** Logic / Null Handling Bug
- **Location:** [`ReferencePath.java:379-380, 572-580, 898-900`](permazen-main/src/main/java/io/permazen/ReferencePath.java#L379-L380) (`permazen-main/src/main/java/io/permazen/ReferencePath.java`)
- **Description:** First, ReferencePath.Cursor.FieldResolution(Permazen, PermazenReferenceField) computes target types using only `pdb.getPermazenClasses(field.typeToken.getRawType())` and never adds `null` when `field.typeToken.getRawType().isAssignableFrom(UntypedPermazenObject.class)` (unlike Permazen.parseReferencePath(Class, String)). As a result, following a forward reference field of type PermazenObject or Object builds a KeyRanges filter restricted to known model classes and silently drops UntypedPermazenObject targets. Second, in getPathKeyRanges() (lines 573-579), if a step's type set contains `null` along with a proper subset of pdb.pclasses (e.g., Permazen.parseReferencePath(PermazenObject.class, "") when any @PermazenType class does not explicitly implement PermazenObject, or a caller-supplied Set containing null), `pclasses.size() > numPClasses` is false and `pclass.storageId` throws NullPointerException (or AssertionError at line 380 when assertions are enabled).
- **Suggested Fix:** Add `null` to FieldResolution's types (and include all model classes when rawType.isAssignableFrom(PermazenObject.class)) when `field.typeToken.getRawType().isAssignableFrom(UntypedPermazenObject.class)`, and handle `pclasses.contains(null)` in getPathKeyRanges() by inverting the KeyRanges of excluded model classes instead of dereferencing null elements.

#### 31. [Medium] ReferencePath.equals() and hashCode() ignore starting types, equating distinct reference paths

- **Severity:** Medium
- **Category:** API Contract / Logic Bug
- **Location:** [`ReferencePath.java:542-559`](permazen-main/src/main/java/io/permazen/ReferencePath.java#L542-L559) (`permazen-main/src/main/java/io/permazen/ReferencePath.java`)
- **Description:** ReferencePath.equals() and hashCode() only compare `this.pdb` and `this.path`, assuming "the other fields are derived from the above". However, ReferencePath semantics (startingTypes, targetTypes, storageIds, currentTypesList, pathKeyRanges, singular) also depend on the starting types. Two ReferencePaths with the same path string (e.g., "" or "->parent") on the same Permazen instance but different starting types (e.g., Elephant vs Giraffe) have completely different target types and key ranges yet compare equal and share hash codes.
- **Suggested Fix:** Include `this.getStartingTypes()` (or `this.currentTypesList`) in both equals() and hashCode().

#### 32. [Medium] ReferencePathScanner throws MissingFormatArgumentException on conflicting annotations and fails to resolve generic supertype return types

- **Severity:** Medium
- **Category:** Reflection / Generics Bug
- **Location:** [`ReferencePathScanner.java:78-83, 103-104`](permazen-main/src/main/java/io/permazen/ReferencePathScanner.java#L78-L83) (`permazen-main/src/main/java/io/permazen/ReferencePathScanner.java`)
- **Description:** Two bugs in ReferencePathScanner.ReferencePathMethodInfo: (1) Lines 80-81 call `String.format("%smethod has conflicting annotations @%s and @%s", conflictClass.getSimpleName(), ReferencePath.class.getSimpleName())`, omitting the `errorPrefix` argument for the first `%s` and throwing MissingFormatArgumentException instead of IllegalArgumentException. (2) Line 103 uses `TypeToken.of(method.getGenericReturnType())` without resolving type variables against `modelType` (`TypeToken.of(modelType).resolveType(method.getGenericReturnType())`), causing valid @ReferencePath methods on generic supertypes returning Optional<T> or NavigableSet<T> to fail validation.
- **Suggested Fix:** Pass `errorPrefix` as the first argument to String.format() at line 80 (adding ": "), and resolve method.getGenericReturnType() using `TypeToken.of(modelType).resolveType(method.getGenericReturnType())` at line 103.

#### 33. [Medium] SimpleFieldChange.apply() and cross-transaction ObjectDelete.apply() leave stale cached simple field values on target PermazenObject

- **Severity:** Medium
- **Category:** State Corruption / Caching Bug
- **Location:** [`SimpleFieldChange.java:48-51`](permazen-main/src/main/java/io/permazen/change/SimpleFieldChange.java#L48-L51) (`permazen-main/src/main/java/io/permazen/change/SimpleFieldChange.java`)
- **Description:** `SimpleFieldChange.apply(PermazenTransaction jtx, PermazenObject jobj)` calls `jtx.writeSimpleField(jobj, this.getFieldName(), this.newValue, false)`, which writes directly to the core `Transaction` without invalidating cached simple field values on `jtx`'s cached `PermazenObject` for `jobj.getObjId()`. As a result, if a simple field value was previously read/cached on the target object in `jtx`, calling `change.apply(jtx, jobj)` (or `change.apply(jtx)`) leaves the generated getter returning the stale old value. Similarly, `ObjectDelete.apply(jtx, jobj)` calls `jtx.delete(jobj)`; when called cross-transaction via `Change.apply(otherTx)` where `jobj` belongs to the source transaction, `PermazenTransaction.delete(jobj)` calls `jobj.resetCachedFieldValues()` on the source transaction's object instead of `jtx`'s cached object, leaving `jtx`'s cached `PermazenObject` returning stale simple field values after deletion.
- **Suggested Fix:** In `SimpleFieldChange.apply()` and `ObjectDelete.apply()` (and/or in `PermazenTransaction.writeSimpleField()` and `PermazenTransaction.delete()`), invalidate cached field values on `jtx`'s own `PermazenObject` for `jobj.getObjId()` (e.g., via `this.pobjectCache.getIfExists(id)`).

#### 34. [Low] EnumConverter constructor throws IllegalArgumentException for empty Enum types

- **Severity:** Low
- **Category:** Edge Case / Bug
- **Location:** [`EnumConverter.java:32-37`](permazen-main/src/main/java/io/permazen/EnumConverter.java#L32-L37) (`permazen-main/src/main/java/io/permazen/EnumConverter.java`)
- **Description:** `EnumConverter`'s constructor creates its bidirectional map via `EnumHashBiMap.create(Maps.asMap(EnumSet.allOf(this.enumType), EnumValue::new))`. Guava's `EnumHashBiMap.create(Map)` calls `EnumBiMap.inferKeyType(Map)`, which throws `IllegalArgumentException` whenever the input map is empty (and not already an `EnumBiMap`/`EnumHashBiMap`). Although `EnumValueEncoding` and `EnumValueBaseEncoding` fully support empty Java enums (`enum Empty {}`, whose fields can hold `null`), `new EnumConverter<>(Empty.class)` crashes with `IllegalArgumentException`, preventing any Permazen model class from declaring fields of an empty enum type.
- **Suggested Fix:** Create the map with `EnumHashBiMap.create(this.enumType)` and then populate it via `this.valueMap.putAll(Maps.asMap(EnumSet.allOf(this.enumType), EnumValue::new))` (or a loop over `EnumSet.allOf(this.enumType)`).

#### 35. [Low] Permazen.getPermazenClass(String) throws NPE instead of documented IllegalArgumentException on null typeName

- **Severity:** Low
- **Category:** API Contract / Null Handling Bug
- **Location:** [`Permazen.java:809-815`](permazen-main/src/main/java/io/permazen/Permazen.java#L809-L815) (`permazen-main/src/main/java/io/permazen/Permazen.java`)
- **Description:** Permazen.getPermazenClass(String typeName) documents `@throws IllegalArgumentException if typeName is null`, but looks up typeName directly in `this.pclassesByName` (a TreeMap), which throws NullPointerException when typeName is null.
- **Suggested Fix:** Add `Preconditions.checkArgument(typeName != null, "null typeName");` before querying `this.pclassesByName`.

#### 36. [Low] SLF4J placeholder "{}" used inside String.format() in ReferencePath.resolveQualifiedStep()

- **Severity:** Low
- **Category:** Format String Bug
- **Location:** [`ReferencePath.java:850-851`](permazen-main/src/main/java/io/permazen/ReferencePath.java#L850-L851) (`permazen-main/src/main/java/io/permazen/ReferencePath.java`)
- **Description:** Line 851 uses SLF4J placeholder `{}` inside `String.format("%s: ambiguous type name \"{}\" matches both %s and %s", errorPrefix, typeName, modelType, javaType)`, causing `typeName` and `modelType` to be shifted into the wrong `%s` slots and `javaType` to be dropped from the error message.
- **Suggested Fix:** Replace `"{}"` with `"%s"`.

#### 37. [Low] ReferencePathCache uses caller's mutable Set directly as cache key

- **Severity:** Low
- **Category:** Caching Bug
- **Location:** [`ReferencePathCache.java:48-51, 63-67`](permazen-main/src/main/java/io/permazen/ReferencePathCache.java#L48-L51) (`permazen-main/src/main/java/io/permazen/ReferencePathCache.java`)
- **Description:** ReferencePathCache.get(Set<PermazenClass<?>> startTypes, String path) passes the caller's Set directly into `new Key(startTypes, path)` used as a LoadingCache key without making a defensive immutable copy. Because Permazen.parseReferencePath(Set<PermazenClass<?>>, String) is public API, mutating the passed Set after calling it corrupts the cache key's hashCode and equals behavior.
- **Suggested Fix:** Make an unmodifiable defensive copy of startTypes (handling null startTypes and possible null elements, e.g., `startTypes != null ? Collections.unmodifiableSet(new HashSet<>(startTypes)) : null`) in Key's constructor.

#### 38. [Low] SchemaUtilityImpl.generateSchema() throws NPE when target File has no parent directory

- **Severity:** Low
- **Category:** Null Handling Bug
- **Location:** [`SchemaUtilityImpl.java:150-151`](permazen-main/src/main/java/io/permazen/SchemaUtilityImpl.java#L150-L151) (`permazen-main/src/main/java/io/permazen/SchemaUtilityImpl.java`)
- **Description:** In SchemaUtilityImpl.generateSchema(File file), lines 150-151 call `final File dir = file.getParentFile(); if (!dir.exists())`. If `file` is a relative path without a parent directory (e.g., `new File("schema.xml")`), `file.getParentFile()` returns null and `dir.exists()` throws NullPointerException.
- **Suggested Fix:** Check `if (dir != null && !dir.exists())`.

#### 39. [Low] SimpleFieldChange.apply() and ObjectCreate.apply() throw NullPointerException instead of IllegalArgumentException when jobj is null

- **Severity:** Low
- **Category:** Null Handling / API Contract Violation
- **Location:** [`SimpleFieldChange.java:48-51`](permazen-main/src/main/java/io/permazen/change/SimpleFieldChange.java#L48-L51) (`permazen-main/src/main/java/io/permazen/change/SimpleFieldChange.java`)
- **Description:** `Change.apply(PermazenTransaction jtx, PermazenObject jobj)` documents `@throws IllegalArgumentException if jtx or jobj is null`, and all 11 collection change classes (`ListField*`, `MapField*`, `SetField*`) explicitly validate both arguments. `SimpleFieldChange.apply()` and `ObjectCreate.apply()` (at `io/permazen/change/ObjectCreate.java:43-46`) only check `jtx != null` and omit the `jobj != null` check, passing `null` into `jtx.writeSimpleField()` / `jtx.recreate()`, which dereferences `pobj.getPermazenTransaction()` in `PermazenTransaction.registerPermazenObject()` and throws `NullPointerException` instead of `IllegalArgumentException`.
- **Suggested Fix:** Add `Preconditions.checkArgument(jobj != null, "null jobj");` in both `SimpleFieldChange.apply()` and `ObjectCreate.apply()` (and in `PermazenTransaction.registerPermazenObject()`).

### permazen-maven-plugin

_4 finding(s): 3 Medium, 1 Info_

#### 1. [Medium] AbstractSchemaMojo destroys Maven classpath precedence by sorting URLs in a TreeSet

- **Severity:** Medium
- **Category:** Logic Bug / Classpath Ordering
- **Location:** [`AbstractSchemaMojo.java:112-137`](permazen-maven-plugin/src/main/java/io/permazen/maven/AbstractSchemaMojo.java#L112-L137) (`permazen-maven-plugin/src/main/java/io/permazen/maven/AbstractSchemaMojo.java`)
- **Description:** AbstractSchemaMojo.execute() stores classpath URLs in a TreeSet<URL> sorted lexicographically by URL.toString() (lines 112-137). This destroys Maven's classpath precedence order: for example, dependency JARs in ~/.m2/repository/... sort before project output directories in ~/workspace/.../target/classes/ (because '.' < 'w'), and Maven dependency mediation order is lost. As a result, dependency JARs can shadow classes or resources from the project's own target/classes directory.
- **Suggested Fix:** Use LinkedHashSet<URL> instead of TreeSet<URL> so that getClassOutputDirectory() stays first and Maven's compile/runtime classpath order is preserved while still deduplicating entries.

#### 2. [Medium] AbstractSchemaMojo auto-scanning fails on module-info.class, META-INF/versions classes, or missing output directory

- **Severity:** Medium
- **Category:** Logic Bug / Classpath Scanning
- **Location:** [`AbstractSchemaMojo.java:140-170`](permazen-maven-plugin/src/main/java/io/permazen/maven/AbstractSchemaMojo.java#L140-L170) (`permazen-maven-plugin/src/main/java/io/permazen/maven/AbstractSchemaMojo.java`)
- **Description:** When neither <classes> nor <packages> is configured, AbstractSchemaMojo.execute() walks getClassOutputDirectory() and unconditionally adds every *.class file to this.classes (lines 140-165), converting paths like module-info.class and multi-release META-INF/versions/<N>/.../*.class into class names ("module-info", "META-INF.versions.17...."). SchemaUtilityImpl.configure() then invokes Class.forName(name, false, tccl) on every entry, which fails with NoClassDefFoundError/ClassNotFoundException and aborts the build on any modular (JPMS) or multi-release project. Additionally, if getClassOutputDirectory() does not exist (e.g., a module with no compiled sources), Files.walkFileTree() throws NoSuchFileException instead of handling the missing directory gracefully.
- **Suggested Fix:** Check Files.isDirectory(dir) before walking getClassOutputDirectory(), and skip module-info.class as well as any files under META-INF/ (e.g., multi-release class files).

#### 3. [Medium] AbstractSchemaMojo leaks URLClassLoader and open JAR file handles

- **Severity:** Medium
- **Category:** Resource Leak / ClassLoader
- **Location:** [`AbstractSchemaMojo.java:177-199`](permazen-maven-plugin/src/main/java/io/permazen/maven/AbstractSchemaMojo.java#L177-L199) (`permazen-maven-plugin/src/main/java/io/permazen/maven/AbstractSchemaMojo.java`)
- **Description:** AbstractSchemaMojo.execute() creates a URLClassLoader via URLClassLoader.newInstance(...) (line 178) referencing the project's output directory and all compile/runtime dependency JARs, stores it in a ClassLoader variable, and never closes it in the finally block. In multi-module Maven builds or Maven daemons (mvnd), this leaks open JAR ZipFile descriptors across executions, and on Windows locks JAR files against modification or deletion in subsequent build phases.
- **Suggested Fix:** Use a try-with-resources block for URLClassLoader loader = URLClassLoader.newInstance(...) and restore Thread.currentThread().setContextClassLoader(parentLoader) in an inner finally block before closing loader.

#### 4. [Info] Conflicting legacy Maven 2 maven-project:2.2.1 dependency alongside maven-core:3.10.0

- **Severity:** Info
- **Category:** Build/POM Issue
- **Location:** [`pom.xml:33-50`](permazen-maven-plugin/pom.xml#L33-L50) (`permazen-maven-plugin/pom.xml`)
- **Description:** permazen-maven-plugin declares both org.apache.maven:maven-core:3.10.0 (lines 33-38) and legacy Maven 2 org.apache.maven:maven-project:2.2.1 (lines 39-50). Both artifacts define org.apache.maven.project.MavenProject (and related classes) with incompatible signatures (e.g., raw List vs generic List<String> on getCompileClasspathElements()). Compilation succeeds only because maven-core appears before maven-project on the classpath.
- **Suggested Fix:** Remove the obsolete org.apache.maven:maven-project:2.2.1 dependency; org.apache.maven.project.MavenProject is already provided by maven-core.

### permazen-spring

_9 finding(s): 3 High, 4 Medium, 2 Low_

#### 1. [High] PermazenObjectHttpMessageConverter.canRead() ignores target class and readInternal() omits type verification

- **Severity:** High
- **Category:** API Contract Violation / Logic Bug
- **Location:** [`PermazenObjectHttpMessageConverter.java:102-105, 120, 148-156`](permazen-spring/src/main/java/io/permazen/spring/PermazenObjectHttpMessageConverter.java#L102-L105) (`permazen-spring/src/main/java/io/permazen/spring/PermazenObjectHttpMessageConverter.java`)
- **Description:** PermazenObjectHttpMessageConverter.canRead(Class<?> clazz, MediaType mediaType) overrides AbstractHttpMessageConverter.canRead() to return super.canRead(mediaType), completely ignoring the clazz parameter. Because super.canRead(MediaType) returns true when mediaType is null or compatible with application/x-permazen-transaction, this converter falsely claims it can deserialize ANY Java type (including String, arbitrary DTOs, and DetachedPermazenTransaction, which uses the exact same MIME type). This breaks Spring converter selection and pollutes Accept headers in RestTemplate. Furthermore, readInternal() returns jobj (line 156) without checking type.isInstance(jobj), so an incoming payload whose root ObjId has a different model type (or any mismatched type) causes a ClassCastException in the caller instead of HttpMessageNotReadableException.
- **Suggested Fix:** In canRead(Class<?> clazz, MediaType mediaType), check that clazz is a valid PermazenObject target (e.g., PermazenObject.class.isAssignableFrom(clazz) or !this.pdb.getPermazenClasses(clazz).isEmpty()) in addition to super.canRead(mediaType). In readInternal(), verify type.isInstance(jobj) and throw HttpMessageNotReadableException if it does not match.

#### 2. [High] PROPAGATION_REQUIRES_NEW always fails with TransactionUsageException because doSuspend() does not clear TxWrapper

- **Severity:** High
- **Category:** Transaction / Spring Integration
- **Location:** [`PermazenTransactionManager.java:165-167, 260-276`](permazen-spring/src/main/java/io/permazen/spring/PermazenTransactionManager.java#L165-L167) (`permazen-spring/src/main/java/io/permazen/spring/PermazenTransactionManager.java`)
- **Description:** In Spring's AbstractPlatformTransactionManager.handleExistingTransaction(), PROPAGATION_REQUIRES_NEW calls doGetTransaction() -> suspend(txObj) (which calls doSuspend(txObj)) -> startTransaction(def, txObj, ...) -> doBegin(txObj, def), passing the SAME TxWrapper instance to both doSuspend() and doBegin(). However, doSuspend() only clears PermazenTransaction.setCurrent(null) and never clears ((TxWrapper)txObj).setPermazenTransaction(null). Consequently, doBegin() immediately sees tx.getPermazenTransaction() != null (line 166) and unconditionally throws TransactionUsageException("there is already a transaction associated with the current thread"), completely breaking PROPAGATION_REQUIRES_NEW inside any existing transaction.
- **Suggested Fix:** In doSuspend(Object txObj), clear the wrapper's transaction reference via ((TxWrapper)txObj).setPermazenTransaction(null) after extracting jtx.

#### 3. [High] registerAfterCompletionWithExistingTransaction() causes duplicate beforeCommit/beforeCompletion/afterCommit callbacks

- **Severity:** High
- **Category:** Transaction / Spring Integration
- **Location:** [`PermazenTransactionManager.java:427-438, 482-516`](permazen-spring/src/main/java/io/permazen/spring/PermazenTransactionManager.java#L427-L438) (`permazen-spring/src/main/java/io/permazen/spring/PermazenTransactionManager.java`)
- **Description:** AbstractPlatformTransactionManager invokes triggerBeforeCommit(), triggerBeforeCompletion(), and triggerAfterCommit() (on commit) or triggerBeforeCompletion() (on rollback) BEFORE calling registerAfterCompletionWithExistingTransaction(txObj, synchronizations). However, registerAfterCompletionWithExistingTransaction() wraps each TransactionSynchronization in TransactionSynchronizationCallback, which implements ALL FOUR callbacks (beforeCommit, beforeCompletion, afterCommit, and afterCompletion). When participating in an existing transaction started outside Spring, every registered TransactionSynchronization has its beforeCommit(), beforeCompletion(), and afterCommit() callbacks executed a second time when the outer Permazen Transaction completes (or beforeCommit()/afterCommit() executed even after an inner Spring rollback if the outer transaction still commits).
- **Suggested Fix:** In registerAfterCompletionWithExistingTransaction(), register a Transaction.CallbackAdapter that implements only afterCompletion(boolean committed) and delegates solely to synchronization.afterCompletion(...), instead of registering the full TransactionSynchronizationCallback.

#### 4. [Medium] KVStoreHttpMessageConverter cannot serialize any KVStore implementation other than MemoryKVStore

- **Severity:** Medium
- **Category:** API Contract Violation / Logic Bug
- **Location:** [`KVStoreHttpMessageConverter.java:70-72`](permazen-spring/src/main/java/io/permazen/spring/KVStoreHttpMessageConverter.java#L70-L72) (`permazen-spring/src/main/java/io/permazen/spring/KVStoreHttpMessageConverter.java`)
- **Description:** KVStoreHttpMessageConverter.supports(Class<?> clazz) only returns true for clazz == KVStore.class || clazz == MemoryKVStore.class, and canWrite(Class<?>, MediaType) is not overridden. Because Spring calls canWrite(value.getClass(), mediaType) with the runtime class of the object being serialized, KVStoreHttpMessageConverter refuses to write any KVStore implementation other than MemoryKVStore (e.g., KVTransaction, DetachedKVTransaction, MutableView, CloseableKVStore, or subclasses of MemoryKVStore), even though writeInternal() and getContentLength() work with any KVStore.
- **Suggested Fix:** Allow any KVStore subtype for writing (e.g., override canWrite(Class<?> clazz, MediaType mediaType) to check KVStore.class.isAssignableFrom(clazz) && super.canWrite(mediaType), while restricting canRead() to supertypes of MemoryKVStore such as clazz.isAssignableFrom(MemoryKVStore.class)).

#### 5. [Medium] PermazenObjectHttpMessageConverter.supports() rejects interface-based @PermazenType model objects and UntypedPermazenObject

- **Severity:** Medium
- **Category:** Logic Bug / API Contract Violation
- **Location:** [`PermazenObjectHttpMessageConverter.java:108-110`](permazen-spring/src/main/java/io/permazen/spring/PermazenObjectHttpMessageConverter.java#L108-L110) (`permazen-spring/src/main/java/io/permazen/spring/PermazenObjectHttpMessageConverter.java`)
- **Description:** PermazenObjectHttpMessageConverter.supports(Class<?> target) checks this.pdb.findPermazenClass(target) != null. However, Permazen.findPermazenClass() only walks superType.getSuperclass() and never inspects implemented interfaces. For interface-based @PermazenType model types, ClassGenerator generates runtime classes extending java.lang.Object and implementing the model interface and PermazenObject. Consequently, when Spring calls canWrite(jobj.getClass(), mediaType) -> supports(jobj.getClass()), findPermazenClass() returns null, making PermazenObjectHttpMessageConverter unable to serialize any interface-based @PermazenType object (or UntypedPermazenObject).
- **Suggested Fix:** Check PermazenObject.class.isAssignableFrom(target) (or inspect implemented interfaces against this.pdb.getPermazenClassesByType()) in supports(Class<?> target) / canWrite(Class<?>, MediaType).

#### 6. [Medium] PermazenTransactionManager fails to catch KVException in doBegin(), doCommit(), and doRollback()

- **Severity:** Medium
- **Category:** Exception Handling / Transaction
- **Location:** [`PermazenTransactionManager.java:175-198, 359-371, 389-397`](permazen-spring/src/main/java/io/permazen/spring/PermazenTransactionManager.java#L175-L198) (`permazen-spring/src/main/java/io/permazen/spring/PermazenTransactionManager.java`)
- **Description:** KVException (and its subclasses KVDatabaseException and KVTransactionException) extends RuntimeException, NOT DatabaseException. PermazenTransactionManager only catches DatabaseException in doBegin() (lines 177, 187, 194), doCommit() (line 369, besides 3 specific KVTransactionException subclasses), and doRollback() (line 395, which also has copy-paste message "error committing transaction" at line 396). As a result: (1) KVDatabaseException from createTransaction() and KVTransactionException from configureTransaction() escape untranslated instead of throwing CannotCreateTransactionException; (2) in doBegin()'s finally block (lines 192-196), a KVTransactionException thrown by jtx.rollback() is uncaught and masks the original configuration failure; and (3) KVException subclasses in doCommit() and doRollback() escape untranslated instead of throwing TransactionSystemException/TransactionTimedOutException/NoTransactionException.
- **Suggested Fix:** Catch DatabaseException | KVException in doBegin() (including the finally rollback block), doCommit(), and doRollback() (also mapping KVTransactionTimeoutException/StaleKVTransactionException in doRollback and fixing its error message to "error rolling back transaction").

#### 7. [Medium] Top-level <permazen:scan-classes> is silently dropped and permazen-1.1.xsd omits use-default-filters and id

- **Severity:** Medium
- **Category:** Spring XML Configuration / Schema Bug
- **Location:** [`ScanClassPathBeanDefinitionParser.java:29, 34-52, 77`](permazen-spring/src/main/java/io/permazen/spring/ScanClassPathBeanDefinitionParser.java#L29) (`permazen-spring/src/main/java/io/permazen/spring/ScanClassPathBeanDefinitionParser.java`)
- **Description:** ScanClassPathBeanDefinitionParser extends ComponentScanBeanDefinitionParser (not AbstractBeanDefinitionParser) and its parse() method returns a BeanDefinition without registering it in parserContext.getRegistry() when !parserContext.isNested(). In Spring's DefaultBeanDefinitionDocumentReader, the return value of parseCustomElement() for top-level elements is discarded, so top-level <permazen:scan-classes> declarations are silently ignored and never registered as beans. Furthermore, ScanClassPathBeanDefinitionParser parses the use-default-filters attribute (lines 29, 49-50) for ScanClassPathFactoryBean, but permazen-1.1.xsd (lines 55-101) omits both use-default-filters and id (beans:identifiedType) from scanClassPathType, causing XML schema validation to reject them.
- **Suggested Fix:** When !parserContext.isNested(), register the BeanDefinition in parserContext.getRegistry() (resolving id or generating a bean name as AbstractBeanDefinitionParser does), and add the optional use-default-filters boolean attribute (and id support for top-level <permazen:scan-classes>) to permazen-spring/src/main/resources/io/permazen/spring/permazen-1.1.xsd.

#### 8. [Low] INIT_HACK ThreadLocal leaks ClassLoader references on constructor exception (and NPE on null annotation element)

- **Severity:** Low
- **Category:** Resource Leak / Null Handling
- **Location:** [`AnnotatedClassScanner.java:27, 39-44, 56-62, 64-76`](permazen-spring/src/main/java/io/permazen/spring/AnnotatedClassScanner.java#L27) (`permazen-spring/src/main/java/io/permazen/spring/AnnotatedClassScanner.java`)
- **Description:** AnnotatedClassScanner.initHack() stores the annotation class list in the static ThreadLocal INIT_HACK before super(...) runs, and constructors only call INIT_HACK.remove() after both super(...) and this.initializeResourceLoader(loader) return. If super(...) throws (for example, passing a null Environment triggers Assert.notNull in ClassPathScanningCandidateComponentProvider.setEnvironment()) or if initializeResourceLoader() throws, INIT_HACK.remove() is never executed, leaking the ArrayList<Class<? extends Annotation>> and retaining strong references to the annotation classes and their ClassLoader on the current thread (a classloader leak in pooled/servlet threads). Additionally, passing a null element inside annotationTypes causes an uncaught NullPointerException at line 69 instead of IllegalArgumentException.
- **Suggested Fix:** Remove the INIT_HACK ThreadLocal entirely by calling super(false) / super(false, environment), validating and assigning this.annotationTypes directly (checking for null elements), and then calling if (useDefaultFilters) this.registerDefaultFilters().

#### 9. [Low] Malformed Permazen metadata in HTTP payload throws DatabaseException instead of HttpMessageNotReadableException

- **Severity:** Low
- **Category:** Exception Handling / API Contract Violation
- **Location:** [`DetachedPermazenTransactionHttpMessageConverter.java:129-132`](permazen-spring/src/main/java/io/permazen/spring/DetachedPermazenTransactionHttpMessageConverter.java#L129-L132) (`permazen-spring/src/main/java/io/permazen/spring/DetachedPermazenTransactionHttpMessageConverter.java`)
- **Description:** readDetachedTransaction() (used by both DetachedPermazenTransactionHttpMessageConverter and PermazenObjectHttpMessageConverter) decodes untrusted HTTP request payloads into a MemoryKVStore and calls pdb.createDetachedTransaction(kvstore, ...) without catching DatabaseException (e.g., InconsistentDatabaseException, InvalidSchemaException, SchemaMismatchException). Malformed Permazen metadata in a syntactically valid KeyListEncoder payload therefore escapes as an unhandled DatabaseException (HTTP 500) rather than HttpMessageNotReadableException (HTTP 400) as required by Spring's HttpMessageConverter.read() contract.
- **Suggested Fix:** Wrap pdb.createDetachedTransaction(kvstore, ...) in a try/catch for DatabaseException and rethrow as HttpMessageNotReadableException with the cause and input message.

### permazen-test

_No verified issues found._

### permazen-util

_28 finding(s): 13 High, 12 Medium, 3 Low_

#### 1. [High] AbstractIterationSet.isEmpty() leaks CloseableIterator without closing it ✅

- **Severity:** High
- **Category:** Resource Leak
- **Location:** [`AbstractIterationSet.java:110-112`](permazen-util/src/main/java/io/permazen/util/AbstractIterationSet.java#L110-L112) (`permazen-util/src/main/java/io/permazen/util/AbstractIterationSet.java`)
- **Description:** AbstractIterationSet.isEmpty() executes `return !this.iterator().hasNext();` without closing the returned CloseableIterator. Unlike size(), equals(), and toArray() in the same class, isEmpty() never uses try-with-resources. When the set is non-empty, hasNext() returns true and the iterator is not even exhausted, leaking underlying database cursors/KVStore iterators/snapshots on every isEmpty() call (affecting subclasses such as AbstractKVNavigableMap.EntrySet, DifferenceNavigableSet, UnionNavigableSet, ConvertedSet, and any AbstractNavigableMap.isEmpty() whose navigableKeySet() inherits this method).
- **Suggested Fix:** Close the iterator with try-with-resources: `try (CloseableIterator<E> i = this.iterator()) { return !i.hasNext(); }`.

#### 2. [High] AbstractMultiNavigableSet.createSubSet() uses unreversed comparator when reverse is true, silently dropping elements ✅

- **Severity:** High
- **Category:** Logic Bug
- **Location:** [`AbstractMultiNavigableSet.java:99-156`](permazen-util/src/main/java/io/permazen/util/AbstractMultiNavigableSet.java#L99-L156) (`permazen-util/src/main/java/io/permazen/util/AbstractMultiNavigableSet.java`)
- **Description:** In AbstractMultiNavigableSet.createSubSet(boolean reverse, Bounds<E> newBounds), line 102 computes `nonNullComparator = NavigableSets.getComparator(this.comparator(), false)` (ignoring `reverse`), and lines 118, 122, 126, 140, 144, and 148 construct `new EmptyNavigableSet<>(this.comparator())` with the unreversed comparator. When `reverse == true` and a constituent set is already bounded so that tailSet()/headSet() throws IllegalArgumentException in the reversed order, the catch block compares the reversed bound against set.last()/set.first() using the UNREVERSED comparator. For example, with s1 = {1,3,5,7,9}.subSet(3,true,7,true), s2 = {1,9}, and sub = NavigableSets.union(s1, s2).subSet(2,true,8,true) (elements {3,5,7}), calling sub.descendingSet() compares lowerBound 8 > s1.descendingSet().last() (3) using ascending order, wrongly concluding 8 is above the set and replacing s1 with EmptyNavigableSet, silently returning an empty set {} instead of {7,5,3}.
- **Suggested Fix:** Use `final Comparator<? super E> nonNullComparator = NavigableSets.getComparator(this.comparator(), reverse);` and pass the reversed comparator (`this.getComparator(reverse)`) when creating EmptyNavigableSet instances.

#### 3. [High] ApplicationClassLoader.getInstance(null) throws NullPointerException ✅

- **Severity:** High
- **Category:** NullPointerException
- **Location:** [`ApplicationClassLoader.java:40, 148-165`](permazen-util/src/main/java/io/permazen/util/ApplicationClassLoader.java#L40) (`permazen-util/src/main/java/io/permazen/util/ApplicationClassLoader.java`)
- **Description:** ApplicationClassLoader.getInstance(ClassLoader parent) explicitly documents `@param parent parent class loader, or null for the boot class loader`, and getInstance() passes Thread.currentThread().getContextClassLoader(), which can legally be null. However, INSTANCES is created via Guava's `new MapMaker().weakKeys().makeMap()`, which forbids null keys. Calling getInstance(null) (or getInstance() when TCCL is null) invokes INSTANCES.computeIfAbsent(null, ...) and throws NullPointerException.
- **Suggested Fix:** Handle `parent == null` separately via a dedicated static field (or use a non-null sentinel object key for the bootstrap class loader while passing null to the constructor).

#### 4. [High] ApplicationClassLoader.INSTANCES leaks all ClassLoaders due to strong value referencing weak key ✅

- **Severity:** High
- **Category:** Resource Leak
- **Location:** [`ApplicationClassLoader.java:40, 50-55, 159-165`](permazen-util/src/main/java/io/permazen/util/ApplicationClassLoader.java#L40) (`permazen-util/src/main/java/io/permazen/util/ApplicationClassLoader.java`)
- **Description:** ApplicationClassLoader caches instances in `INSTANCES = new MapMaker().weakKeys().makeMap()` with the stated goal of avoiding class loader memory leaks. However, INSTANCES holds strong references to its values (ApplicationClassLoader), and each ApplicationClassLoader extends URLClassLoader/ClassLoader, which holds a strong reference to its `parent` field (the map key). Because the map value strongly references the map key, no key in INSTANCES can ever become weakly reachable, completely defeating weakKeys() and permanently leaking every parent ClassLoader, ApplicationClassLoader, and all classes loaded by them.
- **Suggested Fix:** Use `new MapMaker().weakKeys().weakValues().makeMap()` (or store WeakReference<ApplicationClassLoader> values) so unreferenced ApplicationClassLoader instances and their parent class loaders can be garbage collected.

#### 5. [High] ByteData.Writer.toByteData() corrupts writer buffer when buffer is exactly full ✅

- **Severity:** High
- **Category:** Logic Bug
- **Location:** [`ByteData.java:646-666`](permazen-util/src/main/java/io/permazen/util/ByteData.java#L646-L666) (`permazen-util/src/main/java/io/permazen/util/ByteData.java`)
- **Description:** In ByteData.Writer.toByteData(), when this.size == this.buf.length (e.g. ByteData.newWriter(4) after writing 4 bytes, or the default writer after writing 128/256/512/... bytes), the else branch replaces this.buf with ByteData.EMPTY_BYTE_ARRAY (length 0) and sets this.numReadOnly = 0 without resetting this.size. This leaves the writer in a corrupted state with this.size > this.buf.length. Any subsequent toByteData() throws IndexOutOfBoundsException at line 653, and any subsequent write() or makeRoom() throws ArrayIndexOutOfBoundsException at line 734 (System.arraycopy(this.buf, 0, newBuf, 0, this.size) copying from the 0-length array). Calling truncate(k) with k > 0 followed by write() or toByteData() crashes in the same way.
- **Suggested Fix:** Remove the else branch that sets this.buf = ByteData.EMPTY_BYTE_ARRAY in toByteData(), and always record this.numReadOnly = Math.max(this.numReadOnly, this.size). Only release this.buf (setting it to EMPTY_BYTE_ARRAY and numReadOnly = 0) when truncate(0)/reset() is called.

#### 6. [High] ConvertedNavigableMap.searchBelow()/searchAbove() throw NullPointerException on empty bounded map ✅

- **Severity:** High
- **Category:** NullPointerException
- **Location:** [`ConvertedNavigableMap.java:144-171`](permazen-util/src/main/java/io/permazen/util/ConvertedNavigableMap.java#L144-L171) (`permazen-util/src/main/java/io/permazen/util/ConvertedNavigableMap.java`)
- **Description:** ConvertedNavigableMap.searchBelow() and searchAbove() catch IllegalArgumentException when the search key is outside the wrapped map's bounds, then call this.lastEntry() / this.firstEntry() inside a try/catch(NoSuchElementException) block (copy-pasted from ConvertedNavigableSet) and immediately dereference lastEntry.getKey() / firstEntry.getKey(). Unlike NavigableSet.first()/last(), NavigableMap.firstEntry()/lastEntry() return null when empty rather than throwing NoSuchElementException. Wrapping an empty bounded NavigableMap (e.g. new TreeMap<Integer, V>().subMap(10, true, 20, true)) and calling lowerEntry/floorEntry/lowerKey/floorKey/ceilingEntry/higherEntry/ceilingKey/higherKey with a key outside [10, 20] reliably throws NullPointerException.
- **Suggested Fix:** Check `if (lastEntry == null) return null;` in searchBelow() and `if (firstEntry == null) return null;` in searchAbove() instead of catching NoSuchElementException.

#### 7. [High] ConvertedSpliterator.getComparator() returns null for natural-ordered inner spliterator, breaking Spliterator.SORTED contract ✅

- **Severity:** High
- **Category:** API Contract Violation
- **Location:** [`ConvertedSpliterator.java:76-79`](permazen-util/src/main/java/io/permazen/util/ConvertedSpliterator.java#L76-L79) (`permazen-util/src/main/java/io/permazen/util/ConvertedSpliterator.java`)
- **Description:** ConvertedSpliterator.getComparator() returns null when this.inner.getComparator() returns null. However, a null return from getComparator() on a Spliterator reporting Spliterator.SORTED asserts that the spliterator's elements (type E) are sorted in E's natural Comparable order. When this.inner is sorted by W's natural order (e.g. TreeSet<Integer>), the converted elements of type E are ordered by converting E -> W and comparing W naturally—not by E's natural order (and E may not even implement Comparable). Stream operations such as StreamSupport.stream(convertedSet.spliterator(), false).sorted() see SORTED with null comparator and skip sorting, yielding wrongly ordered results (e.g. String keys "-1", "45", "123" instead of "-1", "123", "45") or ClassCastException.
- **Suggested Fix:** Always wrap the inner comparator (even when null, which ConvertedComparator already handles via comparatorOrNatural): `return new ConvertedComparator<>(this.inner.getComparator(), this.converter.reverse());`.

#### 8. [High] ImmutableNavigableMap.entrySet() ignores entry values in contains() and equals() ✅

- **Severity:** High
- **Category:** Logic Bug
- **Location:** [`ImmutableNavigableMap.java:318-325`](permazen-util/src/main/java/io/permazen/util/ImmutableNavigableMap.java#L318-L325) (`permazen-util/src/main/java/io/permazen/util/ImmutableNavigableMap.java`)
- **Description:** ImmutableNavigableMap.entrySet() constructs an `ImmutableNavigableSet<>(entries, Comparator.comparing(Map.Entry::getKey, this.actualComparator))`. Because ImmutableNavigableSet.contains(Object) delegates to Arrays.binarySearch using that comparator, it compares only entry keys and completely ignores entry values. As a result, `map.entrySet().contains(Map.entry(existingKey, wrongValue))` returns true for any value, `map1.entrySet().equals(map2.entrySet())` returns true for any two maps with identical keys regardless of differing values, and `map.entrySet().contains("non-entry")` throws ClassCastException instead of returning false.
- **Suggested Fix:** Override contains(Object) on the returned entrySet() (e.g., via a dedicated ImmutableNavigableSet subclass) to check `obj instanceof Map.Entry`, locate the entry by key, and verify `Objects.equals(entry.getValue(), found.getValue())`.

#### 9. [High] ImmutableNavigableSet.spliterator() reports wrong comparator (breaking stream().sorted()) and invalid characteristics ✅

- **Severity:** High
- **Category:** API Contract Violation
- **Location:** [`ImmutableNavigableSet.java:212-215`](permazen-util/src/main/java/io/permazen/util/ImmutableNavigableSet.java#L212-L215) (`permazen-util/src/main/java/io/permazen/util/ImmutableNavigableSet.java`)
- **Description:** ImmutableNavigableSet.spliterator() delegates to `Spliterators.spliterator(this.elems, this.minIndex, this.maxIndex, Spliterator.CONCURRENT | Spliterator.IMMUTABLE | Spliterator.ORDERED | Spliterator.SORTED)`. This has three contract violations: (1) Spliterators.ArraySpliterator.getComparator() always returns null whenever SORTED is set, ignoring this.comparator. On any ImmutableNavigableSet with a custom comparator or on descendingSet() (which uses Comparator.reverseOrder()), spliterator().getComparator() falsely claims natural ascending order, causing `set.descendingSet().stream().sorted()` to silently skip sorting and return elements in descending order; (2) Spliterator explicitly forbids reporting both CONCURRENT and IMMUTABLE together as they are mutually exclusive; (3) Spliterator.DISTINCT is omitted despite this being a Set.
- **Suggested Fix:** Return a custom Spliterator (or delegating wrapper around Spliterators.spliterator) with characteristics `Spliterator.IMMUTABLE | Spliterator.ORDERED | Spliterator.SORTED | Spliterator.DISTINCT` (plus SIZED/SUBSIZED from ArraySpliterator) whose getComparator() returns `ImmutableNavigableSet.this.comparator()`.

#### 10. [High] IntersectionNavigableSet.createSubSet() passes old bounds instead of newBounds ✅

- **Severity:** High
- **Category:** Logic Bug
- **Location:** [`IntersectionNavigableSet.java:43-47`](permazen-util/src/main/java/io/permazen/util/IntersectionNavigableSet.java#L43-L47) (`permazen-util/src/main/java/io/permazen/util/IntersectionNavigableSet.java`)
- **Description:** IntersectionNavigableSet.createSubSet(boolean reverse, Bounds<E> newBounds, List<NavigableSet<E>> newList) constructs the returned subset using `this.bounds` (`bounds`) instead of the parameter `newBounds`. As a result, subSet/headSet/tailSet views retain the parent's bounds instead of newBounds (breaking getBounds() and failing to reject subsequent out-of-range sub-views), and calling descendingSet() on a bounded intersection pairs the reversed comparator with unreversed bounds, causing bounds checks and floor/ceiling/headSet/tailSet operations to fail or behave erroneously.
- **Suggested Fix:** Pass `newBounds` instead of `bounds`: `return new IntersectionNavigableSet<>(newList, newComparator, newBounds);`.

#### 11. [High] NavigableSetPager.readCurrentPage() leaks CloseableIterator on early break and ignores filter in hasPrevPage/hasNextPage ✅

- **Severity:** High
- **Category:** Resource Leak
- **Location:** [`NavigableSetPager.java:315-350`](permazen-util/src/main/java/io/permazen/util/NavigableSetPager.java#L315-L350) (`permazen-util/src/main/java/io/permazen/util/NavigableSetPager.java`)
- **Description:** NavigableSetPager.readCurrentPage() iterates over `anchorSet` using an enhanced for-loop (`for (E item : anchorSet)`) and executes `break` as soon as `page.size() >= this.pageSize`. When paging over a database-backed AbstractNavigableSet (whose iterator() returns a CloseableIterator holding a KVStore/RocksDB cursor), breaking early leaves the CloseableIterator unclosed on every non-final page read. Additionally, when `this.filter != null`, lines 337-350 compute `dataBefore` and `dataAfter` using `!set.headSet(...).isEmpty()` / `!set.tailSet(...).isEmpty()` without applying `this.filter`, causing hasPrevPage()/hasNextPage() to report true even when no remaining elements match the filter.
- **Suggested Fix:** Iterate using `try (CloseableIterator<E> i = CloseableIterator.wrap(anchorSet.iterator()))` so the iterator is always closed on break or exception. When `this.filter != null`, test whether at least one filtered item exists in the head/tail set (also with try-with-resources).

#### 12. [High] UnionNavigableSet.iterator() leaks all underlying CloseableIterators ✅

- **Severity:** High
- **Category:** Resource Leak
- **Location:** [`UnionNavigableSet.java:58-63`](permazen-util/src/main/java/io/permazen/util/UnionNavigableSet.java#L58-L63) (`permazen-util/src/main/java/io/permazen/util/UnionNavigableSet.java`)
- **Description:** UnionNavigableSet.iterator() passes `Iterators.mergeSorted(Lists.transform(this.list, NavigableSet::iterator), comparator)` to UniqueIterator. Iterators.mergeSorted() eagerly opens an iterator on every constituent NavigableSet in this.list and returns a Guava MergingIterator that does not implement CloseableIterator or AutoCloseable. UniqueIterator.close() only checks `if (this.inner instanceof CloseableIterator)`, which is always false for MergingIterator. Consequently, closing the CloseableIterator returned by UnionNavigableSet.iterator() never closes any of the underlying CloseableIterators, leaking all database/KVStore iterators (and also leaking already-opened iterators if an exception occurs while opening a later set's iterator).
- **Suggested Fix:** Open the underlying iterators into a list (closing any already-opened iterators if an exception occurs), pass them to Iterators.mergeSorted(), and wrap the merged iterator with a CloseableIterator whose close() closes every underlying CloseableIterator before passing it to UniqueIterator.

#### 13. [High] UniqueIterator(Iterator) and null comparator unconditionally throw IllegalArgumentException ✅

- **Severity:** High
- **Category:** Logic Bug
- **Location:** [`UniqueIterator.java:35-56`](permazen-util/src/main/java/io/permazen/util/UniqueIterator.java#L35-L56) (`permazen-util/src/main/java/io/permazen/util/UniqueIterator.java`)
- **Description:** UniqueIterator's single-argument constructor `UniqueIterator(Iterator)` calls `this(iterator, null)`, and the two-argument constructor Javadoc states "If comparator is null, Object.equals is used" (which next() implements at lines 68-69). However, line 52 executes `Preconditions.checkArgument(comparator != null, "null comparator")`, causing both `new UniqueIterator<>(iter)` and `new UniqueIterator<>(iter, null)` to unconditionally throw IllegalArgumentException.
- **Suggested Fix:** Remove line 52 (`Preconditions.checkArgument(comparator != null, "null comparator");`).

#### 14. [Medium] Required runtime dependency Guava is declared with provided scope in permazen-util ✅

- **Severity:** Medium
- **Category:** Build/POM Issue
- **Location:** [`pom.xml:26-30`](permazen-util/pom.xml#L26-L30) (`permazen-util/pom.xml`)
- **Description:** permazen-util declares com.google.guava:guava with <scope>provided</scope> (the only module in the repository to do so; all other Guava-using modules use default compile scope). However, permazen-util unconditionally calls Guava classes at runtime across nearly all of its public classes (e.g. ByteData, ByteUtil, Bounds, LongEncoder, UnsignedIntEncoder, ApplicationClassLoader, AbstractNavigableSet, AbstractNavigableMap, ConvertedNavigableSet, ConvertedNavigableMap, NavigableSets, Tuples, TypeTokens using Preconditions, Converter, Iterators, Lists, MapMaker, TypeToken, etc.). Any external consumer depending directly on io.permazen:permazen-util without manually declaring Guava will fail at runtime with NoClassDefFoundError (e.g. com/google/common/base/Preconditions). This went undetected in reactor builds only because sibling modules declare Guava with compile scope.
- **Suggested Fix:** Remove <scope>provided</scope> from the com.google.guava:guava dependency in permazen-util/pom.xml so Guava is exported as a required compile/runtime dependency.

#### 15. [Medium] Bounds.isWithinBounds(Comparator, Bounds) ignores missing bounds and cross-bound checks ✅

- **Severity:** Medium
- **Category:** Logic Bug
- **Location:** [`Bounds.java:253-268`](permazen-util/src/main/java/io/permazen/util/Bounds.java#L253-L268) (`permazen-util/src/main/java/io/permazen/util/Bounds.java`)
- **Description:** Bounds.isWithinBounds(Comparator, Bounds) only checks `other.lowerBound` when `other.lowerBoundType != BoundType.NONE` and only checks `other.upperBound` when `other.upperBoundType != BoundType.NONE`. If `this` has a lower or upper bound (e.g., [5, 10]) and `other` is unbounded on that side (e.g., (-∞, 8], [6, +∞), or completely unbounded (-∞, +∞)), the check is skipped and isWithinBounds() wrongly returns true. Additionally, `other.lowerBound` is never checked against `this.upperBound` and `other.upperBound` is never checked against `this.lowerBound`, so disjoint one-sided bounds like Bounds.le(2) or Bounds.ge(20) return true against [5, 10], and AbstractNavigableSet.subSet(5, true, 10, false).tailSet(10, true) is erroneously accepted instead of throwing IllegalArgumentException.
- **Suggested Fix:** Return false when `this.hasLowerBound() && !other.hasLowerBound()` or `this.hasUpperBound() && !other.hasUpperBound()` (unless `other.isEmpty(comparator)`), and also verify that `other`'s lower bound does not violate `this`'s upper bound and `other`'s upper bound does not violate `this`'s lower bound.

#### 16. [Medium] ByteData.Reader.mark() omits synchronized despite explicit comment ✅

- **Severity:** Medium
- **Category:** Concurrency/Race Condition
- **Location:** [`ByteData.java:781-785`](permazen-util/src/main/java/io/permazen/util/ByteData.java#L781-L785) (`permazen-util/src/main/java/io/permazen/util/ByteData.java`)
- **Description:** ByteData.Reader is documented as thread-safe including mark/reset, and lines 781-785 override mark(int) with the explicit comment `// The "synchronized" keyword is missing from ByteArrayInputStream.mark()`. However, the overriding method itself omits `synchronized`, so mark() still reads `this.pos` and writes `this.mark` without holding the monitor lock, racing with synchronized read/reset/advance/unread calls.
- **Suggested Fix:** Add the `synchronized` keyword: `public synchronized void mark(int readAheadLimit)`.

#### 17. [Medium] ConvertedMapEntry uses stale snapshot fields in equals(), hashCode(), and toString() after setValue() ✅

- **Severity:** Medium
- **Category:** API Contract Violation
- **Location:** [`ConvertedMapEntry.java:22-61`](permazen-util/src/main/java/io/permazen/util/ConvertedMapEntry.java#L22-L61) (`permazen-util/src/main/java/io/permazen/util/ConvertedMapEntry.java`)
- **Description:** ConvertedMapEntry extends AbstractMap.SimpleEntry and snapshots the initial converted key/value into SimpleEntry's private fields, while overriding getKey()/getValue()/setValue() to delegate live to `this.wentry`. However, AbstractMap.SimpleEntry.equals(), hashCode(), and toString() read SimpleEntry's private `key` and `value` fields directly rather than calling getKey()/getValue(), and ConvertedMapEntry.setValue() does not update SimpleEntry's field (nor can SimpleEntry reflect external map updates). After calling `entry.setValue(newVal)`, `entry.getValue()` returns `newVal` while `entry.equals()`, `entry.hashCode()`, and `entry.toString()` continue using the stale old value.
- **Suggested Fix:** Implement Map.Entry<K, V> directly (or override equals(), hashCode(), and toString() on ConvertedMapEntry) using this.getKey() and this.getValue() per the Map.Entry contract.

#### 18. [Medium] ImmutableNavigableSet.subSet(x, false, x, false) and ImmutableNavigableMap.subMap(x, false, x, false) throw IllegalArgumentException when x is present ✅

- **Severity:** Medium
- **Category:** Logic Bug
- **Location:** [`ImmutableNavigableSet.java:228-274`](permazen-util/src/main/java/io/permazen/util/ImmutableNavigableSet.java#L228-L274) (`permazen-util/src/main/java/io/permazen/util/ImmutableNavigableSet.java`)
- **Description:** In ImmutableNavigableSet.createSubSet() (lines 237-273) and ImmutableNavigableMap.createSubMap() (lines 398-435), when `subSet(x, false, x, false)` or `subMap(x, false, x, false)` is called for an element/key `x` that exists at index `idx` in the underlying array, the exclusive lower bound sets `newMinIndex = idx + 1` while the exclusive upper bound sets `newMaxIndex = idx`. Because `newMinIndex > newMaxIndex`, the constructor's `Preconditions.checkArgument(minIndex >= 0 && maxIndex >= minIndex)` throws IllegalArgumentException. Under the NavigableSet/NavigableMap contract (and TreeSet/TreeMap behavior), an exclusive-to-exclusive empty range `(x, x)` is valid and must return an empty view.
- **Suggested Fix:** Clamp `if (newMaxIndex < newMinIndex) newMaxIndex = newMinIndex;` in both ImmutableNavigableSet.createSubSet() and ImmutableNavigableMap.createSubMap() (lines 389-436) before constructing the new instance.

#### 19. [Medium] Empty IntersectionNavigableSet.contains() returns true for every object ✅

- **Severity:** Medium
- **Category:** Logic Bug
- **Location:** [`IntersectionNavigableSet.java:50-56`](permazen-util/src/main/java/io/permazen/util/IntersectionNavigableSet.java#L50-L56) (`permazen-util/src/main/java/io/permazen/util/IntersectionNavigableSet.java`)
- **Description:** When NavigableSets.intersection() is called with an empty collection or zero arguments, it returns `new IntersectionNavigableSet<>(emptyList)`. Its iterator() is empty (`isEmpty() == true`, `size() == 0`), yet `IntersectionNavigableSet.contains(Object)` loops over `this.list` (0 iterations) and returns `true` for every possible object (including null and arbitrary types), violating the Set contract (`contains(x)` is true for an empty set).
- **Suggested Fix:** Return `new EmptyNavigableSet<>(null)` in NavigableSets.intersection() when `sets.isEmpty()`, and return `false` in IntersectionNavigableSet.contains() when `this.list.isEmpty()`.

#### 20. [Medium] LongEncoder.read() silently overflows/underflows out-of-range 9-byte encodings and skip(Reader) ignores truncation ✅

- **Severity:** Medium
- **Category:** Encoding/Ordering Bug
- **Location:** [`LongEncoder.java:537-561, 632-637`](permazen-util/src/main/java/io/permazen/util/LongEncoder.java#L537-L561) (`permazen-util/src/main/java/io/permazen/util/LongEncoder.java`)
- **Description:** LongEncoder.read(ByteData.Reader) does not validate that 9-byte encodings (first byte 0x01 or 0xfe) stay within the signed 64-bit long range after applying NEGATIVE_ADJUST (118) or POSITIVE_ADJUST (-120). For example, `0x01 8000000000000000` (which sorts below Long.MIN_VALUE's encoding `0x01 8000000000000076`) silently underflows `value - 118` to `+9223372036854775690L`, and `0xfe 7fffffffffffff88` (which sorts above Long.MAX_VALUE's encoding `0xfe 7fffffffffffff87`) silently overflows `value + 120` to `Long.MIN_VALUE`, violating sort-order preservation. Additionally, LongEncoder.skip(ByteData.Reader) (line 636) calls `reader.skip(remain)` instead of `reader.advance(remain)`, silently accepting truncated input without throwing.
- **Suggested Fix:** In read(ByteData.Reader), validate that for `first == 0x01` the decoded payload satisfies `value >= Long.MIN_VALUE + NEGATIVE_ADJUST && value < 0`, and for `first == 0xfe` satisfies `value >= 0 && value <= Long.MAX_VALUE + POSITIVE_ADJUST` (throwing IllegalArgumentException otherwise). In skip(ByteData.Reader), call `reader.advance(remain)`.

#### 21. [Medium] NavigableSets.difference()/symmetricDifference() return null or mutable views on EmptyNavigableSet shortcuts ✅

- **Severity:** Medium
- **Category:** Logic Bug
- **Location:** [`NavigableSets.java:39-44, 97-103, 118-143`](permazen-util/src/main/java/io/permazen/util/NavigableSets.java#L39-L44) (`permazen-util/src/main/java/io/permazen/util/NavigableSets.java`)
- **Description:** NavigableSets.difference(set1, set2) checks `if (set1 instanceof EmptyNavigableSet || set2 instanceof EmptyNavigableSet) return set1;` without validating that both parameters are non-null or have compatible comparators. Consequently, `NavigableSets.difference(null, NavigableSets.empty())` returns `null` instead of throwing IllegalArgumentException, `NavigableSets.difference(NavigableSets.empty(), null)` silently ignores the null argument, and passing a mutable set as `set1` with `EmptyNavigableSet` as `set2` returns the mutable `set1` directly instead of a read-only view. The same null-return and comparator-bypass bugs occur in `NavigableSets.symmetricDifference(NavigableSets.empty(), null)` (lines 138-141), and `NavigableSets.intersection`/`union` (lines 41-42, 99-102) discard the custom comparator when returning `new EmptyNavigableSet<>(null)`.
- **Suggested Fix:** Validate non-null arguments and comparator compatibility before applying EmptyNavigableSet shortcuts, wrap returned sets with Collections.unmodifiableNavigableSet when returning a read-only view, and preserve the common comparator when constructing EmptyNavigableSet.

#### 22. [Medium] TypeTokens.QUESTION_MARK breaks WildcardType equals()/hashCode() symmetry and static init uses wrong ClassLoader ✅

- **Severity:** Medium
- **Category:** Logic Bug
- **Location:** [`TypeTokens.java:30-57`](permazen-util/src/main/java/io/permazen/util/TypeTokens.java#L30-L57) (`permazen-util/src/main/java/io/permazen/util/TypeTokens.java`)
- **Description:** TypeTokens.QUESTION_MARK is an anonymous WildcardType implementation that does not override equals() or hashCode(). Guava's Types.newParameterizedType() stores QUESTION_MARK directly in ParameterizedTypeImpl.argumentsList, so `TypeTokens.getWildcardedType(List.class).equals(new TypeToken<List<?>>() {})` returns false (calling Object.equals on QUESTION_MARK) while the reverse `new TypeToken<List<?>>() {}.equals(TypeTokens.getWildcardedType(List.class))` returns true (calling JDK WildcardTypeImpl.equals), violating equals() symmetry and hashCode() consistency and breaking HashSet deduplication (including inside TypeTokens.findLowestCommonAncestors()). Additionally, the static initializer (line 33) loads `com.google.common.reflect.Types` using `Thread.currentThread().getContextClassLoader()` instead of `TypeToken.class.getClassLoader()`, causing ExceptionInInitializerError if initialized on a thread with a null or different TCCL.
- **Suggested Fix:** Implement WildcardType-compliant equals() and hashCode() on QUESTION_MARK (matching java.lang.reflect.WildcardType / sun.reflect.generics.reflectiveObjects.WildcardTypeImpl, or obtain the canonical `?` WildcardType from `(WildcardType)((ParameterizedType)new TypeToken<List<?>>() {}.getType()).getActualTypeArguments()[0]`), and load `com.google.common.reflect.Types` using `TypeToken.class.getClassLoader()`.

#### 23. [Medium] UnsignedIntEncoder.read() overflow check bypassed by 0xfeffffff05..0xfeffffffff ✅

- **Severity:** Medium
- **Category:** Encoding/Ordering Bug
- **Location:** [`UnsignedIntEncoder.java:204-214`](permazen-util/src/main/java/io/permazen/util/UnsignedIntEncoder.java#L204-L214) (`permazen-util/src/main/java/io/permazen/util/UnsignedIntEncoder.java`)
- **Description:** In UnsignedIntEncoder.read(ByteData.Reader), the 5-byte 0xfe branch checks overflow using `if (value + MIN_MULTI_BYTE_VALUE < 0)`. Because MIN_MULTI_BYTE_VALUE is 0xfb (251), any 4-byte payload in the range 0xffffff05..0xffffffff (signed -251..-1, representing unsigned values far exceeding Integer.MAX_VALUE) wraps around 32-bit signed arithmetic when 251 is added, producing a non-negative result in 0..250 and bypassing the check. For example, UnsignedIntEncoder.decode(ByteData.fromHex("feffffff05")) silently returns 0 and decode(ByteData.fromHex("feffffffff")) silently returns 250 instead of throwing IllegalArgumentException, breaking sort-order preservation and decoding uniqueness on malformed inputs.
- **Suggested Fix:** Check `if (value < 0 || value + MIN_MULTI_BYTE_VALUE < 0)` (or `if (Integer.compareUnsigned(value, Integer.MAX_VALUE - MIN_MULTI_BYTE_VALUE) > 0)`) before returning `value + MIN_MULTI_BYTE_VALUE`.

#### 24. [Medium] UnsignedIntEncoder.skip() accepts illegal 0xff prefix and silently ignores truncated ByteData.Reader input ✅

- **Severity:** Medium
- **Category:** Encoding/Ordering Bug
- **Location:** [`UnsignedIntEncoder.java:269-291`](permazen-util/src/main/java/io/permazen/util/UnsignedIntEncoder.java#L269-L291) (`permazen-util/src/main/java/io/permazen/util/UnsignedIntEncoder.java`)
- **Description:** UnsignedIntEncoder.skip(ByteData.Reader) and skip(InputStream) check `if (first >= MIN_MULTI_BYTE_VALUE)` and skip `first - MIN_MULTI_BYTE_VALUE + 1` bytes without rejecting the illegal prefix byte 0xff (instead silently skipping 5 bytes, unlike decodeLength(0xff) and read(), which throw IllegalArgumentException). Furthermore, skip(ByteData.Reader) calls `reader.skip(...)` (inherited from ByteArrayInputStream.skip), which silently stops at EOF without throwing when the encoded value is truncated, rather than throwing via `reader.advance(...)`.
- **Suggested Fix:** Use `UnsignedIntEncoder.decodeLength(first) - 1` in both skip() overloads so 0xff is rejected with IllegalArgumentException, and use `reader.advance(remain)` in skip(ByteData.Reader) so truncated inputs throw instead of silently stopping at EOF.

#### 25. [Medium] XMLUtil.isValidNameStart() hex typo 0x0d7f rejects Greek, Cyrillic, Hebrew, Arabic, and Indic XML names ✅

- **Severity:** Medium
- **Category:** Encoding/Ordering Bug
- **Location:** [`XMLUtil.java:42-44, 75-76`](permazen-util/src/main/java/io/permazen/util/XMLUtil.java#L42-L44) (`permazen-util/src/main/java/io/permazen/util/XMLUtil.java`)
- **Description:** XMLUtil.isValidNameStart(int) checks `(codepoint >= 0x0d7f && codepoint <= 0x1fff)` on line 76 instead of the XML 1.0 NameStartChar range `[#x37F-#x1FFF]`. Because of this single-hex-digit typo (`0x0d7f` instead of `0x037f`), all 2,560 Unicode code points from U+037F through U+0D7E—including Greek, Cyrillic, Armenian, Hebrew, Arabic, Devanagari, Bengali, Tamil, and other scripts—are falsely rejected as invalid XML name characters by isValidNameStart(), isValidNamePart(), isValidName(), and AbstractXMLStreaming.validateQName(). Additionally, XMLUtil.isValidName("") throws IllegalArgumentException("empty name") on line 44 instead of returning false as implied by its Javadoc.
- **Suggested Fix:** Fix `0x0d7f` to `0x037f` on line 76, and return `false` for empty strings in `isValidName()` (or document the exception).

#### 26. [Low] ByteData.newReader(int), substring(int), and Writer.truncate(int) throw IllegalArgumentException instead of documented IndexOutOfBoundsException ✅

- **Severity:** Low
- **Category:** API Contract Violation
- **Location:** [`ByteData.java:239-242, 347-355, 693-696`](permazen-util/src/main/java/io/permazen/util/ByteData.java#L239-L242) (`permazen-util/src/main/java/io/permazen/util/ByteData.java`)
- **Description:** ByteData.newReader(int) (line 240), ByteData.substring(int) (line 353), and ByteData.Writer.truncate(int) (line 694) all document `@throws IndexOutOfBoundsException` in their Javadoc (matching sibling methods like substring(int, int) and Reader.advance(int)), but use `Preconditions.checkArgument(...)`, which throws `IllegalArgumentException` instead.
- **Suggested Fix:** Use explicit bounds checks throwing `IndexOutOfBoundsException` (note that `size` itself is valid in all three methods, so `if (idx < 0 || idx > size) throw new IndexOutOfBoundsException(...)` avoids overflow with `Objects.checkIndex(idx, size + 1)`) to match the documented API contract and sibling methods.

#### 27. [Low] ByteData.hashCode() performs unsynchronized double-read of non-volatile hash field ✅

- **Severity:** Low
- **Category:** Concurrency/Race Condition
- **Location:** [`ByteData.java:533-537`](permazen-util/src/main/java/io/permazen/util/ByteData.java#L533-L537) (`permazen-util/src/main/java/io/permazen/util/ByteData.java`)
- **Description:** ByteData is documented as thread-safe and immutable, yet ByteData.hashCode() reads the non-volatile `this.hash` field twice without caching it in a local variable (`if (this.hash == 0) this.hash = this.computeHashCode(); return this.hash;`). Under the Java Memory Model, a data race with another thread writing `this.hash` permits the first read to observe a non-zero value (skipping computeHashCode()) and the second read to observe the initial 0, causing hashCode() to return 0 instead of the true hash code.
- **Suggested Fix:** Read `this.hash` once into a local variable (as in java.lang.String.hashCode()): `int h = this.hash; if (h == 0) { h = this.computeHashCode(); this.hash = h; } return h;`.

#### 28. [Low] ParseContext.setIndex(int) omits documented bounds validation ✅

- **Severity:** Low
- **Category:** API Contract Violation
- **Location:** [`ParseContext.java:73-75`](permazen-util/src/main/java/io/permazen/util/ParseContext.java#L73-L75) (`permazen-util/src/main/java/io/permazen/util/ParseContext.java`)
- **Description:** ParseContext.setIndex(int) documents `@throws IllegalArgumentException if index is greater than the original string length`, but performs no bounds check at all—accepting negative indices and indices greater than `this.input.length()`, which later cause unexpected StringIndexOutOfBoundsException in getInput(), tryPattern(), and buildException().
- **Suggested Fix:** Add `Preconditions.checkArgument(index >= 0 && index <= this.input.length(), "invalid index");` in setIndex(int).

---

## Unlisted / Inactive Modules

The following module directories exist in the repository but are commented out or omitted from `<modules>` in the root `pom.xml`.

### permazen-app

_1 finding(s): 1 Info_

#### 1. [Info] Orphaned empty module directory permazen-app unlisted in root POM

- **Severity:** Info
- **Category:** Build/POM Issue
- **Location:** [`pom.xml:1-62`](permazen-app/pom.xml#L1-L62) (`permazen-app/pom.xml`)
- **Description:** permazen-app is omitted from root pom.xml <modules> (not even listed in the commented-out block) and contains zero classes—only pom.xml (still version-bumped to 5.3.0), an empty io.permazen.app package-info.java, and spotbugs-exclude.xml referencing the removed class io.permazen.app.AbstractMain. Its CLI startup functionality was superseded by permazen-cli, yet inactive permazen-guiapp still depends on permazen-app and imports io.permazen.app.AbstractMain.
- **Suggested Fix:** Remove the orphaned empty permazen-app directory once permazen-guiapp is updated or removed.

### permazen-demo

_2 finding(s): 1 Medium, 1 Info_

#### 1. [Medium] @Min(0) applied to float field Body.getMass() throws UnexpectedTypeException on validation

- **Severity:** Medium
- **Category:** API Contract Violation
- **Location:** [`Body.java:38-41`](permazen-demo/src/main/java/io/permazen/demo/Body.java#L38-L41) (`permazen-demo/src/main/java/io/permazen/demo/Body.java`)
- **Description:** Body.getMass() returns primitive float and is annotated with @jakarta.validation.constraints.Min(0). Jakarta Bean Validation (JSR-380 / Hibernate Validator) explicitly does not support @Min on float or double due to rounding errors (only integral types, BigDecimal, and BigInteger are supported). Validating any Star, Planet, or Moon instance throws jakarta.validation.UnexpectedTypeException: No validator could be found for constraint 'jakarta.validation.constraints.Min' validating type 'java.lang.Float'.
- **Suggested Fix:** Replace @Min(0) with @DecimalMin("0") (or @PositiveOrZero) on Body.getMass().

#### 2. [Info] Inactive permazen-demo module is unbuildable and incompatible with Permazen 5.x APIs, CLI, and database/schema formats

- **Severity:** Info
- **Category:** Build/POM Issue
- **Location:** [`pom.xml:26-85, 202, 256-269`](permazen-demo/pom.xml#L26-L85) (`permazen-demo/pom.xml`)
- **Description:** permazen-demo is commented out in root pom.xml (line 53) and is unbuildable/incompatible with Permazen 5.3.0 in multiple ways: (1) pom.xml depends on inactive/unbuildable permazen-vaadin and permazen-guiapp plus legacy Vaadin 7 with undefined ${vaadin.version} and dellroad-stuff-vaadin7; (2) pom.xml line 202 sets the CLI launcher mainClass to io.permazen.cli.app.Main instead of io.permazen.cli.app.CliMain, and ships Log4j 1.x src/main/resources/log4j.xml instead of Log4j 2 log4j2.xml; (3) AbstractHasSatellites.java:26-27 calls removed PermazenTransaction.queryIndex(Class, String, Class) (renamed to querySimpleIndex); (4) src/demo/demo-schema.xml uses <Schema formatVersion="2"> and legacy storageId/type attributes which Permazen 5.x SchemaModel.readXML() rejects (only formatVersion 0 is accepted), breaking the configured permazen-maven-plugin:verify execution (pom.xml:256-269); (5) src/demo/demo-database.xml uses the obsolete JSimpleDB 4.x metadata key 00004a53696d706c654442 (format version 2) instead of Permazen 5.x's 00005065726d617a656e00 (format version 1), and src/demo/demo-objs.xml uses integer version="1" instead of SchemaId.
- **Suggested Fix:** Update permazen-demo to Permazen 5.x APIs (querySimpleIndex, CliMain, Log4j 2, schema formatVersion 0, regenerated demo-database.xml and demo-objs.xml, dropping Vaadin 7 dependencies) or remove the stale module.

### permazen-guiapp

_5 finding(s): 2 Medium, 2 Low, 1 Info_

#### 1. [Medium] JObjectEditorWindow.writeBack() reports temporary snapshot ObjId instead of newly created object's ObjId

- **Severity:** Medium
- **Category:** Logic Bug
- **Location:** [`JObjectEditorWindow.java:212-213, 242-243`](permazen-guiapp/src/main/java/io/permazen/vaadin/app/JObjectEditorWindow.java#L212-L213) (`permazen-guiapp/src/main/java/io/permazen/vaadin/app/JObjectEditorWindow.java`)
- **Description:** In JObjectEditorWindow.writeBack(), 'id' is set to this.jobj.getObjId() (the temporary object ID in the snapshot transaction). When this.create is true, line 213 creates a new database object 'target' with a different ObjId and remaps id -> target.getObjId() during copyTo (line 222). However, the post-commit notification on line 243 prints 'id' instead of target.getObjId(), reporting the nonexistent temporary snapshot ID rather than the actual created object's ID.
- **Suggested Fix:** Capture 'final ObjId targetId = target.getObjId();' and display targetId in the afterCommit() notification message.

#### 2. [Medium] Inverted isAssignableFrom(Date.class) check in SimpleFieldFieldBuilder.buildField()

- **Severity:** Medium
- **Category:** Logic Bug
- **Location:** [`SimpleFieldFieldBuilder.java:74-77`](permazen-guiapp/src/main/java/io/permazen/vaadin/app/SimpleFieldFieldBuilder.java#L74-L77) (`permazen-guiapp/src/main/java/io/permazen/vaadin/app/SimpleFieldFieldBuilder.java`)
- **Description:** SimpleFieldFieldBuilder.buildField() tests 'propertyType.isAssignableFrom(Date.class)' instead of 'Date.class.isAssignableFrom(propertyType)'. Because java.util.Date implements Serializable, Comparable, and Cloneable and extends Object, this inverted check evaluates to true for any simple field of type Object, Serializable, Comparable, or Cloneable—incorrectly creating a PopupDateField for non-Date fields—while evaluating to false for Date subclasses such as java.sql.Date or java.sql.Timestamp.
- **Suggested Fix:** Change line 74 to 'else if (Date.class.isAssignableFrom(propertyType))' (or 'propertyType == Date.class' if only java.util.Date should use PopupDateField).

#### 3. [Low] JObjectEditorWindow.execute() throws RuntimeException on invalid input instead of returning false

- **Severity:** Low
- **Category:** Logic Bug
- **Location:** [`JObjectEditorWindow.java:181-190`](permazen-guiapp/src/main/java/io/permazen/vaadin/app/JObjectEditorWindow.java#L181-L190) (`permazen-guiapp/src/main/java/io/permazen/vaadin/app/JObjectEditorWindow.java`)
- **Description:** When this.fieldGroup.commit() throws FieldGroup.CommitException on invalid user input, JObjectEditorWindow.execute() displays a warning notification and then throws new RuntimeException(e) instead of returning false. Per ConfirmWindow.execute()'s contract, returning false keeps the dialog open for user correction, whereas throwing RuntimeException propagates to Vaadin's uncaught error handler.
- **Suggested Fix:** Return false instead of throwing new RuntimeException(e) in the FieldGroup.CommitException catch block.

#### 4. [Low] MainPanel.newButtonClicked() fails to register reloadContainerAfterCommit on JObjectEditorWindow

- **Severity:** Low
- **Category:** Logic Bug
- **Location:** [`MainPanel.java:207-216`](permazen-guiapp/src/main/java/io/permazen/vaadin/app/MainPanel.java#L207-L216) (`permazen-guiapp/src/main/java/io/permazen/vaadin/app/MainPanel.java`)
- **Description:** Unlike editButtonClicked() (lines 185-188), which calls editor.setReloadContainerAfterCommit(this.objectChooser.getJObjectContainer()), MainPanel.newButtonClicked() constructs and shows JObjectEditorWindow without calling setReloadContainerAfterCommit(...). As a result, newly created objects do not appear in the GUI table until the user manually clicks Refresh.
- **Suggested Fix:** Store the JObjectEditorWindow in a local variable and call editor.setReloadContainerAfterCommit(this.objectChooser.getJObjectContainer()) before editor.show().

#### 5. [Info] Inactive permazen-guiapp module is unbuildable due to removed dependencies, Jetty 9/Vaadin 7/Jakarta mismatch, and Permazen 4.x APIs

- **Severity:** Info
- **Category:** Build/POM Issue
- **Location:** [`pom.xml:24, 44-76, 91-115`](permazen-guiapp/pom.xml#L24) (`permazen-guiapp/pom.xml`)
- **Description:** permazen-guiapp is commented out in root pom.xml (line 54) and cannot build or run against Permazen 5.3.0: pom.xml depends on removed permazen-parse (line 108), orphaned empty permazen-app (line 93), inactive permazen-vaadin (line 113), legacy Vaadin 7 with undefined ${vaadin.version} (lines 46, 51), and EOL Jetty 9.4.49 (javax.servlet, incompatible with Spring 6 / jakarta.servlet). Source files extend removed io.permazen.app.AbstractMain (Main.java:11,34) and call removed Permazen 4.x APIs (ParseSession, pdb.getActualVersion(), jobj.getSchemaVersion(), jobj.upgrade(), jtx.getSnapshotTransaction(), jobj.copyTo(PermazenTransaction, CopyState)). Furthermore, WEB-INF/applicationContext.xml (lines 41-43) sets the removed allowNewSchema property on PermazenTransactionManager.
- **Suggested Fix:** Either rewrite permazen-guiapp for Permazen 5.x, Spring 6/Jakarta Servlet (Jetty 12+), and modern Vaadin, or remove the obsolete module.

### permazen-kv-muxable

_1 finding(s): 1 Info_

#### 1. [Info] Orphaned empty module directory permazen-kv-muxable with no source files

- **Severity:** Info
- **Category:** Build/POM Issue
- **Location:** [`pom.xml:1-57`](permazen-kv-muxable/pom.xml#L1-L57) (`permazen-kv-muxable/pom.xml`)
- **Description:** permazen-kv-muxable is omitted from root pom.xml <modules> and contains no src/main/java directory or Java source files at all—only pom.xml (still version-bumped to 5.3.0) and a boilerplate src/spotbugs/spotbugs-exclude.xml.
- **Suggested Fix:** Remove the orphaned empty permazen-kv-muxable directory unless an implementation is planned.

### permazen-vaadin

_7 finding(s): 4 Medium, 2 Low, 1 Info_

#### 1. [Medium] ConfirmWindow.attach() omits super.attach(), breaking Vaadin component attachment lifecycle

- **Severity:** Medium
- **Category:** API Contract Violation
- **Location:** [`ConfirmWindow.java:54-83`](permazen-vaadin/src/main/java/io/permazen/vaadin/ConfirmWindow.java#L54-L83) (`permazen-vaadin/src/main/java/io/permazen/vaadin/ConfirmWindow.java`)
- **Description:** ConfirmWindow.attach() overrides com.vaadin.ui.Window.attach() without ever calling super.attach(). In Vaadin 7, AbstractClientConnector.attach() / AbstractSingleComponentContainer.attach() sets the attached flag, propagates attach() to child components (such as AbstractTable/TypeTable inside ReferenceFieldField.ChangeWindow), and fires AttachEvent. Omitting super.attach() breaks the Vaadin attachment lifecycle for the window and its entire child component tree.
- **Suggested Fix:** Call super.attach() in ConfirmWindow.attach() (unconditionally, before returning when already populated).

#### 2. [Medium] JObjectContainer.doInTransaction() unconditionally commits in finally even when action throws

- **Severity:** Medium
- **Category:** Transaction/MVCC Bug
- **Location:** [`JObjectContainer.java:264-276`](permazen-vaadin/src/main/java/io/permazen/vaadin/JObjectContainer.java#L264-L276) (`permazen-vaadin/src/main/java/io/permazen/vaadin/JObjectContainer.java`)
- **Description:** JObjectContainer.doInTransaction(Runnable) opens a transaction and calls jtx.commit() unconditionally in the finally block (lines 271-275). If action.run() throws an exception, finally still attempts to commit instead of rolling back—committing a failed transaction or throwing a secondary exception that masks the original failure. Additionally, the Javadoc (line 264) claims the transaction will be retried if needed, but no retry loop is implemented.
- **Suggested Fix:** Track normal completion with a boolean flag, commit only on success, and call jtx.rollback() in finally if not committed (plus add retry handling for RetryTransactionException if intended).

#### 3. [Medium] RefLabelPropertyDef.sort() and ObjFieldPropertyDef.sort() violate Comparator transitivity

- **Severity:** Medium
- **Category:** API Contract Violation
- **Location:** [`JObjectContainer.java:464-469, 542-596`](permazen-vaadin/src/main/java/io/permazen/vaadin/JObjectContainer.java#L464-L469) (`permazen-vaadin/src/main/java/io/permazen/vaadin/JObjectContainer.java`)
- **Description:** RefLabelPropertyDef.sort() (lines 464-469) returns 0 whenever either value1 or value2 is a Vaadin Component, and otherwise compares String.valueOf(value1).compareTo(String.valueOf(value2)). When sorting a container containing both Component reference labels and String reference labels (e.g., Component c, "A", "B"), sort(c, "A") == 0 and sort(c, "B") == 0 while sort("A", "B") < 0, violating Comparator transitivity and causing TimSort to throw IllegalArgumentException("Comparison method violates its general contract!"). ObjFieldPropertyDef.sort() (lines 554-560, 583-584, 590-595) has the same transitivity violation when heterogeneous types have different encodings, non-simple fields, or throw UnknownFieldException.
- **Suggested Fix:** Define a strict total ordering between Component and non-Component values (e.g. ordering all Components before non-Components) and between mismatched field types/encodings (e.g. ordering by field class/encoding name) rather than returning 0 for incomparable pairs.

#### 4. [Medium] Non-volatile vaadinSession TOCTOU race in ReloadableJObjectContainer.reloadAfterCommit()

- **Severity:** Medium
- **Category:** Concurrency/Race Condition
- **Location:** [`ReloadableJObjectContainer.java:23, 71-83`](permazen-vaadin/src/main/java/io/permazen/vaadin/ReloadableJObjectContainer.java#L23) (`permazen-vaadin/src/main/java/io/permazen/vaadin/ReloadableJObjectContainer.java`)
- **Description:** ReloadableJObjectContainer.vaadinSession is a non-volatile field set in connect() and cleared in disconnect(). In reloadAfterCommit(), the Transaction.CallbackAdapter.afterCommit() callback (which may execute on a non-UI thread or concurrently with disconnect()) reads this.vaadinSession twice without caching it in a local variable (checking == null at line 75, then dereferencing this.vaadinSession.access(...) at line 77). A concurrent disconnect() between lines 75 and 77 causes a NullPointerException, and lack of volatile risks stale reads across threads.
- **Suggested Fix:** Declare vaadinSession as volatile and capture it in a local variable (final VaadinSession session = this.vaadinSession;) before the null check and session.access(...) call.

#### 5. [Low] ReferenceMethodInfoCache.getReferenceMethodInfo(null) throws NPE instead of documented IllegalArgumentException

- **Severity:** Low
- **Category:** API Contract Violation
- **Location:** [`ReferenceMethodInfoCache.java:54-63`](permazen-vaadin/src/main/java/io/permazen/vaadin/ReferenceMethodInfoCache.java#L54-L63) (`permazen-vaadin/src/main/java/io/permazen/vaadin/ReferenceMethodInfoCache.java`)
- **Description:** ReferenceMethodInfoCache.getReferenceMethodInfo(Class<?>) documents '@throws IllegalArgumentException if type is null' (line 54), but passes type straight to Guava's LoadingCache.getUnchecked(type) (line 58), which rejects null keys with NullPointerException before CacheLoader.load() (and the dead Preconditions.checkArgument(type != null) check on line 63) is ever invoked.
- **Suggested Fix:** Move Preconditions.checkArgument(type != null, "null type") to the start of getReferenceMethodInfo(Class<?> type).

#### 6. [Low] SnapshotJObjectContainer.reload() leaks new CloseableKVStore snapshot if replacing previous store throws

- **Severity:** Low
- **Category:** Resource Leak
- **Location:** [`SnapshotJObjectContainer.java:89-96`](permazen-vaadin/src/main/java/io/permazen/vaadin/SnapshotJObjectContainer.java#L89-L96) (`permazen-vaadin/src/main/java/io/permazen/vaadin/SnapshotJObjectContainer.java`)
- **Description:** In SnapshotJObjectContainer.reload(), after the transaction commits and snapshotHolder[0] holds an open CloseableKVStore snapshot, lines 92-96 close the previous this.kvstore and wrap snapshot in new CloseableForwardingKVStore(new MutableView(snapshot), snapshot::close). If this.kvstore.close() or new MutableView(snapshot) throws an exception, the newly acquired snapshot is never closed and leaks.
- **Suggested Fix:** Guard lines 92-96 with a try/catch(Throwable) that closes snapshot (attaching any close failure as suppressed) before rethrowing.

#### 7. [Info] Inactive permazen-vaadin module is unbuildable due to removed permazen-parse dependency, Vaadin 7/Jakarta mismatch, and Permazen 4.x APIs

- **Severity:** Info
- **Category:** Build/POM Issue
- **Location:** [`pom.xml:31-72`](permazen-vaadin/pom.xml#L31-L72) (`permazen-vaadin/pom.xml`)
- **Description:** permazen-vaadin is commented out in root pom.xml (line 55) and cannot compile or resolve dependencies against Permazen 5.3.0: pom.xml depends on the removed permazen-parse module (lines 68-72), undefined ${vaadin.version} (lines 33, 38), and legacy dellroad-stuff-vaadin7 (line 46) while declaring jakarta.servlet-api (lines 49-51) which is incompatible with Vaadin 7 (javax.servlet). Java sources reference removed/renamed Permazen 4.x APIs including io.permazen.parse.* (ParseSession, ExprParser, Node, EvalException), io.permazen.Session, SnapshotJTransaction (now DetachedPermazenTransaction), pdb.createTransaction(boolean, ValidationMode), jobj.getSchemaVersion(), getSchemas().getVersion(...), jobj.copyTo(tx, CopyState), pdb.getReferencedObjects(jobj), pdb.createSnapshotTransaction(...), Util.findLowestCommonAncestorOfClasses(...) (moved from io.permazen.Util to io.permazen.util.TypeTokens), and removed CLI expressions queryVersion()/queryIndex(). JObjectContainer.java lines 30-31 also contain a duplicate import of io.permazen.encoding.Encoding.
- **Suggested Fix:** Either port permazen-vaadin to modern Vaadin (Jakarta) and Permazen 5.x APIs or remove the obsolete Vaadin 7 module.
