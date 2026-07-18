# jest-companion

Run [jest-lua](https://github.com/jsdotlua/jest-lua) tests from the command line. My successor to [testez-companion-cli](https://github.com/jackTabsCode/testez-companion-cli)!

## Installation

There are several ways you can install jest-companion and its plugin, but here's how I'd do it with Mise:

Run:

```bash
mise use github:jacktabscode/jest-companion
mise use github:jacktabscode/drillbit # This installs the plugin for you
```

In `drillbit.toml`:

```toml
[plugins.jest-companion]
# This won't auto-update
github = "https://github.com/jackTabsCode/jest-companion/releases/download/v0.2.1/plugin.rbxm"
```

Then, you can run `drillbit` to install the plugin, and `jest-companion` to run your tests in Studio.

## Usage

This tool spins up a server that tells the Studio plugin to run tests, and sends back the results.

Run `jest-companion --help` to see the available options. Several of [jest-lua's runCLI options](https://jsdotlua.github.io/jest-lua/cli) can be set through the CLI, like `--testNamePattern` (which is why I made this tool!)

## MCP server

jest-companion can also run as an [MCP](https://modelcontextprotocol.io) server, so agents like Claude can run your tests through a tool call instead of shelling out to the CLI:

```bash
jest-companion --mcp [path]
```

This keeps the server alive and exposes two tools over stdio:

- `run_tests` — runs the tests in the connected Studio instance and returns the test output. Accepts the same runCLI options as the CLI (`testNamePattern`, `verbose`, `updateSnapshot`, …) plus an optional `projects` array to run a subset of configured projects. Any option you pass overrides the corresponding CLI default.
- `list_projects` — lists the project names configured in `jest-companion.toml`.

Roblox Studio still has to be open with the plugin installed; the MCP server just relays runs to it. A `run_tests` call waits up to `--server-timeout` seconds (default 30) for Studio to pick the run up, then up to `--run-timeout` seconds (default 300) for it to finish.

`jest-companion.toml` is reloaded for every `list_projects` and `run_tests` request, so a long-running MCP process does not keep stale project or freshness configuration. Studio's Output window is preserved by default; pass `clearStudioOutput: true` (or CLI `--clearStudioOutput true`) when a clean Studio log is specifically useful. Captured Jest output is already isolated per run.

### Multiple agents at once

Several agents can each run their own `jest-companion --mcp` process simultaneously. They share one machine-local broker on port `28861`: the first process becomes its owner, every follower submits into the same global FIFO, and Studio polls only that broker. There is no fixed agent count or round-robin polling delay. If the owner exits, a follower elects itself on the next run.

Runs carry UUIDs on every write, filesystem operation, result, and error request. Console chunks also carry sequence numbers, and completion declares the exact write count. The broker restores order and will not complete a run until every declared chunk arrives, so late output cannot leak into another run. Identical delivery retries are idempotent; a conflicting retry or a chunk outside the declared frame is rejected.

Cancelling an MCP request removes it from the FIFO. If Studio has already started the run, the plugin is notified and cancels it at the next yielding cancellation check before the broker promotes the next request. Cancellation cannot forcibly preempt Roblox code that never yields, but that run remains isolated until Studio acknowledges its termination or the run timeout expires. A plugin reload invalidates its previous polling loop through a Workspace lease.

The process that owns the broker keeps serving globally queued work after its MCP stdin closes, then drains after a short idle grace so a follower can take over cleanly. A hard kill or host failure cannot preserve this in-memory queue; a request whose response was lost may be retried and run again after a new broker is elected.

Register it with Claude Code like so:

```bash
claude mcp add jest-companion -- jest-companion --mcp /path/to/your/project
```

Or, for any MCP client, add an entry like:

```json
{
  "mcpServers": {
    "jest-companion": {
      "command": "jest-companion",
      "args": ["--mcp", "/path/to/your/project"]
    }
  }
}
```

### Compiler and Rojo freshness

Projects with a watch compiler can prevent stale Studio runs by configuring build markers and, where needed, exact Rojo script-tree checks:

```toml
[freshness]
timeout_seconds = 30

[[freshness.markers]]
file = "../../out/acc-tests/shared/__jest_companion_generation.luau"
instance = "ReplicatedStorage/acc_tests_shared/__jest_companion_generation"
status_file = "../../out/.jest-companion/acc-test-watch.status.json"
source_roots = ["src/shared", "src/server", "../../common/src/shared", "../../common/src/server"]
source_extensions = ["ts", "tsx", "json", "lua", "luau"]

[[freshness.rojo_sources]]
root = "../../out/acc-tests/shared"
studio_root = "ReplicatedStorage/acc_tests_shared"
excluded_suffixes = [".server.lua", ".server.luau", ".server.json"]
```

- `file` is relative to the jest-companion project root and must contain the exact Luau source that Rojo mounts at `instance`.
- `status_file` is required and must be outside the Rojo-mounted tree. It is the compiler's atomic statement about the exact source generation; filesystem mtimes alone are not accepted as proof of freshness.
- `source_roots` are scanned recursively in their configured order. The extension list shown above is the default; `.d.ts` is covered by `ts`. Missing roots wait for the compiler, root symlinks are rejected, and nested symlinks are skipped.
- The compiler should publish `building` before emitting, then atomically publish either `success` or `error`. A successful marker's exact contents must be `return "<generation>"\n`, matching the status generation. A current compiler error is returned immediately and its diagnostics are preserved verbatim in CLI stderr or the MCP tool result.

Status files use this schema:

```json
{
  "status": "success",
  "generation": "watch-process:42",
  "sourceDigest": "<lowercase sha256>",
  "diagnostics": ""
}
```

`building` may omit `generation` and `sourceDigest`. `success` requires both; `error` requires `sourceDigest` and may include `generation`. The digest is calculated from the current compiler inputs, so a failed status from an older edit is treated as pending instead of surfacing stale diagnostics.

To calculate source digest v1, visit each `source_roots` entry in configured order and index them from zero. Within each root, collect regular files with a configured extension, normalize relative UTF-8 paths to `/`, and sort those paths by their raw UTF-8 bytes. Skip nested symlinks. For every file, feed SHA-256 this ASCII frame followed immediately by the raw path bytes and raw file bytes:

```text
<rootIndex>:<pathByteLength>:<contentByteLength>\n<path><content>
```

Encode the final SHA-256 as lowercase hexadecimal. A root that is itself a file uses an empty relative path.

### Exact Rojo source trees

`[[freshness.rojo_sources]]` closes the race where a small generation marker can arrive in Studio before earlier, larger script updates. `root` may be a directory or a single file. For a directory, `studio_root` is its mounted container; for a single file, `studio_root` is the script instance itself. `excluded_suffixes` are case-sensitive normalized relative-path suffixes and are applied before mapping.

This check intentionally supports only a constrained subset of Rojo 7.7's default legacy mapping (`emitLegacyScripts = true`) with no custom `syncRules` affecting the configured roots:

- plain `.lua`/`.luau` -> `ModuleScript`
- `.server.lua`/`.server.luau` -> `Script`
- `.client.lua`/`.client.luau` -> `LocalScript`
- Lua/Luau `init` files -> their parent instance; `init.json` remains an `init` child
- `.json` -> Rojo 7.7 JSON ModuleScript serialization

Plugin scripts, metadata/model/project JSON, `.jsonc`, TOML/CSV/YAML middleware, and `.rbxm`/`.rbxmx` mappings are rejected. Exclude them explicitly or use a dedicated supported root. Other non-script files are ignored. The companion computes a deterministic script count and tree SHA, and the plugin compares that against the classes, paths, and exact current `Source` bytes in Studio.

The server checks filesystem freshness before queueing and again immediately before dispatch. Studio first proves that the exact marker and Rojo trees are present, receives a targeted `/started` acknowledgement, and then rechecks them immediately before invoking Jest. Only the Studio instance that passed its probe may start the run. A compiler error, missing marker, digest mismatch, stale marker, unsupported mapping, or Rojo timeout never falls through to previous successful output.

### Results and failures

MCP returns a completed test suite with `isError: false` and a `Test run PASSED` or `Test run FAILED` header. `isError: true` means the suite could not complete: configuration/build freshness errors, no matching Studio, plugin/runtime errors, cancellation, or timeout. Captured Jest output is preserved for runtime errors, cancellation, and timeout; the CLI prints the same buffered output before exiting non-zero.

## Notes

- The plugin forwards Jest's captured output, but not arbitrary Studio logs. See the Studio output for those.
- The CLI and the plugin negotiate a protocol version, so keep them on matching versions. (This release uses protocol version 4.)
