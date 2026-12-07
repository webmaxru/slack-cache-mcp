# Silent scheduled tasks (Windows)

Canonical copies of the per-user scheduled-task scripts live in `packaging/scripts/`.
Deploy by copying them to `%LOCALAPPDATA%\slackcache\scripts\`. When deployed outside the
checkout, either set `SLACKCACHE_REPO` or write the checkout path on one line to
`%LOCALAPPDATA%\slackcache\scripts\repo-path.txt` (optionally `SLACKCACHE_UV` for `uv.exe`).

## Tasks and scripts

| Task | Action |
| --- | --- |
| `slackcache-daemon` | `wscript.exe daemon-silent.vbs` (written by `slackcache task install`) |
| `slackcache-sync-pull` | `sync-pull.ps1` |
| `slackcache-evening-push` | `evening-snapshot-push.ps1` |
| `slackcache-weekly-pull` | `weekly-pull-note.ps1` |

All `uv` launches go through `invoke-silent.ps1` (`CreateNoWindow`) and always use
`uv run --frozen --no-sync --directory <repo> ...`, so a scheduled run never rewrites
`uv.lock` or `.venv`. Install or update dependencies explicitly with `uv sync --frozen`.

## stop-all / start-all

`stop-all.ps1` disables the four tasks (so the daemon's 5-minute repetition cannot respawn
mid-sweep), stops any that are `Running`, waits for them to leave `Running`, then reaps leftovers.
`Stop-ScheduledTask` ends only the task's top-level process (`wscript` / `powershell`); the
console-subsystem children (`slackcache.exe`, both `python.exe`, their `conhost.exe`) survive
and keep running detached, still holding the archive and `.venv` open. `start-all.ps1` re-enables.

The sweep (`stop-orphans.ps1`) only targets this product:

- command-line tokens equal to this checkout's `.venv\Scripts\slackcache[.exe]` (exact path);
- `uv.exe` launches whose `--directory` is exactly this checkout and whose command is `slackcache`;
- `wscript.exe` running `daemon-silent.vbs` from the exact scripts directory (the checkout's
  `packaging\scripts` or `%LOCALAPPDATA%\slackcache\scripts`), so another installation's launcher is ignored;
- `powershell.exe` running one of the known scripts by exact path from those directories;
- plus descendants, each edge checked against creation times so a reused parent PID cannot pull
  in unrelated processes (the VBS-spawned hidden PowerShell carries only an encoded command).

It never touches unrelated Python, itself, or its own ancestors. Matching is operand-aware:
`wscript` script operand (after `//` options), PowerShell `-File` target, and `uv run`'s own
`--directory` / command (not application args). Processes are stopped leaf-first. Each kill
pins a native process handle, re-queries `Win32_Process.CreationDate` for that PID, and
requires an exact tick match with the snapshot; a PID reused during shutdown is skipped
(`changed`) instead of killed. After the sweep, both the original targets (by PID + creation
time) and a fresh kill-list scan are checked; exit code is `2` if anything survives. Outcomes
are logged to `%LOCALAPPDATA%\slackcache\logs\ops-control.log`.

`invoke-silent.ps1` streams stdout/stderr via .NET `DataReceived` handlers into the task log
(no unbounded `ReadToEnd` buffer; handlers do not depend on the PowerShell event queue) and
returns nonzero if `uv`/the child cannot start.

`slackcache mcp` trees belong to the MCP client (Cursor) and are kept by default. They are
stopped only with `-IncludeMcp`, or when the tree is truly orphaned (its parent process is gone or
its PID was reused). Use `-DryRun` to list what would be stopped.

`start-all.ps1` enables the four tasks and starts the baseline (`slackcache-daemon`,
`slackcache-sync-pull`).
