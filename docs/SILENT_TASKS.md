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

`stop-all.ps1` stops the four tasks, waits for them to leave `Running`, then reaps leftovers.
`Stop-ScheduledTask` ends only the task's top-level process (`wscript` / `powershell`); the
console-subsystem children (`slackcache.exe`, both `python.exe`, their `conhost.exe`) survive
and keep running detached, still holding the archive and `.venv` open.

The sweep (`stop-orphans.ps1`) only targets this product:

- command lines containing this checkout's `.venv\Scripts\slackcache*`;
- `uv.exe` launches of `slackcache` with `--directory <repo>`;
- `wscript.exe` running `daemon-silent.vbs`;
- `powershell.exe` running one of the known scripts from the scripts directory;
- plus every descendant of those (the VBS-spawned hidden PowerShell carries only an encoded command).

It never touches unrelated Python, itself, or its own ancestors. Processes are stopped
leaf-first with `Stop-Process`, outcomes are logged to `%LOCALAPPDATA%\slackcache\logs\ops-control.log`,
and the exit code is `2` if anything survives.

`slackcache mcp` trees belong to the MCP client (Cursor) and are kept by default. They are
stopped only with `-IncludeMcp`, or when the tree is truly orphaned (its parent process is gone or
its PID was reused). Use `-DryRun` to list what would be stopped.

`start-all.ps1` enables the four tasks and starts the baseline (`slackcache-daemon`,
`slackcache-sync-pull`).
