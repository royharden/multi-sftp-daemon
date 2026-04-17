# multi-sftp-daemon

> Python daemon that orchestrates N parallel WinSCP sessions to saturate per-connection-throttled SFTP endpoints with persistent state tracking, smart file batching, and retry logic.

---

## The Problem WinSCP Can't Solve On Its Own

WinSCP is excellent software, but it operates as a **single logical session**. When you script it or use its built-in queue, you get one SFTP connection doing one thing at a time. That's fine until you hit an SFTP endpoint that throttles bandwidth on a **per-connection basis** a common behavior on cloud-hosted services backed by AWS or similar infrastructure.

The symptom looks like this: you're uploading hundreds of files and the transfer rate is capped at 1–3 Mbps no matter what you do. But if you open two independent WinSCP windows simultaneously, each one gets its own 1–3 Mbps allocation. Open twenty and you get ~20× the throughput.

WinSCP has no native mechanism to:
- Spawn and manage N truly independent, concurrent SFTP processes
- Intelligently batch files across those processes based on size
- Track upload state persistently across restarts
- Retry failures with per-error-category logic (e.g. retry a timeout, don't retry a bad password)
- Watch a source folder continuously and feed new files into the pool as they appear

`multi-sftp-daemon` is a Python orchestration layer that handles all of this while still using WinSCP under the hood as the actual transfer engine.

---

## How It Works

The daemon manages a pool of up to N (configurable, default 20) parallel **micro-sessions**. Each micro-session is an independent `WinSCP.com` subprocess with its own generated script file and `.bat` wrapper. Sessions communicate their outcome back to the orchestrator via marker files (`_complete.marker` / `_failed.marker`), which avoids any fragile stdout/stderr parsing.

### Batching Strategy

Files are distributed across sessions using a bin-packing algorithm:
- Files over **2 GB** get their own dedicated session
- Smaller files are grouped into batches targeting **2–3 GB per session**, capped at **30 files per session**
- Files are sorted largest-first before packing to minimize wasted capacity

### Session Spawn Rate Limiting

Sessions are spawned with a **40-second delay** between launches. This is intentional flooding an SFTP server with 20 simultaneous connection attempts is a reliable way to get temporarily blocked. Staggering the spawns lets connections stabilize before the next one is added.

### State Tracking

All file state is persisted to a CSV-backed tracking file in the working directory. This means:
- If the daemon is stopped and restarted, it picks up exactly where it left off
- Files that were mid-upload when the daemon stopped return to `pending` on the next scan
- Completed and verified files are flagged for safe deletion

File states: `pending → queued → uploading → complete → verified`

### Error Classification and Retry Logic

When a session fails, the daemon inspects the WinSCP log to classify the error:

| Category | Retried? |
|---|---|
| Network error / timeout | Yes |
| Server closed connection | Yes |
| Transfer error | Yes |
| Authentication failure | No |
| Host key mismatch | No |
| Permission denied | No |
| Disk full / quota exceeded | No |

Retryable failures back off for **60 seconds** before re-queuing, up to a configurable maximum retry count (default 3).

---

## Requirements

- Python 3.8+
- [WinSCP](https://winscp.net/eng/download.php) installed (the `.com` command-line variant, included in standard WinSCP installs)
- Windows (the session wrapper uses `.bat` and `cmd.exe`)

---

## Installation

```
git clone https://github.com/yourusername/multi-sftp-daemon
cd multi-sftp-daemon
python multiSFTP.py init
```

`init` writes a `config.json` with all defaults. Edit it before running the daemon.

---

## Configuration

`config.json` has two sections:

### `sftp`

```json
{
  "sftp": {
    "host": "sftp.example.com",
    "port": 22,
    "username": "your_username",
    "password": "your_password",
    "private_key_path": null,
    "remote_path": "/imports",
    "hostkey_fingerprint": "",
    "keepalive_interval_seconds": 40,
    "ping_type": 1,
    "connection_timeout_seconds": 180,
    "send_buffer": 0
  }
}
```

`private_key_path` and `password` are mutually exclusive set whichever your endpoint requires. `hostkey_fingerprint` is strongly recommended to prevent `Host key wasn't verified` failures; you can grab it from WinSCP's GUI on a first manual connection.

### `operational`

```json
{
  "operational": {
    "pst_source_folder": "C:\\PST_Files",
    "working_directory": "C:\\MultiSFTP",
    "winscp_path": "C:\\Program Files (x86)\\WinSCP\\WinSCP.com",
    "session_count": 20,
    "max_retries": 3,
    "retry_delay_seconds": 30,
    "scan_interval_seconds": 60,
    "file_pattern": "*.pst",
    "log_retention_days": 30,
    "resume_support": true,
    "transfer_timeout_seconds": 3600,
    "reconnect_timeout_seconds": 120
  }
}
```

`file_pattern` supports any glob pattern `*.pst`, `*.zip`, `*.tar.gz`, etc.

---

## Commands

```
python multiSFTP.py init                          # Generate config.json
python multiSFTP.py test-connection               # Verify connectivity before running
python multiSFTP.py daemon                        # Start the upload daemon
python multiSFTP.py daemon --sessions 40          # Override session count for this run
python multiSFTP.py daemon --scan-interval 30     # Scan source folder every 30s
python multiSFTP.py status                        # Show current upload state summary
python multiSFTP.py status --show-failed          # Include failed file details
python multiSFTP.py status --show-deletable       # Show files safe to delete
```

All commands accept `--config path/to/config.json` to use an alternate config file.

---

## Use Cases

The daemon was originally built for a specific scenario: bulk-uploading nearly 1,000 PST files into **Barracuda Cloud Archiving Service** via SFTP, where the Barracuda web GUI's upload mechanism was unreliable at scale and AWS-side per-connection throttling capped each transfer at ~1–3 Mbps. Sixty parallel sessions produced roughly 60× that throughput while keeping CPU usage at saturation (~100% at that concurrency level).

It generalizes to any scenario with the same shape:

**Per-connection throttled endpoints**:Any cloud archiving, backup, or managed file transfer service that allocates bandwidth per-connection rather than per-account responds well to this pattern. More sessions = more aggregate throughput up to whatever your local CPU and NIC can sustain.

**Drop-folder integration**:Because the daemon continuously scans a source folder, it integrates cleanly into pipelines where another process is producing files. A script that converts, exports, or stages files into the watched folder will have those files picked up and uploaded without any coordination logic needed.

**Large-scale one-time migrations**:When migrating large file repositories to an SFTP endpoint, the persistent state tracker means you can run the daemon for days across reboots, interruptions, and partial failures without losing your place or re-uploading completed files.

**Audit trail requirements**:The tracking CSV and per-session WinSCP logs provide a durable record of every file, its status, when it was uploaded, and what happened if it failed,useful when you need to prove to a vendor that specific files were delivered.

**Scripted automation hooks**: The `status` command is machine-readable enough to be polled by a wrapper script checking for completion, and the tracking CSV can be queried directly for more detailed pipeline logic.

---

## Working Directory Layout

```
C:\MultiSFTP\
├── config.json
├── tracking.csv                  # Persistent state for all files
├── multiSFTP_operations.log      # Structured operational event log
├── daemon_debug.log              # Verbose debug log
├── scripts\
│   ├── session_001.txt           # Generated WinSCP script for session 1
│   ├── run_session_001.bat       # Wrapper that launches WinSCP and writes markers
│   ├── session_001_complete.marker
│   └── session_001_failed.marker
└── session_logs\
    ├── session_001.log           # WinSCP transfer log (loglevel=0)
    └── session_001_stderr.txt
```

---

## Tuning Notes

**Session count**: Start conservatively (10–15) and increase. Watch CPU usage; the bottleneck is typically WinSCP process overhead, not network. The original deployment hit ~100% CPU at 60 parallel sessions.

**Spawn delay**: The 40-second default (`SESSION_SPAWN_DELAY_SECONDS`) prevents connection storms. Reduce it only if your endpoint is known to handle rapid concurrent connection establishment well.

**Batch size limits**: `QUEUE_TARGET_MIN` (2 GB), `QUEUE_TARGET_MAX` (3 GB), and `MAX_FILES_PER_SESSION` (30) are module-level constants. Adjust them in source if your files are very small (many small files per session is fine) or very large.

**Send buffer**: `send_buffer: 0` lets WinSCP use its default. On high-latency connections, explicitly setting this (e.g. `131072`) can improve throughput.

---

## License

MIT
