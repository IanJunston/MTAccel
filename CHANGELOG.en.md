# Changelog

All notable changes to this project are documented here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and versions follow
[Semantic Versioning](https://semver.org/).

Categories: `Added` / `Changed` / `Fixed` / `Removed` / `Security` / `Docs`.
Day-to-day changes go under `[Unreleased]`; on release, turn it into
`[x.y.z] - YYYY-MM-DD` and open a fresh empty `[Unreleased]`.

[中文](CHANGELOG.md) | [English](CHANGELOG.en.md)

## [Unreleased]

<!-- Append changes for the next release here -->

### Changed

- Repository housekeeping: removed local build caches (`rust/target`, PyInstaller `build/`, Gradle `.gradle/`, `__pycache__`); upload preview drops from 2.4 GB / 5352 files to about 0.5 MB / 69 files (ignored `dist/` and `.git/` excluded). No functional change to 0.3.0.

## [0.3.0] - 2026-12-14

### Added

- Rust rewrite of the desktop engine, local web server and CLI: a single ~2.7 MB exe with no Python/aiohttp runtime; HTTP endpoints, SSE event protocol and HTML panel stay unchanged
- Rust parity for Range chunks / single-stream fallback / resume / token-bucket limit / whole-file hash / CookieJar / insecure TLS / live config
- Release build uses LTO + strip; `build.rs` embeds the icon and version info
- Rust unit tests (planner, resume compatibility, token bucket, hash, filenames, Content-Disposition)

### Fixed

- Rate limiting was ignored in single-stream mode (servers without Range support)
- Stopping a single-stream download was reported as an error (`StopRequested`); it now pauses and keeps the `.part` file
- Token bucket could hang forever when the rate limit was lower than the 256KB read size
- Panel hash verification accepts `sha256:` / `md5:` prefixes, infers the algorithm from digest length, and reports a clear message on length mismatch
- A finished download could show "100% but 16/20MB"; the final progress is now emitted and corrected with the total size
- The engine and the panel no longer push the same error twice
- Stopping during probing now cancels immediately instead of waiting for the DNS/connect timeout
- Average speed after a resume only counts bytes downloaded in the current session
- When the URL has no filename, the real `Content-Disposition` filename is used instead of always saving as `download.bin`
- SSE reconnects no longer replay the entire history, preventing speed-chart jumps and duplicate strategy rows
- Chunk responses now validate the `Content-Range` start offset so misaligned data cannot be written
- Ctrl+C on Windows now runs the cleanup path instead of interrupting the server

### Changed

- Panel redesign: task-info card (link / save path / content type / ETag / chunk plan / verification / elapsed), probe results as capability chips, speed chart with axis and rate-limit line, chunk map with four-state counts
- New recent-downloads list, persistent error banner, concurrency / speed-limit presets, clipboard paste, drag-and-drop links, copy-link button
- Concurrency / speed limit / "ignore certificate errors" are remembered in `localStorage`
- Finished stats are completed to 100%, ETA resets to zero, and `Esc` requests a stop
- Relative output paths are constrained to the download directory; auto-detected filenames are sanitized for Windows
- Small files are no longer forced into 4MB chunks; they use one chunk equal to the file size, making the plan and progress accurate

## [0.2.0] - 2026-11-27

### Added

- Android tablet app: Kotlin engine + embedded local panel server + foreground download service, sharing the same HTML panel as desktop
- Actionable message when HTTPS certificate validation fails, plus an "ignore certificate errors" switch

### Fixed

- Share links that require an anonymous login: detect the login page and parse the real filename
- `HEAD` blocked by a CDN (404/405) is no longer misreported as "server does not support downloads"
- Android: finished files land in the system Downloads folder on all Android versions

### Docs

- README now explains login-gated share links and how to paste a Cookie header

## [0.1.0] - 2026-11-26

### Added

- Initial release: self-tuning multi-threaded engine (probe → plan → ramp-up → steady-state AIMD → finish)
- Probe: `HEAD` for length plus a Range probe to confirm real range support, measuring single-connection baseline and ETag
- Dynamic chunk queue where workers grab the next chunk, avoiding a slow chunk stalling the job
- Resume: `.part` + `.part.json` validated on size / chunk_size / etag / last_modified
- Rate limiting (token bucket) and optional whole-file hash verification (md5 / sha1 / sha256)
- Single-file HTML panel fed by 9 SSE event types
- CLI (rich) with custom request headers
- Mock origin server and self-contained engine/panel tests
