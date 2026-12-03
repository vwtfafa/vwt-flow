# VWT Flow MVP

## First release

The first usable release targets direct HTTP and HTTPS downloads on Windows
10 and later. It is a desktop application with a Rust download engine that
can also be tested independently of the user interface.

The MVP is intentionally limited to individual files and a local download
queue. Torrent support, host-specific integrations, browser integration, and
archive extraction are out of scope.

## User flows

1. Paste an HTTP or HTTPS URL into the app and choose a destination.
2. Add the file to the queue and see its status and transfer progress.
3. Pause, resume, or cancel an active download.
4. Close and reopen the app without losing queued or completed items.
5. Retry a failed download and see a useful explanation if it fails again.

## Download states

- `Queued`: accepted and waiting for an available worker.
- `Probing`: checking the server response and whether range requests are supported.
- `Downloading`: transferring bytes to a temporary file.
- `Paused`: stopped by the user and eligible to resume.
- `Completed`: finished and moved to its final destination.
- `Failed`: stopped after an error; the reason is retained for the user.
- `Cancelled`: explicitly stopped by the user.

Only downloads whose server supports byte ranges may resume from their previous
offset. If a partial transfer cannot safely resume, restart it rather than
append bytes to an invalid file.

## Storage and error handling

- Default download destination: the current user's Downloads folder.
- Queue and settings: a versioned SQLite database in the per-user application
  data directory.
- Partial files: stored beside their final destination so finalization can use
  a same-volume rename.
- Never report a download as complete until the response and destination file
  have been finalized successfully.
- Show actionable network and filesystem errors; do not silently discard failed
  queue updates or expose credentials in error messages.

## Initial engineering conventions

- Keep UI code in `vwt-app` and download/domain behavior in `vwt-core`.
- Keep dependencies in the crate that uses them and commit `Cargo.lock`.
- Add focused tests for new behavior, especially resume and restart recovery.
- Require formatting, Clippy with warnings denied, and workspace tests in CI.
- Start with Windows 10 and later as the supported desktop target; Linux CI is
  a portability check, not a first-release support promise.
