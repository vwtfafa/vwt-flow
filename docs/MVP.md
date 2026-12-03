# VWT Flow MVP

## First release

The first usable release targets direct HTTP and HTTPS downloads on Windows
10 and later. It is a desktop application with a Rust download engine that
can also be tested independently of the user interface.

The MVP is intentionally limited to individual files and a local download
queue. Torrent support, host-specific integrations, browser integration, and
archive extraction are out of scope.

## User flows

1. Paste an HTTP or HTTPS URL into the app, optionally enter a trusted SHA-256
   checksum, and choose a destination.
2. Add the file to the queue and see its status and transfer progress.
3. Pause, resume, or cancel an active download.
4. Close and reopen the app without losing queued or completed items.
5. Retry a failed download and see a useful explanation if it fails again.
6. Configure concurrent downloads, automatic retries, and an optional global
   bandwidth limit.

## Download states

- `Queued`: accepted and waiting for an available worker.
- `Downloading`: transferring bytes to a temporary file.
- `Paused`: stopped by the user and eligible to resume.
- `Completed`: finished and moved to its final destination.
- `Failed`: stopped after an error; the reason is retained for the user.
- `Cancelled`: explicitly stopped by the user.

Downloads resume from their previous offset when the server supports byte
ranges. If the server ignores a range request or returns an invalid range,
restart the partial transfer instead of appending to invalid data.

## Storage and error handling

- Download destination: selected by the user for each queued file.
- Queue and settings: a versioned SQLite database in the per-user application
  data directory.
- Partial files: stored beside their final destination; existing destination
  files are never overwritten.
- SHA-256: optional; a provided checksum must match before the file is finalized.
- Bandwidth limit: global across active downloads; zero means unlimited.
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
