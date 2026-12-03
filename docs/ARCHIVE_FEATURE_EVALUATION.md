# Optional Archive Feature Evaluation

Evaluated on 2026-12-03. No archive dependency has been added.

## Candidate

The [`zip` crate](https://crates.io/crates/zip) is the initial ZIP inspection
candidate. At evaluation time, version 9.9.0 was current, declared MIT licensing,
required Rust 1.89, and was maintained at [zip-rs/zip2](https://github.com/zip-rs/zip2).
The `ZipFile::enclosed_name` API rejects absolute paths and paths that escape
the extraction root.

This evaluation covers ZIP only. It does not select a general archive framework
or add support for RAR, 7z, or other formats.

## Recommendation

Keep archive handling out of the automatic download path and defer extraction
until there is a concrete user flow. If added, begin with read-only archive
listing and explicit user-triggered extraction.

Extraction must enforce destination containment, reject unsafe paths and
symlinks, avoid overwriting existing files, and impose limits on entry count,
expanded bytes, per-entry size, and processing time. Errors for encrypted,
unsupported, or malformed entries must be visible. A library path-safety helper
is necessary but not sufficient protection against archive bombs or filesystem
races.

## Sources

- [`zip` on crates.io](https://crates.io/crates/zip)
- [`zip` 9.9.0 safe-path API documentation](https://docs.rs/zip/9.9.0/zip/read/struct.ZipFile.html#method.enclosed_name)
- [Current `zip2` repository](https://github.com/zip-rs/zip2)
