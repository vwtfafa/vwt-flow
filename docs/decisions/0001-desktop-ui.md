# ADR 0001: Desktop UI framework

- Status: Accepted
- Date: 2026-12-03

## Context

VWT Flow is a Rust-first desktop download manager. The UI must work on Windows,
remain separate from the download engine, and be straightforward to build in
the existing Rust workspace.

## Decision

Use `eframe` with `egui` for the initial desktop application. Keep the UI in
`vwt-app`; keep download behavior and data types in `vwt-core`.

The current `eframe` 0.38 release is dual-licensed MIT OR Apache-2.0 and
declares Rust 1.95 as its minimum supported version. The project workspace
therefore declares Rust 1.95 or newer.

## Alternatives considered

- **Tauri:** a capable option for a web-based UI, but it introduces a web
  frontend and requires Microsoft C++ Build Tools and WebView2 on Windows.
- **Slint:** offers declarative UI markup and Rust integration, but adds a
  separate UI language and build step before the product needs them.

## Consequences

- The initial UI and application logic can stay in Rust.
- `eframe` provides a native application entry point and egui immediate-mode
  widgets for iterating on the download queue.
- The UI framework is an application-layer choice; `vwt-core` must not depend
  on it.
- Revisit this decision if accessibility requirements, UI complexity, or
  platform needs make another toolkit a better fit.

## References

- [eframe documentation](https://docs.rs/eframe/latest/eframe/)
- [eframe crate metadata and license](https://crates.io/crates/eframe)
- [Tauri prerequisites](https://v2.tauri.app/start/prerequisites/)
- [Slint Rust documentation](https://docs.rs/slint/latest/slint/)
