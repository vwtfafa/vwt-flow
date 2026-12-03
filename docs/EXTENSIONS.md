# Link Resolver Extension Point

## Status

This document defines the planned boundary for host-specific link resolvers.
The current application accepts direct HTTP(S) URLs only; it does not load
third-party plugins or implement any host-specific integrations.

## Resolver contract

A resolver receives a URL supplied by the user and, when supported, returns
one or more direct downloads:

```rust
pub struct ResolvedDownload {
    pub url: String,
    pub suggested_filename: Option<String>,
    pub sha256: Option<String>,
}

pub trait LinkResolver {
    fn id(&self) -> &'static str;
    fn supports(&self, url: &str) -> bool;
    fn resolve(&self, url: &str) -> Result<Vec<ResolvedDownload>, ResolveError>;
}
```

This is a design contract, not a published Rust API. Resolved links must pass
the same HTTP(S) URL validation and download protections as manually entered
links. The queue remains responsible for destination selection, persistence,
progress, retries, and file verification.

## Safety and compatibility requirements

- Integrations must use documented service APIs and comply with the service's
  terms and access controls.
- Resolvers must not bypass authentication, access controls, rate limits, or
  other service restrictions.
- Do not put credentials in URLs or include tokens, cookies, or other secrets
  in logs or user-visible errors.
- Network requests must use bounded timeouts and return actionable errors.
- Integrations are planned as explicitly registered application code. VWT Flow
  will not download or execute arbitrary plugin code.
- Service-specific authentication, browser-cookie access, and dynamic plugin
  loading are outside the current MVP.

## Adding an integration

Before implementation, document the service's supported link formats, API
permissions, authentication requirements, and failure modes. Keep each
resolver isolated from the generic HTTP(S) downloader, and add tests for URL
matching, safe resolution, and rejection of unsupported or unauthorized
requests.
