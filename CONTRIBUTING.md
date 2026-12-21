# Contributing Guidelines

Thank you for considering contributing to `opencode-ip-rotator`. Please read
through these guidelines to maintain project quality.

## Code Style & Standards

- **Rust:** Format with `cargo fmt --all` and keep `cargo test --all-targets`
  warning-free. Prefer idiomatic, readable code with clear error context.
- **API compatibility:** Preserve the existing HTTP endpoints, error formats
  (`{"detail": "..."}` for local route errors, OpenAI-style `{"error": {...}}`
  for upstream errors), environment variables, CLI modes, and dashboard
  behavior unless a change is intentional and documented.
- **Logging:** Log failures with context via `tracing` instead of silently
  dropping errors. Do not log secrets such as `ROTATOR_TOKEN`.
- **Transport:** Build HTTPS clients through `ClientFactory` so the pinned TLS
  1.2 / HTTP/1.1 configuration and proxy handling remain consistent. Do not add
  automatic decompression to upstream clients (SSE pass-through relies on raw
  bytes).
- **Microservices integrity:** Maintain the separation between the proxy
  server (request handling, shaping, metrics) and the WARP rotator service
  (WARP daemon, rotation, control API).

## Submitting Pull Requests

1. Fork the repository and create a feature branch from `master`.
2. Make your changes and verify locally:
   ```bash
   cargo fmt --all -- --check
   cargo test --all-targets
   cargo build --release --locked
   docker compose config
   ```
3. For behavior changes, add or update tests under `tests/` (and run the smoke
   test with `cargo run --release --bin smoke-test` against a running instance
   when relevant).
4. Commit with concise, descriptive messages (e.g. `feat: add retry backoff
   logic`, `fix: resolve SQLite lock issue`).
5. Submit a Pull Request targeting the `master` branch with a summary of the
   change and how it was tested.

## Security & Confidentiality

- Do not commit local environment files, SQLite databases (`.db`), proxy lists
  (`proxies.txt`), or private API keys/tokens.
- Ensure `.gitignore` rules are respected before pushing.
