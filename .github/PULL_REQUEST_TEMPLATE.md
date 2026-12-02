## Summary

<!-- Describe what this PR changes and why. -->

## Verification

- [ ] `cargo fmt --all -- --check` passed
- [ ] `cargo clippy --locked --all-targets -- -D warnings` passed
- [ ] `cargo test --locked` passed (note any PostgreSQL integration tests run)

## Checklist

- [ ] Changes preserve `self_hosted` mode with zero external billing or IdP dependencies.
- [ ] Database schema changes include reversible or forward-safe SQL migrations under `migrations/`.
- [ ] No secrets, tokens, or private deployment values are included.
- [ ] Commits are signed off (`git commit -s`) under `AGPL-3.0-only`.
