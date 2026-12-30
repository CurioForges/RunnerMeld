# RunnerMeld Web domain identity (#36)

## Scope
The domain is now `runnermeld_web`, including its source directory, boot specs, native registration, declared contracts, Cluster/Provider addressed requests and lifecycle checks. No alias for `web` was introduced. HTTP routes, address and port, provider behavior, state ownership and scheduling are unchanged. The legacy one-time business record transfer excludes the stateless Web, and fails if its source has unexpected Web-owned records; production `store_web` has zero rows. Existing logs and audit remain historical.

## Verification (2026-12-30, source 6ae7494d5f1fb4d37a69409dbee4b54fadb40c1e)
Kernel runtime and native client from `0f3b79040fb8bf0a7b5f32a85d7bdbfda345cb8e` on both native platforms.

| Verification | Windows x64 | Native Debian x64 |
|---|---:|---:|
| `cargo test --locked --offline --manifest-path src/cluster/Cargo.toml --quiet` | 52/52 | 52/52 |
| `cargo build --locked --offline --release --manifest-path src/cluster/Cargo.toml` | passed | passed |
| `npm ci --offline --ignore-scripts --no-audit --no-fund` + `npm test` in `src/runnermeld_web` | 19/19 | 19/19 |
| `PYTHONPATH=src python -m unittest discover -s tests -p 'test_*.py'` with actual native ABI instance env | 171/172, 1 skip | 170/172, 2 skips |
| Actual six native domains, all active; public `runnermeld_web.get_info` and actual HTTP overview, settings, history; config edit/read/restore | passed | passed |

Both test instances exited with code 0. The legacy retired HTTP fixture remains skipped on both; Windows-only registration skip on Debian. Provider peer-link regression explicitly starts with both `web` and `runnermeld_web` online and asserts only the renamed domain receives registration. Actual registry contains exactly six intended domains including `runnermeld_web`, all four provider settings and Cluster register; the real `GetWebInfo` result uses the new identity. No vendor account or production job was exercised in this rename-only change. CNB package workflow x64/arm64 passed on code commit. Actual Atelier integration is a separate later task, not claimed here.

Production rollout after approval: retain the running ABI2 kernel and DB; update Cluster and four provider process specs to the new code via the existing lifecycle API at an idle boundary, retire the legacy `web` managed spec and attach `runnermeld_web` with the same Web port. Verify all six active, existing history and five settings groups, resident worker connectivity, and no remaining `web` managed domain. Do not attach Atelier domains as part of this task.
