# Kernel ABI 2 migration (issue #34)

The migration retains all six RunnerMeld domains, their responsibilities and all existing business handlers. Python/Node/Rust use the real native client via their host language's FFI; there is no language-specific transport implementation. The published handler definitions previously used by the production v0.0.9 deployment have been restored from PR #27 and are supplied to native registration. No provider redesign is included.

## Candidate verification (Windows x64, 2026-12-30)

- Kernel mainline `0f3b79040fb8bf0a7b5f32a85d7bdbfda345cb8e`, `cargo build --locked --release --offline`; binary and library built from matched source. The candidate runtime version still says 0.0.10 (ABI major 2); 0.1.0 is not published.
- Four actual providers attached individually to a new empty isolated kernel database via native control attach. All were Active; 12 GET/settings/reconcile public messages completed. Actual Local configuration edit/restore passed. No remote credentials used in the isolated test.
- Actual Web via native Koffi and managed loopback port; all four provider settings schemas registered. Cluster Rust via native C ABI, all four providers registered with it. All six domains Active, zero restarts, Web overview complete, four providers online, Cluster ready, five settings groups usable, history endpoint valid.
- Rust `cargo test --locked --offline`: 52 passed; release build passed. Node `npm test`: 19 passed. Python provider suite 102 passed; deployment tests 7 passed. New real ABI2 instance smoke 2/2 passed. Full Python discovery: 171 total, 170 passed and one legacy fixture skipped; independent Linux verification remains pending. The legacy A01 suite uses a retired HTTP Kernel/old SDK fixture and is not the new ABI acceptance.
- Old database schema differs in Kernel system tables (logging lifecycle/causal fields, assembly and associations), although all six business table schemas match. New DB rehearsal copied 1,875 records across six business tables (including zero Web records), each of all eight fields exactly equal, integrity_check ok. Real new Kernel opens it without assembling production domains; public StorageQuery returned the exact same business rows. Old database and its WAL remain untouched. The transfer is a one-time offline maintenance operation, not a persistent migration mechanism or product domain.

## Completion gate

Keep this PR draft until native Linux verification, the deployment path, all applicable tests and review finish. The production cutover is separate from authorizing merge; use an idle boundary, preserve the original database and runtime, copy the latest business records once, and never run two active controllers against the same providers or Gitea. The ABI2 build requires a local matching runtime until the new public Kernel release is available. #97 is independently in progress; recheck the latest merged Kernel baseline before final cutover.

## Dual-platform and real workflow verification (16:03 UTC+8)

Code under test: `074b65f83b5df02e16f9be611761f48178b34578`. All three ABI binding Git blobs were hash-compared to the native Debian source files; exact match. Additional callback fixes release FFI outputs on the blocking worker and convert panicking Rust handler tasks to failed completion instead of leaving a deferred call unfinished.

| Test | Windows x64 | Native Debian x64 |
|---|---:|---:|
| Rust Cluster (`cargo test --locked`, native ABI adapter) | 52/52 | 52/52 |
| Node Web (`npm test`) | 19/19 | 19/19 |
| Python full discovery incl. real ABI2 instance tests | 170 passed, 1 legacy skip | 169 passed, 2 skips |
| Matched Kernel and Cluster release builds | passed | passed |
| Actual six-domain startup / real public API / Web groups | passed | passed |

The two Debian skips are the explicitly retired legacy HTTP fixture (same skip on Windows) and Windows alternate-identity-only test. Neither is an ABI2 runtime assertion. Debian was native Linux, not WSL. The first offline dependency resolution could not find `libloading`; normal Cargo dependency fetch succeeded and locked tests/build passed. Node Koffi 2.16.4. Windows new `runnermeld deploy --kernel-runtime ... --prepare-only` from a separate checkout prepared dependency environments and all 6 individual process specs passed Kernel constitution checks. Actual CLI native supervisor startup on an unused port brought all six Active and Web projected all 4 providers and 5 settings groups. Initial prepare against a checkout with Web already running failed with a locked Koffi binary; a fresh checkout succeeded without touching the live instance.

### Actual isolated Gitea jobs (not mocked)

On Windows: fresh, loopback-only Gitea 1.27.3 test instance with a separate private repo and generated test-only credentials. Actual RunnerMeld ABI2 Cluster + Local Provider + native Windows act_runner 0.2.13 and existing verified Local supervisor. All cloud providers disabled in this test fixture. Two simple jobs (`windows-x64`) ran natively with exact Gitea terminal conclusions `success`, both provider resources released/exited with cleanup complete, allocations closed and cleanup_pending=false; Gitea retained zero runner registrations. First job was driven by explicit reconciliation without a webhook; job success/release verified but no history claim. Second job used a real signed Gitea system webhook (workflow_run and workflow_job), no manual reconciliation; automatic provisioning and job terminal/release records appeared in actual Web history (`completed/success/released`). Busy/creating/releasing all zero. This proves the end-to-end local route and event-driven path on the new ABI, not execution on the three external vendor accounts. No production job, data or credential was used in this isolated fixture.

The original production configuration, domain resource boundaries and scheduler policy stay unchanged. Final production switch must use all current live process specs including managed Web and Local resident ports, and a new DB created from the compatible Kernel's schema and a final read-only consistent snapshot of all business records. The old v0.0.9 runtime/database/logs remain intact for rollback. A separate production merge authorization is required.
