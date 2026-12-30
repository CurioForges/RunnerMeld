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
