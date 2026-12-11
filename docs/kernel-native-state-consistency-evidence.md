# PR #24 implementation evidence

## Reproduction and boundaries

- Baseline RunnerMeld: `a679d0c`; plan commit `1ab3ef4`. The Local provider is the existing native one-shot implementation, **not** the resident Debian worker from PR #23.
- Disposable Linux x64 Kernel release v0.0.6 (`f016c094eb7466519686c937512dcd9535f86411a90268247e0e3e1befa27d03` runtime archive), bundled Python/Rust/Node SDKs 0.0.6, isolated loopback Gitea CE 28.3.0 and act_runner 0.6.1. No public workflow, live DB, 8796 restart or cloud resource operation.
- `tests/probe_cluster_ce_windows.py --sdk-node … --burst20` first warms up the test harness with one job, then runs 20 ten-second jobs via signed Gitea events without a manual reconcile. It samples the genuine Web Overview HTTP response and independently checks both authoritative ledgers and the exact identities at teardown. One run per code point is directional, not a throughput guarantee. The fixture is not equivalent to run #505.
- `tests/probe_kernel_query_baseline.py` seeds the Kernel using the released Python SDK and repeats each query nine times, before and after an offline Kernel index rebuild. Reported JSON bytes are compact re-serialized SDK payload bytes, not a packet capture. SDK default limit 500 proved on 520 records, with no total/completion marker. An explicit full limit returned all 520. Filter matches `params` as well as `data`; absent and explicit null differ. An unmounted provider's ledger remains readable.

## Measurements

| Native 20-job comparison | Baseline | First correction |
|---|---:|---:|
| Successful jobs and exact native identities cleaned | 20 / 20 | 20 / 20 |
| Sampled maximum simultaneous jobs / occupied slots | 4 / 4 | 4 / 4 |
| Distinct allocations sampled as unknown | 14 | 10 |
| Incomplete Overview samples | 2 / 52 | 4 / 54 |
| Overview p50 / p95 | 424.1 / 659.9 ms | 353.3 / 583.1 ms |
| Push through full cleanup | 85.7 s | 84.7 s |

The remaining unknowns and incomplete results are not failures of the counter: the patch does not infer `busy` from an unconfirmed identity, and it does not claim a cross-domain transaction.

| StorageQuery: history / live | Full rows / bytes | Filtered rows / bytes | Filter p50 / p95 before → after indexes |
|---|---:|---:|---:|
| 100 / 20 | 120 / 53,027 | 20 / 8,826 | 7.17 / 7.66 → 6.76 / 7.23 ms |
| 1,000 / 20 | 1,020 / 456,948 | 20 / 8,946 | 10.71 / 11.40 → 6.99 / 7.45 ms |
| 10,000 / 20 | 10,020 / 4,549,069 | 20 / 9,066 | 31.90 / 39.82 → 7.34 / 10.37 ms |
| 100 / 0 | 100 / 43,647 | 0 / 46 | 6.63 / 6.92 → 6.09 / 6.64 ms |
| 1,000 / 0 | 1,000 / 442,048 | 0 / 46 | 9.63 / 10.81 → 6.16 / 6.61 ms |
| 10,000 / 0 | 10,000 / 4,480,049 | 0 / 46 | 31.29 / 49.12 → 5.75 / 9.21 ms |

For 10,000 / 20 the full-read p50 was 1,758.05 ms before and 1,759.23 ms after. The same sample's primary-key query was 5.47 / 6.73 ms before and 5.72 / 5.94 ms after (one ~499-byte row). The rebuild created expression indexes on the seen top-level fields; timing is a candidate-path benchmark, not proof that every production query uses an index. **No production index maintenance was run.**

## What's done, and what it does not prove

- Web: an actual inline-script regression hit 101 concurrent reads from 100 invalidations plus the initial request. The fixed page has one in flight, at most one follow-up for that burst, a new read on SSE reconnect, and explicit stale content after failure. A late settings response cannot reset a dirty draft.
- Cluster: matrix no longer rereads each resource already loaded by supply validation. It uses the same identity-checked records and the same Runner observation for the matrix and jobs; historical allocations absent from this read still fall back to primary-key reads. Duplicate or mismatched phases are rejected; valid pre-submit reservations and authorized starts without an identity show Creating, not Busy.
- Web keeps exact referenced, durable resources and cleanup obligations visible when a provider or Cluster is offline. Live capacity and last-known resource facts are different; independent KPI groups no longer all become unknown on an unrelated failure.
- Publication: unchanged spec rows are no longer rewritten during unrelated changes. A deliberate partial-publish probe reproduced a new resource and old quota on the released Kernel with identical Meta reads both before and after. The optimization narrows the write window; **it is not an atomic publication guarantee**.
- Not yet accepted: full publication-fault recovery, authoritative low-cost active reads without losing future/malformed states, full live/independent history-query separation, full four-provider fault matrix, and the PR #23 resident-worker suite. Full-scan validation and accurate latest history are deliberately retained until equivalent semantics have been demonstrated.

## Additional checks

- A second revision of the native comparison (using shared resource, observation and job reads, before the final test-only edits and publication delta) also passed 20/20 with 20 exact identities gone; peak running/occupied 4/4, 85.1 s including cleanup, 11 allocations sampled unknown and 1 incomplete Overview sample out of 54. Overview p50/p95 was 327.4/668.6 ms. The p95 result did not reproduce an improvement, so no p95 claim is made.
- With the publication delta applied, the native withdrawal fixture canceled the queued job after reservation, deliberately dropped the create receipt, registered no Runner and recovered the one exact slot. The existing four-slot T23 fixture restarted both the isolated Local and Cluster domain processes: three claimed jobs finished, the cancelled fourth withdrew, and all four allocations closed. This is not PR #23 resident-worker recovery.
- Rust Cluster: 38 tests passed. Web: 15 tests passed. Python with published SDK and declared dependencies: 161 passed, 1 skipped, 546 subtests. The Python fixture now correctly excludes the CLI package, which is not a mounted domain.

- A real Kernel/Gitea lifecycle followed by a deliberately malformed second provider showed only that provider as unavailable; the independently validated Local slots stayed visible. Only the allocator now reads quota for ranking; the matrix no longer fetches the quota Web already obtains directly.

## Burst race found after 691266b

One isolated candidate run completed all 20 jobs and had no orphaned Runner, but failed the stricter allocation check: after the warm-up, **23 allocations for 20 jobs**. Two extra reservations had never authorized create; the third created a Local resource and withdrew it before starting a Runner. The exact status was `allocation_demand_unverified` during the first batch. From the signed Gitea deliveries, all 20 `workflow_job.in_progress` events carried a positive Runner ID.

A job can appear in both separately read queue and in-progress lists when it is claimed between the reads. The retry test reproduces this interleaving deterministically; repeated conflicts still fail closed. Main reconciliation and pre-start now use the same strict read helper. Only a cross-list overlap gets one complete reread; no filter is loosened, no rows are silently removed, and there is no new polling. Without instrumentation on the original responses, the exact reason for the one live pre-start failure remains unproven. The 20-job fixture now fails promptly on extra already-returned allocations instead of waiting 15 minutes.

The revised reading path passed the deterministic transition test and a fresh isolated 20-job run: exactly 20 allocations / 20 resources after warm-up, all 20 jobs succeeded and all 20 temporary native identities were automatically removed, with peak sampled running and occupied both four. Time through cleanup was 85.1 s. Of 53 Overview samples, six were incomplete and 12 allocations still appeared unknown at least once. Overview p50/p95: 387.4 / 559.1 ms. The verified admission regression is distinct from the remaining publication/display gaps. Rust Cluster: 39 passed.

## Job facts and partially published supply

The signed `workflow_job.in_progress` and `completed` events now update the same Kernel record keyed by allocation. A start requires a positive job ID, the exact Gitea instance, generated Runner name and numeric ID, and a real start timestamp within the allocation. A provisional record is not displayed until Cluster has confirmed the numeric ID. A late start cannot rewind a completed record; completion with omitted display details still proves the job ended. An exact idle/offline Runner observation is not overridden by start evidence. The scheduler and host-stop path still distinguish terminal evidence from a start event.

The intermediate candidate completed 20/20, with all 20 execution states sampled and all 20 identities removed. Unknowns fell from 12 to 7 in that run: five had a confirmed registration and the Provider's explicit `start_authorized` phase; two had no daemon phase in the projection. For the second candidate, Cluster reports Creating while the owned resource still explicitly says `start_authorized` and no more specific Runner fact exists. A well-formed owned resource row remains available for display if independently published aggregate counts disagree. Malformed or duplicate rows are not accepted and mixed supply remains unusable for scheduling. No new state store, polling loop, or Web fallback label was added.

Tests: Cluster Rust 40/40 and Web Node 15/15. Native Gitea CE / Local Linux, published Kernel/SDK v0.0.6. This iteration does not establish atomic cross-record publication, reduce strict allocator scans, or certify PR #23 or the four-provider matrix.

The second candidate completed **20/20 jobs, 20 exact allocations, 20 exact automatic Runner removals**, 4/4 peak sampled running/occupied, and 89.9 seconds through cleanup. The matrix sampled Busy for all 20 allocations. One of 20 appeared Unknown in at least one sample (`registered/running`: Provider daemon running is not proof that the Gitea job has started). Two of 55 Overview samples were incomplete; p50/p95 339.7/605.8 ms. The malformed second-provider fault also passed: Local remained visible and the invalid provider did not contribute slots. These are individual runs, not a guarantee of zero future unknown samples or lower latency.

A separate native T23 restart run on the same candidate passed: three claimed jobs finished after restarting the isolated Local and Cluster domains; the fourth queued job was cancelled, its idle Runner exited via SIGTERM, and all four allocations closed.

## K05: scope frequent Overview refreshes to active data

The default `GET /api/overview` still returns the full view (including the newest history, after sorting by the provider's update time). `?scope=live` skips the three history reads per active provider, leaves archived references out of the Cluster job lookup, and does not call QueryLogs. It preserves the same runtime discovery, active and last-known resources, cleanup obligations, quota, and matrix checks. The Web service stays stateless; the browser only keeps the most recently rendered archive. The Web service identifies archived cards and translates invalidation hints; the browser does not infer a card's state from the hint.

Resource and signed job events flag history updates from the owning domain after its existing write. Active-only notifications use the live scope; terminal changes, manual refresh and reconnect request the full view. A complete live refresh that observes a previously active resource disappear also requests the full view, even if its terminal notification was lost. An old or unrecognized hint remains conservative. No polling, capacity checks or new datastore were added. Failed history reads do not block active reads or force each active notification to reread history.

Actual HTTP measurements on the released Kernel/SDK v0.0.6 with an isolated provider seeded through native StorageInsert. Alternating seven samples per scope after each seed, one resource from the Local warm-up in the historical list. Full returned the correct newest rows beyond the default storage result limit; live returned no archive or logs. Results include all still-required Cluster validation:

| Settled synthetic rows | Full p50 / max ms | Live p50 / max ms | Max HTTP body, full / live |
|---:|---:|---:|---:|
| 100 | 231.8 / 282.7 | 184.9 / 200.8 | 24,482 / 3,038 B |
| 1,000 | 666.0 / 700.5 | 429.9 / 458.8 | 24,482 / 3,038 B |
| 10,000 | 5,126.2 / 5,288.1 | 2,906.5 / 2,959.1 | 24,482 / 3,038 B |

This is not a constant-time active query: the Cluster still validates the entire Provider Resource category and open-allocation evidence. The 10,000-row live request still took about 2.9 seconds. Removing that scan requires evidence that missing, duplicated and otherwise invalid live facts remain fail-closed, including cross-record publication faults. The full scope also still scans history to return the actual latest results, because limiting the Kernel's creation-ordered query would silently change what “latest” means.

A separate native Gitea burst on the final notification implementation passed: 140 typed SSE hints were observed, including both active- and archive-affecting hints emitted by Local and by Cluster. All 20 tasks completed with 20 exact allocations and 20 exact identity removals; four running/occupied at peak, 88.3 seconds through cleanup. Of 61 live Overview samples, six were incomplete; Busy was sampled for all 20 allocations, and one was briefly sampled Unknown (`registered/running`). This burst did not seed extra history and is not a claim about end-to-end 20-task throughput at 10,000 historical rows. Web 18, Cluster Rust 40, Python 161 passed / 1 skipped / 546 subtests.

## K01/K05: targeted Provider resource reads in the Cluster matrix

The read-only matrix uses native state equality queries only for Providers that advertise the shared writer's validated resource-state contract. Common Provider Storage validates resource identities and state vocabulary when reading the resource ledger and writing a resource. The normal Provider meta publication advertises that contract; it is not a second state ledger. Providers without the contract still use the existing strict category read. The contract's vocabulary must be versioned if extended.

The matrix rejects a returned row with the wrong primary key, a params-only state match, duplicate logical identity, or a linked resource that cannot be confirmed. It still checks the grouped resource counts against Provider spec and pool counts. A linked resource absent from the occupied-state queries is read by its exact primary key: only a verified terminal state can supply that single display fact. Unexpectedly finding it active means the queries straddled a transition; missing resources are not interpreted as free capacity. This is neither a cross-record transaction nor a guarantee of detecting arbitrary out-of-contract edits in unqueried history. The allocator and reclaim paths keep their previous strict validation and query scopes. Matrix still reads the Cluster allocation category in full; the chosen performance case grows Provider history only.

Published Kernel/SDK v0.0.6, same synthetic history sizes and seven alternating requests. Without expression-index maintenance, live HTTP median was **220.2 / 267.7 / 622.6 ms** for 100 / 1,000 / 10,000 Provider history rows. The prior iteration's 10,000-row live median was 2,906.5 ms. The latest full view still sorts actual history and took 2,866.8 ms at 10,000. No Kernel code or live instance was changed.

The unindexed native 20-job run against the same 10,000 Provider history rows also passed exactly 20 allocations, 20 successful jobs and 20 automatic Runner removals, with four running and occupied at peak. It took 122.4 s through cleanup and sampled Busy for all 20 (three were sampled Unknown at least once). Under that actual load, live HTTP p50/p95 was **1,785.3 / 3,148.6 ms**, not the quiescent 622.6 ms; seven of 41 views were incomplete. Admission still requests full history from the same Kernel during the burst, so the quiescent read-path measurements are not an under-load latency claim. The native malformed/legacy provider isolation case still passed, as did Cluster Rust 41 and Python 162 (1 skipped, 546 subtests).

An offline rebuild on a disposable all-released history fixture created the state expression index, but an equivalent read-only EXPLAIN selected the category index for that one-state distribution. The second fixture seeded 10,000 mixed terminal states, explicitly verified the state index and the equivalent filtered-query plan selected that expression index. The live HTTP median there was **220.1 ms** (seven samples; maximum **2,783.4 ms**), while full view still took 2,257.3 ms median. Do not assume that creating an index alone guarantees planner choice or bounded latency. Only the fixture ledger was rebuilt.

The mixed-state, expression-indexed fixture also passed the actual 20-job burst on the same 10,000-row ledger. Exactly 20 allocations, 20 successful native jobs and 20 automatic Runner removals; four running and occupied at peak, 117.7 s to cleanup. Across 47 live samples there were no sampled Unknown allocations, all 20 were sampled Busy, and four Overview samples were incomplete. During that burst the live HTTP p50/p95 was **1,769.9 / 2,747.9 ms**; the quiescent 220.1 ms is not the under-load performance. One short run without Unknown does not establish that transitional uncertainty is eliminated.

## K01: remove repeated history reads from admission

Cluster audits the existing allocation ledger once per process generation before using the state vocabulary as a filter. It validates native keys, logical identities and phases, and rejects a params-only or duplicate phase match. A dedicated allocation-storage gate holds across the filtered reads and paired writes (not across Gitea or Provider RPCs). A failed or cancelled write may still have reached the Kernel, so that generation falls back to whole-ledger reads rather than assuming the local gate fenced a late commit. No allocation rows are rewritten and no business-state copy is kept. Reconciliation and the matrix read open phases; the pre-start check needs only `executing` and keeps its fresh Gitea authority checks. The prior cleanup discovery and exact-release paths are unchanged.

Provider contract v2 makes admission's occupation read a single native equality query, rather than multiple phase reads with a transition gap. The common writer writes `resource_occupied` and the resource phase in the same canonical record upsert; the marker is derived, not an additional ledger or authority. On bootstrap the Provider audits its category, fills the selector on old active rows (or repairs a stale true selector) before advertising v2, and does not rewrite settled history with no selector. The scheduler checks the returned data marker, phase, identity, and spec/pool aggregates; unmarked/older Providers retain the strict complete-scan fallback. A missing index changes cost, not which records are returned. This is not a full transaction across Provider metadata, quota and resource rows; unsupported out-of-band edits are outside the writer contract. Provider-local consumers that still need their own full ledger are unchanged.

Reconciliation keeps the Kernel's original creation-time / primary-key order across the grouped phase reads; it does not silently change admission or teardown order. The warmed fixture with 10,000 settled Provider rows and the matching native 20-job workload measured **273.2 / 529.5 ms** live HTTP p50/p95, against the previous indexed trial's **1,769.9 / 2,747.9 ms**. All 20 jobs succeeded and all 20 native identities were removed, four concurrent at peak, 97.8 s through cleanup. One allocation was sampled Unknown and two of 61 views were incomplete.

With an additional **10,000 closed Cluster allocation rows**, the next native trial had **205.3 ms** idle live median (full Overview **2,388.8 ms** median), and **300.9 / 620.6 ms** live p50/p95 during the 20-job burst. All 20 finished, used exactly 20 allocations and were reclaimed, peak four, 97.4 s through cleanup. Two allocations were sampled Unknown and three of 52 views were incomplete. History was fixture-seeded via Kernel StorageInsert; neither 8796 nor any live indexes were touched. Quiescent SQLite EXPLAIN for the new selectors in this nearly all-terminal fixture chose the category index, even though expression indexes existed: this win is from the narrower result sets and avoiding repeated historical row transfer, not proof that every SQLite phase predicate avoids an internal scan.

Cluster Rust: 42 passed. Python: 163 passed, one skipped, 546 subtests.

Native T23 (cancel the fourth queued job and restart Cluster and Local with the three claimed jobs still running) passed: all four allocations closed, and the idle Runner exited via SIGTERM. The native warm-up/malformed legacy Provider isolation smoke also passed on the final order-preserving build.

### Provider resource history facts (producer only)

The common Provider package extends the existing addressed
`NotifyProviderChanged` message to Cluster with an optional `resource_fact` v1.
It is read from the exact resource record after persistence, not from task
events or vendor control receipts. The fields are `version`, `allocation_id`
(the managed resource's `client_ref`), `resource_id`, `state`, an optional
`release_confirmed_at` (when the common lifecycle confirmed release, not
the vendor's billing end), and optional `compute_usage` (`duration_ms` and
`source`). Missing measurements are omitted. A later vendor usage update can
send the same allocation again. No facts are added to global Observer messages.

This retains the existing coalescing and reconnection behavior; it is not a
durable stream of distinct resource events. A future Cluster history consumer
must verify the Provider/resource/allocation binding, merge repeated or late
facts without regressing state, and recover missed facts from authoritative
records by key. This producer change does not add that consumer or change Web.


### Cluster history consumer

Cluster verifies the Kernel source domain and exact allocation/provider/resource
binding before enriching the existing resource-job record. Provider release
evidence never changes Gitea's job result or elapsed time. A completed job with
a still-open allocation can appear as recycling before a release arrives; a
late usage report fills only missing fields. Existing resource-job readers do
not need to scan Provider history: direct reads and the terminal webhook can
recover a missed report by the bound Provider primary key. Matrix reads do not
add Provider I/O. The existing reference-based history handler is the entry
point for this step; Web has not been migrated to a Cluster-owned history feed.

## PR #24 review follow-up with Kernel v0.0.7

RunnerMeld code under test was `25cd6a7`. The native Local run used the
isolated combined candidate `84b15bc390daa2123e8ead00ed24f963f80aebd8`,
which also included the PR #23 head `dea3d020`. The histories below used
separate disposable Windows ledgers. The native run used WSL Linux x64,
published Kernel/SDK v0.0.7, Gitea CE 28.3.0 and act_runner v0.2.13.

- **Lifecycle and missed completion.** The native 20-job burst passed after
  one warm-up job. The burst produced 19 successes and one intentional failure.
  The proxy withheld only the failed job's signed completion event (job 2).
  Cluster restored its failure conclusion through the existing reconcile path.
  All 20 burst rows showed release and the correct individual result through
  `/api/history`. The burst allocated 20 resources, removed 20 temporary Gitea
  identities, and left zero pending cleanup. Peak sampled concurrency and
  occupied slots were both four. All 20 allocations were sampled executing,
  and none regressed or emitted a fifth phase in 64 Overview samples.
  The burst took 64.3 seconds through result and release checks. In a separate
  live Kernel fault probe, an instrumented Provider rejected supply reads while
  two allocations were executing and reclaiming. Both retained their phases.
  A signed older start replayed after completion did not replace the failure
  conclusion or roll back the reclaiming phase.
- **Delivery.** A real Kernel delivered snapshots from the actual Cluster and
  Local Provider to an instrumented Web receiver. Each owner received a rejection
  on its first attempt and timed out on its second. Both were acknowledged on
  attempt three. A second real Kernel and instrumented Web received 150 signed
  synthetic completions while the receiver delayed individual history
  acknowledgements beyond the sender's timeout. The queue emitted a reload
  over SSE. A fresh SSE connection received the owner view, and all 150 rows
  were readable through the history endpoint. Web tests cover the automatic
  first-page reread on reconnect. The Rust suite passed 45 tests and the Web
  suite passed nine.
- **History.** Requests through Web and Cluster traversed 100, 1,000 and 10,021
  seeded records in order, including tied timestamps and one legacy record
  with no job times. A cursor remained usable after restarting Kernel and
  appending records ahead of it. A signed Webhook appended a new result while an
  older cursor was open; a fresh first page saw the new row, and the old cursor
  returned all remaining older rows once. A malformed cursor returned HTTP 400.
- **Indexes.** The existing offline `--rebuild-storage-indexes` built the
  expression index on the fixture. SQLite `EXPLAIN QUERY PLAN` for the
  Kernel-generated statement shape selected the category/order index on
  the first page and performed both the tied-key and earlier-key index seeks
  on continuation. With only the ordering index removed from a disposable copy,
  SQLite used the category index and a temporary sort. The first two pages in
  the 10,022-row copy still matched. Seven first-page requests measured 140 ms
  p50 at 100 unindexed records, 136 ms at 1,000 indexed records, 149 ms at
  10,021 indexed records, and 170 ms with the ordering index removed.

Open validation includes a production-equivalent Docker-resident burst and the
full four-provider acceptance matrix. The native host run used the `linux-x64` Local spec. The 8796 listener remains on Kernel v0.0.6.
The existing per-domain rollback procedure updates domain processes under the
running Kernel. The Kernel upgrade and offline index maintenance are separate
operations. Production rollout and PR merge were outside this validation.

### Delivery retry after the initial backoff

With the same isolated Kernel v0.0.7, Cluster and Local Provider snapshots
each received explicit rejections on attempts 1, 3 and 5 and timeouts on
attempts 2 and 4. The Web receiver stayed online; after the initial change,
neither a new business event nor a reconnect/refresh was used to wake either
sender. Both recovered on attempt 6 and sent nothing further during a
five-second observation window after acknowledgement.

A separate run used the actual Node Web domain with its history handler
instrumented to inject the same rejection/timeout pattern. A 150-event
burst overflowed Cluster's history patch queue. The existing SSE connection
received the history reload on attempt 6, before the test made a subsequent
read or reconnected; all 150 results were present and no seventh delivery
was observed during five seconds of quiet. These tests used temporary
ledgers, not 8796. Cluster unit tests: 45; Provider domain tests: 6;
Web tests: 9.
