# Web data and delivery contract

The Web domain is a presentation adapter. It never reads Cluster or Provider
storage and does not derive available capacity, job state, or quota balances.

| Section | Owner | Initial/reconnect | Live |
| --- | --- | --- | --- |
| Gitea and scheduling health, slots, active task cards | Cluster | `cluster.get_web_view` | addressed `runnermeld_web.accept_view` |
| Vendor readiness, specs, shared pools, quota and reset date | Each Provider through the common package | `provider_*.get_web_view` | addressed `runnermeld_web.accept_view` |
| Terminal tasks, execution duration and Provider release/usage | Cluster | `cluster.get_web_history` automatically after first paint, then on scroll | addressed `runnermeld_web.accept_history` |
| Settings, secret configured flags, action receipts | Owning domain | existing schema/config and action handlers | schema registration and explicit edits |
| Process presence | Kernel runtime | startup and reconnect | Kernel lifecycle observation, not business-data invalidation |

Owners publish versioned views after changes. Web keeps only the latest
in-memory view per running owner and streams it over SSE. A normal push never
causes a browser or Web database read. The first HTTP response does not wait
for any owner, history, or logs; missing views are marked incomplete rather
than reported as zero. Gitea's webhook URL and same-origin protections stay
unchanged. Settings never return secret values or secret hints.

The task list shows active tasks first, then fetches the most recent 20
completed tasks once Cluster is online. Scrolling passes the opaque Kernel
cursor through Web to Cluster. Cluster uses Kernel v0.0.7's native pagination
on its existing resource-job records. The order is descending by the task's
retained history timestamp and record ID. Cluster sets the timestamp when
it first retains completion, using the start time if the completion time is
missing. Later details and release updates leave the sort key intact. On
first start with a legacy ledger, Cluster fills the key on existing completed
rows before serving history.

Scroll requests read the next page from the current ledger. An item appended
ahead of the cursor appears on a new first-page read or through the live
update. The console reads OS/architecture and missing release evidence by
exact key. The Kernel can also read history before an ordering index exists.
After a paged request records the index need, run the Kernel's existing
`--rebuild-storage-indexes` during an offline maintenance window.

Owners inspect the addressed Kernel receipt and Web's acceptance before
clearing pending delivery. They retry a failed delivery with bounded backoff.
Web startup and reconnect read each active owner's current view. If the
Cluster history update queue fills, Cluster sends a history reload through
the same addressed handler. The browser reopens the owner's recent page
through the same path it uses after reconnect.


Cluster receives scheduling supply through the shared Provider
`get_cluster_supply` handler. The owner projects spec and pool counts from one
indexed occupied-resource read. Cluster decodes the contract and applies
scheduling policy. Cluster uses its retained allocation and job facts to
project the task lifecycle.

Cluster sends a task card's lifecycle as `phase`: creating, busy, releasing, or
released. An owned Gitea job start, durable reclaim intent or completion, and
confirmed Provider release advance the lifecycle. Cluster retains Gitea job
facts from signed events and its existing reconcile pass. When a known job
disappears from the running snapshot, Cluster can read its exact Gitea job
record to recover a missed completion. The `conclusion` field carries the
independent Gitea result. The matrix's unallocated slots describe availability.
