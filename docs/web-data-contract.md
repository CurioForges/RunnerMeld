# Web data and delivery contract

The Web domain is a presentation adapter. It never reads Cluster or Provider
storage and does not derive available capacity, job state, or quota balances.

| Section | Owner | Initial/reconnect | Live |
| --- | --- | --- | --- |
| Gitea and scheduling health, slots, active task cards | Cluster | `cluster.get_web_view` | addressed `web.accept_view` |
| Vendor readiness, specs, shared pools, quota and reset date | Each Provider through the common package | `provider_*.get_web_view` | addressed `web.accept_view` |
| Terminal tasks, execution duration and Provider release/usage | Cluster | `cluster.get_web_history` automatically after first paint, then on scroll | addressed `web.accept_history` |
| Settings, secret configured flags, action receipts | Owning domain | existing schema/config and action handlers | schema registration and explicit edits |
| Process presence | Kernel runtime | startup and reconnect | Kernel lifecycle observation, not business-data invalidation |

Owners publish versioned views after changes. Web keeps only the latest
in-memory view per running owner and streams it over SSE. A normal push never
causes a browser or Web database read. The first HTTP response does not wait
for any owner, history, or logs; missing views are marked incomplete rather
than reported as zero. Gitea's webhook URL and same-origin protections stay
unchanged. Settings never return secret values or secret hints.

The task list shows active tasks first, then automatically fetches the most recent
20 completed tasks once Cluster is online. Scrolling loads another batch at a
time without a separate browser-side history limit. History uses a separate request with Cluster-owned ordering and bounded output. Kernel 0.0.6 cannot order by task completion time or paginate by a
cursor, so an explicit history request sorts one bounded scan of Cluster's
completed-task records. It never scans Provider history, runs during first
paint, or reruns on a normal push. Above 10,000 completed records this
version reports an explicit limit instead of labeling a truncated sample
as recent. OS/architecture and missing release facts use exact keys only.
Raw kernel logs are not part of the user-facing console.


Cluster receives scheduling supply through the shared Provider
`get_cluster_supply` handler. The owner projects spec and pool counts from one
indexed occupied-resource read. Optional linked resources are display facts and
do not change that sample's occupancy. Cluster decodes the contract and applies
scheduling policy; it does not cross-check counts against separately read Provider
tables. Resource ownership still has to match before Cluster controls or reclaims
an allocation.

Cluster sends a task card's lifecycle as `phase`: creating, busy, releasing, or
released. A durable allocation is the first fact; an owned Gitea job start,
reclaim intent or completion, and confirmed Provider release advance it.
`conclusion` is the independent Gitea result. A failed read does not create
a new lifecycle phase, nor does it undo a retained job-start fact.
Unallocated matrix slots still describe availability, not a task lifecycle.
