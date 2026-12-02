# Contributing to RunnerMeld

## Development principles

1. Atelier Kernel is generic upstream infrastructure. Do not patch or compile it for RunnerMeld; use matching prebuilt kernel and SDK release artifacts.
2. Runner registration and job execution stay native on each managed host. Do not pass runner registration tokens through RunnerMeld or turn RunnerMeld into a per-job instance factory.
3. Each directory under `src/` is one independently hosted domain.
4. Domains communicate through the official Atelier SDK. Do not import another domain's implementation or open its database directly.
5. Provider-specific power APIs, native quota dimensions, and soft/hard free-quota thresholds stay inside that Provider domain.
6. Web never becomes a workflow submission surface or direct host power API.
7. Update `docs/运行器集群契约-v1.md` before changing aligned domain contracts.

## Adding a Provider

Create `src/provider_<name>/` and implement every aligned Provider Handler:

```text
get_snapshot, get_quota, get_config_schema, get_config, set_config,
set_enabled, start_host, stop_host, reconcile
```

Also:

- add the domain to `kernel_boot.json`;
- preserve `operation_id` idempotency for `start_host` and `stop_host` across retries and restarts;
- persist revisions before publishing complete snapshots;
- map native free-quota thresholds into `admission.stage` (`healthy`, `soft_limit`, `hard_limit`, `blocked`);
- distinguish Handler intent acceptance from cloud host power-state completion;
- preserve the host's native Runner identity and build caches across stop/start cycles;
- never put plaintext credentials in messages, snapshots, logs, or source control;
- add failure and recovery tests, including uncertain power transitions and reconciliation.

The mock Provider is for development only and must not be presented as a real integration.

## Checks

```bash
python3 -m compileall -q src
python3 -m unittest discover -s tests -v
atelier-kernel --check ./kernel_boot.json
```

End-to-end claims require actual cross-domain execution; static checks alone are insufficient.

## Commits and reviews

Use concise conventional commit subjects such as `feat(provider): add host start/stop lifecycle`. Keep changes scoped, document contract changes, and describe any tests not run.
