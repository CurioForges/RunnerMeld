# Contributing to RunnerMeld

## Development principles

1. Atelier Kernel is generic upstream infrastructure. Do not patch or compile it for RunnerMeld; use matching prebuilt kernel and SDK release artifacts.
2. Each directory under `src/` is one independently hosted domain.
3. Domains communicate through the official Atelier SDK. Do not import another domain's implementation or open its database directly.
4. Provider-specific APIs, quota formulas, and configuration rules stay inside that Provider domain.
5. Web never becomes a workflow or compute-job submission surface.
6. Update `docs/运行器集群契约-v1.md` before changing aligned domain contracts.

## Adding a Provider

Create `src/provider_<name>/` and implement every aligned Provider Handler:

```text
get_snapshot, get_quota, get_config_schema, get_config, set_config,
set_enabled, estimate, reserve, provision, get_status, release, reconcile
```

Also:

- add the domain to `kernel_boot.json`;
- preserve `allocation_id` idempotency across retries and restarts;
- persist revisions before publishing complete snapshots;
- distinguish Handler completion from external resource completion;
- never put plaintext credentials in messages, snapshots, logs, or source control;
- add failure and recovery tests, including uncertain provisioning and reconciliation.

The mock Provider is for development only and must not be presented as a real integration.

## Checks

```bash
python3 -m compileall -q src
python3 -m unittest discover -s tests -v
atelier-kernel --check ./kernel_boot.json
```

End-to-end claims require actual cross-domain execution; static checks alone are insufficient.

## Commits and reviews

Use concise conventional commit subjects such as `feat(provider): add quota reservation`. Keep changes scoped, document contract changes, and describe any tests not run.
