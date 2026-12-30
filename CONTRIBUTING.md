# Contributing to RunnerMeld

## Development principles

1. Atelier Kernel is generic upstream infrastructure. Do not patch or compile it for RunnerMeld; use matching prebuilt kernel and SDK release artifacts.
2. **Single Source of Truth (zero duplicate state):** state is persisted only by the domain where the state change actually happens (`store_<domain_id>` via `kernel.storage`). Other domains read public categories directly via `storage_query(domain=...)` or dedicated redaction/access handlers. Never introduce cross-domain snapshot replication (`sync_*`) or duplicate switches across domains.
3. RunnerMeld manages capacity, not job assignment. Cluster computes capacity and owns allocation intent; Gitea matches jobs to runners and owns execution results.
4. Providers own compute and the native one-shot Runner lifecycle. Cluster never manages runner processes. Provider adapters import the shared base library rather than duplicating environment setup, registration, supervision or cleanup.
5. Hosted domains collaborate through Kernel contracts, not each other's implementation. The shared `src/runnermeld_provider_base/` library is not a hosted domain. Keep facts in their owning domain; never open another domain's SQLite tables directly.
6. `runnermeld_web` is stateless regarding business data — it reads authoritative tables via `storage_query` and issues management instructions, never directly calling `create_resource`, `acquire_access`, `start_resource`, `stop_resource`, or `release_resource`.
7. Update `docs/架构设计.md` before changing public storage schemas or aligned domain handlers.

## Adding a Provider

Create `src/provider_<vendor>/`, publish the documented `provider_meta`, `spec`, `resource`, and `quota` categories in `store_provider_<vendor>`, and implement every aligned Provider Handler (10 total):

```text
get_config_schema, get_config, set_config, set_enabled,
create_resource, acquire_access, start_resource, stop_resource, release_resource, reconcile
```

Also:

- use the [common environment contract](docs/运行器基础环境.md) and verify inheritance from inside an actual Gitea job, including checkout; vendor-specific code should provision and bootstrap the common runtime;
- add the domain to `kernel_boot.json`;
- report `spec.capacity` as the target concurrent capacity ceiling (never instantaneous remaining free slots);
- enforce atomic quota and concurrency verification inside `create_resource` and `start_resource`;
- preserve `(operation_id, client_ref)` idempotency across retries and restarts;
- register declarative settings widget schemas with `runnermeld_web.register_settings_schema` on startup (gracefully ignoring `TargetInvalid` when `runnermeld_web` is absent or offline, and re-registering when `runnermeld_web` becomes active) while managing and validating all setting values internally via `get_config` / `set_config`;
- emit lightweight `StateChanged` notifications via `domain.notify(...)` after persisting state changes rather than pushing state replicas;
- keep execution access credentials out of `store_provider_<vendor>` public records, issuing them only on demand via `acquire_access`;
- never put plaintext secrets in storage tables, messages, logs, or source control;
- add failure and recovery tests, including `uncertain` state transitions and `reconcile`.

The mock Provider is for development only and must not be presented as a real integration.

## Checks

```bash
python3 -m compileall -q src
python3 -m unittest discover -s tests -v
atelier-kernel --check ./kernel_boot.json
```

End-to-end claims require actual cross-domain execution; static checks alone are insufficient.

## Commits and reviews

Use concise conventional commit subjects such as `feat(provider): add atomic capacity check on create_resource`. Keep changes scoped, document contract changes, and describe any tests not run.
