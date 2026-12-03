# Contributing to RunnerMeld

## Development principles

1. Atelier Kernel is generic upstream infrastructure. Do not patch or compile it for RunnerMeld; use matching prebuilt kernel and SDK release artifacts.
2. **Single Source of Truth (zero duplicate state):** state is persisted only by the domain where the state change actually happens (`store_<domain_id>` via `kernel.storage`). Other domains read public categories directly via `storage_query(domain=...)` or dedicated redaction/access handlers. Never introduce cross-domain snapshot replication (`sync_*`) or duplicate switches across domains.
3. RunnerMeld is a compute supply and runner availability control system, not a secondary scheduler. Do not add multi-provider candidate pools, provider priorities, automatic cross-provider failover, or secondary job-to-resource matching.
4. Runner daemons belong to `cluster` (statically bound per `(provider_id, spec_id)`); compute resource lifecycles belong to `provider_<vendor>`. Never leak Gitea, Runner, `cluster`, or `web` concepts into Provider domains.
5. Each directory under `src/` is one independently hosted domain (`web`, `cluster`, `provider_<vendor>`). Never import another domain's implementation, open SQLite databases directly, or write unmanaged local state files outside C4 `vfs://` objects.
6. `web` is stateless regarding business data — it reads authoritative tables via `storage_query` and issues management instructions, never directly calling `create_resource`, `acquire_access`, `start_resource`, `stop_resource`, or `release_resource`.
7. Update `docs/架构设计.md` before changing public storage schemas or aligned domain handlers.

## Adding a Provider

Create `src/provider_<vendor>/`, publish the documented `provider_meta`, `spec`, `resource`, and `quota` categories in `store_provider_<vendor>`, and implement every aligned Provider Handler (10 total):

```text
get_config_schema, get_config, set_config, set_enabled,
create_resource, acquire_access, start_resource, stop_resource, release_resource, reconcile
```

Also:

- add the domain to `kernel_boot.json`;
- report `spec.capacity` as the target concurrent capacity ceiling (never instantaneous remaining free slots);
- enforce atomic quota and concurrency verification inside `create_resource` and `start_resource`;
- preserve `(operation_id, client_ref)` idempotency across retries and restarts;
- register declarative settings widget schemas with `web.register_settings_schema` on startup (gracefully ignoring `TargetInvalid` when `web` is absent or offline, and re-registering when `web` becomes active) while managing and validating all setting values internally via `get_config` / `set_config`;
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
