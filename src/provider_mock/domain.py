"""Non-production Provider domain used to exercise the RunnerMeld host contract."""

import asyncio

from atelier_sdk import AtelierDomain, DomainExecutionFailed


domain = AtelierDomain("provider_mock")


def _not_implemented():
    raise DomainExecutionFailed(
        {
            "error": {
                "code": "not_implemented",
                "message": "This mock Provider handler is not implemented yet",
                "retryable": False,
                "details": {},
            }
        }
    )


@domain.handler("get_snapshot")
async def get_snapshot(msg):
    """Return the complete mock provider snapshot with managed hosts and quota."""
    _not_implemented()


@domain.handler("get_quota")
async def get_quota(msg):
    """Return mock native free-quota dimensions and thresholds."""
    _not_implemented()


@domain.handler("get_config_schema")
async def get_config_schema(msg):
    """Return the mock provider configuration schema."""
    _not_implemented()


@domain.handler("get_config")
async def get_config(msg):
    """Return redacted mock provider configuration."""
    _not_implemented()


@domain.handler("set_config")
async def set_config(msg):
    """Validate and persist mock provider configuration and secret references."""
    _not_implemented()


@domain.handler("set_enabled")
async def set_enabled(msg):
    """Change mock provider or host scheduling admission."""
    _not_implemented()


@domain.handler("start_host")
async def start_host(msg):
    """Persist and accept an idempotent host start intent."""
    _not_implemented()


@domain.handler("stop_host")
async def stop_host(msg):
    """Persist and accept an idempotent host stop intent."""
    _not_implemented()


@domain.handler("reconcile")
async def reconcile(msg):
    """Reconcile mock host power states and native free-quota status."""
    _not_implemented()


if __name__ == "__main__":
    asyncio.run(domain.run_async())
