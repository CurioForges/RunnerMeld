"""Non-production Provider domain used to exercise the RunnerMeld contract."""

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
    """Return the complete mock provider snapshot."""
    _not_implemented()


@domain.handler("get_quota")
async def get_quota(msg):
    """Return mock native quota dimensions."""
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
    """Validate and persist mock provider configuration."""
    _not_implemented()


@domain.handler("set_enabled")
async def set_enabled(msg):
    """Change mock scheduling admission."""
    _not_implemented()


@domain.handler("estimate")
async def estimate(msg):
    """Estimate usage and free admission for an allocation."""
    _not_implemented()


@domain.handler("reserve")
async def reserve(msg):
    """Atomically reserve mock capacity for an allocation."""
    _not_implemented()


@domain.handler("provision")
async def provision(msg):
    """Persist and accept a mock provisioning intent."""
    _not_implemented()


@domain.handler("get_status")
async def get_status(msg):
    """Return the state of a mock allocation."""
    _not_implemented()


@domain.handler("release")
async def release(msg):
    """Persist and accept a mock release intent."""
    _not_implemented()


@domain.handler("reconcile")
async def reconcile(msg):
    """Reconcile mock provider state."""
    _not_implemented()


if __name__ == "__main__":
    asyncio.run(domain.run_async())
