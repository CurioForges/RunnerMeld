"""RunnerMeld Cluster domain entry point."""

import asyncio

from atelier_sdk import AtelierDomain, DomainExecutionFailed


domain = AtelierDomain("runner_cluster")


def _not_implemented():
    raise DomainExecutionFailed(
        {
            "error": {
                "code": "not_implemented",
                "message": "This Cluster handler is not implemented yet",
                "retryable": False,
                "details": {},
            }
        }
    )


@domain.handler("sync_provider")
async def sync_provider(msg):
    """Idempotently replace the host and quota view with a complete provider snapshot."""
    _not_implemented()


@domain.handler("get_snapshot")
async def get_snapshot(msg):
    """Return the current cluster view including hosts, quotas, and external queue demand."""
    _not_implemented()


@domain.handler("set_provider_enabled")
async def set_provider_enabled(msg):
    """Change provider or host scheduling admission and drain running hosts when disabled."""
    _not_implemented()


@domain.handler("refresh_provider")
async def refresh_provider(msg):
    """Reconcile a provider and refresh its snapshot alongside Gitea queue/runner observation."""
    _not_implemented()


if __name__ == "__main__":
    asyncio.run(domain.run_async())
