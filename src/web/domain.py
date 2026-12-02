"""RunnerMeld Web domain entry point."""

import asyncio

from atelier_sdk import AtelierDomain, DomainExecutionFailed


domain = AtelierDomain("runner_web")


@domain.handler("sync_provider")
async def sync_provider(msg):
    """Idempotently replace the display view with a complete provider snapshot."""
    raise DomainExecutionFailed(
        {
            "error": {
                "code": "not_implemented",
                "message": "Web snapshot storage is not implemented yet",
                "retryable": False,
                "details": {},
            }
        }
    )


if __name__ == "__main__":
    asyncio.run(domain.run_async())
