"""Read Provider v1 registration declarations from the shared wire contract."""

import json
from pathlib import Path


def load_provider_registrations() -> dict:
    """Return the three Provider handler declarations as defined in the contract."""
    package_dir = Path(__file__).resolve().parent
    contract = package_dir / "cluster-provider-v1.json"
    if not contract.is_file():
        contract = package_dir.parents[1] / "docs" / contract.name
    return json.loads(contract.read_text(encoding="utf-8"))["provider"]
