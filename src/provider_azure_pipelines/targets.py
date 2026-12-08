"""Deployment facts for pinned Azure host templates, independent of public spec IDs."""
import re

MULTI_HOST_BRANCH = "refs/heads/dot/azure-host-multi"

# Verified image/platform pairs for each pinned pipeline template. The provider
# lifecycle is identical for every matching spec, regardless of its display ID.
# Extending this inventory requires an actual template, isolated bootstrap and
# matching common host bundle; an Azure catalog image alone is not sufficient.
HOST_TEMPLATE_TARGETS = {
    "refs/heads/dot/azure-host-probe": frozenset({("linux", "x64", "ubuntu-24.04")}),
    MULTI_HOST_BRANCH: frozenset({("linux", "x64", "ubuntu-24.04"), ("windows", "x64", "windows-2025")}),
}


def hosted_target_issue(config, spec, revision):
    if (config.get("api_base", "").rstrip("/") != "https://dev.azure.com"
        or not re.fullmatch(r"[1-9][0-9]{0,9}", str(config.get("pipeline_id", "")))):
        return "azure_pipeline_target_invalid"
    os_name, architecture, image = spec.get("os"), spec.get("arch"), spec.get("vm_image")
    if os_name == "macos" and architecture == "arm64" and isinstance(image, str):
        # Microsoft-hosted Tahoe's default is Intel. The explicitly named
        # Apple Silicon Tahoe images use a different, pay-as-you-go pool.
        if image.casefold() in {"macos-latest", "macos-26"}:
            return "azure_image_arch_mismatch"
        if image.casefold() in {"macos-26-arm64", "macos-26-arm64-xl"}:
            return "azure_paid_pool_required"
    branch = config.get("default_branch", "")
    if isinstance(branch, str) and not branch.startswith("refs/"):
        branch = f"refs/heads/{branch}"
    if not revision or not isinstance(branch, str) or branch not in HOST_TEMPLATE_TARGETS:
        return "azure_host_template_unavailable"
    target = os_name, architecture, image
    if not all(isinstance(field, str) for field in target) or target not in HOST_TEMPLATE_TARGETS[branch]:
        return "azure_host_bootstrap_unavailable"
    return None
