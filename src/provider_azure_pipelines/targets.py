"""Validate a requested Azure target, not a catalogue of tested images."""
import re

def hosted_target_issue(config, spec):
    if (config.get("api_base", "").rstrip("/") != "https://dev.azure.com"
        or not re.fullmatch(r"[1-9][0-9]{0,9}", str(config.get("pipeline_id", "")))):
        return "azure_pipeline_target_invalid"
    if spec.get("os") not in {"linux", "windows", "macos"} or spec.get("arch") not in {"x64", "arm64"}:
        return "azure_host_platform_missing"
    image = spec.get("vm_image")
    if not isinstance(image, str) or not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,79}", image):
        return "azure_host_image_invalid"
    return None
