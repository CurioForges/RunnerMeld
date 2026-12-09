"""CircleCI Free execution shapes shared by the controller and host."""
SHAPES = {
    "macos-arm64": ("macos", "arm64", "m4pro.medium"),
    "linux-x64": ("linux", "x64", "medium"),
    "linux-arm64": ("linux", "arm64", "arm.medium"),
    "windows-x64": ("windows", "x64", "windows.medium"),
}


def job_name(spec_id):
    if spec_id not in SHAPES:
        raise ValueError("Unknown CircleCI shape")
    return f"runnermeld-{spec_id}"
