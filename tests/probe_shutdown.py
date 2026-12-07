"""Gracefully stop only a Kernel process started by a probe."""
import ctypes
import os
import subprocess

def stop_kernel(proc):
    if proc.poll() is not None:
        return
    if os.name != "nt":
        proc.terminate()
        try:
            proc.wait(timeout=8)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait()
        return
    api = ctypes.WinDLL("kernel32", use_last_error=True)
    api.OpenEventW.argtypes = (ctypes.c_uint, ctypes.c_int, ctypes.c_wchar_p)
    api.OpenEventW.restype = ctypes.c_void_p
    api.SetEvent.argtypes = (ctypes.c_void_p,)
    api.CloseHandle.argtypes = (ctypes.c_void_p,)
    event = api.OpenEventW(2, 0, rf"Local\AtelierKernelShutdown-{proc.pid}")
    if event:
        api.SetEvent(event)
        api.CloseHandle(event)
    else:
        proc.terminate()
    try:
        proc.wait(timeout=8)
    except subprocess.TimeoutExpired:
        proc.kill()
        proc.wait()
