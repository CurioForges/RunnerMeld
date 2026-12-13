"""Windows-only fixture that drops one committed StorageInsert receipt."""

import _winapi
import json
import msvcrt
import os
from pathlib import Path
import subprocess
import sys
import threading
from uuid import uuid4

PIPE_ACCESS_OUTBOUND = 2


def relay(cluster):
    base = r"\\.\pipe\a02-auth-" + uuid4().hex
    child_in, child_out = base+"-in", base+"-out"
    send_handle = _winapi.CreateNamedPipe(child_in, PIPE_ACCESS_OUTBOUND, 0, 1, 65536, 65536, 0, 0)
    receive_handle = _winapi.CreateNamedPipe(child_out, _winapi.PIPE_ACCESS_INBOUND, 0, 1, 65536, 65536, 0, 0)
    env = {**os.environ, "ATELIER_IPC_IN":child_in, "ATELIER_IPC_OUT":child_out}
    record = sequence = message_id = None

    def from_child(receive, send):
        nonlocal record, sequence
        for line in receive:
            frame = json.loads(line)
            if (sequence is None and frame.get("frame_type") == "send"
                    and frame.get("targets") == ["kernel.storage"]
                    and frame.get("message_type") == "StorageInsert"
                    and frame["params"].get("category") == "allocation"
                    and frame["data"].get("session_phase") == "requesting"
                    and frame["data"].get("create_authorized") is True):
                record, sequence = frame["params"]["record_id"], frame["seq"]
            send.write(line)
            send.flush()

    def from_kernel(receive, send):
        nonlocal message_id
        for line in receive:
            frame = json.loads(line)
            if frame.get("frame_type") == "receipt" and frame.get("target") == "kernel.storage" and sequence is not None:
                if frame.get("seq") == sequence:
                    message_id = frame["message_id"]
                if frame.get("message_id") == message_id and frame.get("status") == "completed":
                    Path("authorization-receipt-withheld").write_text(record, encoding="ascii")
                    continue
            send.write(line)
            send.flush()

    with open(os.environ["ATELIER_IPC_IN"], "rb") as kernel_in, \
         open(os.environ["ATELIER_IPC_OUT"], "wb") as kernel_out:
        child = subprocess.Popen([cluster], env=env)
        try:
            for handle in (send_handle, receive_handle):
                try:
                    _winapi.ConnectNamedPipe(handle, False)
                except OSError as error:
                    if error.winerror != _winapi.ERROR_PIPE_CONNECTED:  # The client can connect before the server waits.
                        raise
            with os.fdopen(msvcrt.open_osfhandle(send_handle, os.O_WRONLY), "wb") as send, \
                 os.fdopen(msvcrt.open_osfhandle(receive_handle, os.O_RDONLY), "rb") as receive:
                threading.Thread(target=from_child, args=(receive, kernel_out), daemon=True).start()
                threading.Thread(target=from_kernel, args=(kernel_in, send), daemon=True).start()
                return child.wait()
        finally:
            if child.poll() is None:
                child.terminate()
                child.wait(timeout=10)


if __name__ == "__main__":
    raise SystemExit(relay(sys.argv[1]))
