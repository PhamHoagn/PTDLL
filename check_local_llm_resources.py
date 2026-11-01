"""Show a read-only RAM advisory before starting the local Qwen server."""
from __future__ import annotations

import ctypes
import os
from ctypes import wintypes
from pathlib import Path


ROOT = Path(__file__).resolve().parent
MODEL_PATH = ROOT / "data" / "local_llm" / "Qwen3-4B-Q4_K_M.gguf"
PRIOR_COMBINED_PEAK_GIB = 5.90


class MemoryStatusEx(ctypes.Structure):
    _fields_ = [
        ("dwLength", wintypes.DWORD),
        ("dwMemoryLoad", wintypes.DWORD),
        ("ullTotalPhys", ctypes.c_ulonglong),
        ("ullAvailPhys", ctypes.c_ulonglong),
        ("ullTotalPageFile", ctypes.c_ulonglong),
        ("ullAvailPageFile", ctypes.c_ulonglong),
        ("ullTotalVirtual", ctypes.c_ulonglong),
        ("ullAvailVirtual", ctypes.c_ulonglong),
        ("ullAvailExtendedVirtual", ctypes.c_ulonglong),
    ]


def physical_memory_status() -> tuple[float, float, int]:
    if os.name != "nt":
        raise OSError("Windows memory status API is required")
    status = MemoryStatusEx()
    status.dwLength = ctypes.sizeof(status)
    get_status = ctypes.WinDLL("kernel32", use_last_error=True).GlobalMemoryStatusEx
    get_status.argtypes = [ctypes.POINTER(MemoryStatusEx)]
    get_status.restype = wintypes.BOOL
    if not get_status(ctypes.byref(status)):
        raise ctypes.WinError(ctypes.get_last_error())
    gib = float(2**30)
    return (
        status.ullTotalPhys / gib,
        status.ullAvailPhys / gib,
        int(status.dwMemoryLoad),
    )


def main() -> int:
    if not MODEL_PATH.is_file():
        print(f"Khong tim thay model local: {MODEL_PATH}", flush=True)
        return 1
    try:
        total_gib, available_gib, memory_load_pct = physical_memory_status()
    except (AttributeError, OSError) as error:
        print(f"Khong doc duoc RAM kha dung: {type(error).__name__}: {error}", flush=True)
        return 1

    model_gib = MODEL_PATH.stat().st_size / (2**30)
    print(
        f"Qwen GGUF: {model_gib:.2f} GiB; RAM kha dung: {available_gib:.2f}/"
        f"{total_gib:.2f} GiB; muc su dung: {memory_load_pct}%.",
        flush=True,
    )
    print(
        f"Tham chieu: peak tong model + assistant + Edge da do la "
        f"{PRIOR_COMBINED_PEAK_GIB:.2f} GiB tren host 23.73 GiB. Day la canh bao "
        "tham khao, chua phai nguong capacity da nghiem thu tren may nay.",
        flush=True,
    )
    if available_gib < PRIOR_COMBINED_PEAK_GIB:
        print(
            "CANH BAO: RAM kha dung thap hon peak tham chieu; launcher se hoi "
            "xac nhan truoc khi khoi chay model.",
            flush=True,
        )
        return 2
    print("RAM kha dung cao hon peak tham chieu; day khong phai capacity test.", flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
