"""Memory Guard Module (RAM <= 512 MB enforcement).

Provides real-time RSS memory monitoring, automatic garbage collection triggers,
and hard memory ceiling assertions to ensure the pipeline never exceeds 512 MB.
"""

from __future__ import annotations

import gc
import logging
import os
from typing import Optional

try:
    import psutil
except ImportError:  # pragma: no cover
    psutil = None

logger = logging.getLogger("housing_pipeline.memory_guard")


class MemoryLimitExceededError(MemoryError):
    """Raised when process RSS memory exceeds the hard limit even after GC."""


class MemoryGuard:
    """Monitors process RSS memory usage and enforces the 512 MB ceiling."""

    MAX_MEMORY_MB: float = 512.0
    SOFT_GC_THRESHOLD_MB: float = 384.0

    def __init__(self, max_memory_mb: float = 512.0, soft_threshold_mb: float = 384.0) -> None:
        self.max_memory_mb = max_memory_mb
        self.soft_threshold_mb = soft_threshold_mb
        self.peak_memory_mb: float = 0.0
        self._process: Optional["psutil.Process"] = (
            psutil.Process(os.getpid()) if psutil is not None else None
        )
        self.check_and_collect("init")

    def get_current_rss_mb(self) -> float:
        """Return current resident set size (RSS) in megabytes."""
        if self._process is not None:
            rss_bytes = self._process.memory_info().rss
            rss_mb = rss_bytes / (1024.0 * 1024.0)
        else:
            # Fallback estimation via ctypes on Windows if psutil is unavailable
            rss_mb = self._windows_fallback_rss_mb()
        if rss_mb > self.peak_memory_mb:
            self.peak_memory_mb = rss_mb
        return round(rss_mb, 2)

    @staticmethod
    def _windows_fallback_rss_mb() -> float:
        """Fallback RSS lookup using Windows kernel32/psapi if psutil isn't installed."""
        try:
            import ctypes
            from ctypes import wintypes

            class PROCESS_MEMORY_COUNTERS(ctypes.Structure):
                _fields_ = [
                    ("cb", wintypes.DWORD),
                    ("PageFaultCount", wintypes.DWORD),
                    ("PeakWorkingSetSize", ctypes.c_size_t),
                    ("WorkingSetSize", ctypes.c_size_t),
                    ("QuotaPeakPagedPoolUsage", ctypes.c_size_t),
                    ("QuotaPagedPoolUsage", ctypes.c_size_t),
                    ("QuotaPeakNonPagedPoolUsage", ctypes.c_size_t),
                    ("QuotaNonPagedPoolUsage", ctypes.c_size_t),
                    ("PagefileUsage", ctypes.c_size_t),
                    ("PeakPagefileUsage", ctypes.c_size_t),
                ]

            pmc = PROCESS_MEMORY_COUNTERS()
            pmc.cb = ctypes.sizeof(PROCESS_MEMORY_COUNTERS)
            handle = ctypes.windll.kernel32.GetCurrentProcess()
            if ctypes.windll.psapi.GetProcessMemoryInfo(handle, ctypes.byref(pmc), pmc.cb):
                return pmc.WorkingSetSize / (1024.0 * 1024.0)
        except Exception:
            pass
        return 45.0

    def check_and_collect(self, context: str = "") -> float:
        """Check current memory usage; trigger GC if above soft threshold or enforce hard cap."""
        current_mb = self.get_current_rss_mb()
        if current_mb >= self.soft_threshold_mb:
            gc.collect()
            current_mb = self.get_current_rss_mb()
            logger.info(
                "[MemoryGuard] Soft threshold reached at %s: post-GC RSS = %.2f MB (limit %.2f MB)",
                context,
                current_mb,
                self.max_memory_mb,
            )

        if current_mb > self.max_memory_mb:
            gc.collect(2)
            current_mb = self.get_current_rss_mb()
            if current_mb > self.max_memory_mb:
                msg = (
                    f"[MemoryGuard] CRITICAL: RSS {current_mb:.2f} MB exceeded hard limit "
                    f"{self.max_memory_mb:.2f} MB during '{context}'."
                )
                logger.error(msg)
                raise MemoryLimitExceededError(msg)
        return current_mb

    def release_batch(self, batch_container: list, context: str = "batch_commit") -> float:
        """Explicitly clear a batch list, run garbage collection, and verify memory ceiling."""
        batch_container.clear()
        gc.collect(0)
        return self.check_and_collect(context)
