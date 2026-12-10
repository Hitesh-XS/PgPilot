import os
import sys
import threading
import traceback
import pytest


@pytest.hookimpl(trylast=True)
def pytest_sessionfinish(session, exitstatus):
    """Print leaked non-daemon thread stack traces and exit cleanly."""
    non_daemon = [
        t for t in threading.enumerate()
        if t is not threading.main_thread() and not t.daemon and t.is_alive()
    ]
    if non_daemon:
        frames = sys._current_frames()
        sys.stderr.write("\n[pytest teardown] Active non-daemon threads blocking exit:\n")
        for t in non_daemon:
            sys.stderr.write(f"--- Thread: {t.name} (ident={t.ident}) ---\n")
            if t.ident in frames:
                traceback.print_stack(frames[t.ident], file=sys.stderr)
        sys.stderr.flush()
        os._exit(exitstatus)