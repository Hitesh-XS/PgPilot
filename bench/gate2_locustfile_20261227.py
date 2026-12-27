import csv
import os
import threading
from datetime import datetime

from locust import events
import bench.locustfile as base

path = os.environ["GATE2_RAW_CSV"]
lock = threading.Lock()
file = open(path, "w", newline="", buffering=1)
writer = csv.writer(file)
writer.writerow(["timestamp", "request_type", "name", "response_time_ms", "exception"])

class Gate2User(base.PgUser):
    pass

@events.request.add_listener
def record(request_type, name, response_time, response_length,
           exception, context, **kwargs):
    with lock:
        writer.writerow([
            datetime.now().astimezone().isoformat(),
            request_type,
            name,
            round(response_time, 3),
            repr(exception) if exception else ""
        ])
