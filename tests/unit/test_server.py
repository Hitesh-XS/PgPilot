from proxy.config import Settings
from proxy.server import ProxyServer


async def test_stop_cancels_event_loop_monitor():
    server = ProxyServer(Settings(listen_host="127.0.0.1", listen_port=0))

    await server.start()
    monitor = server._loop_monitor_task

    assert monitor is not None
    assert not monitor.done()

    await server.stop()

    assert monitor.done(), "event-loop monitor survived server.stop()"
    assert monitor.cancelled()
