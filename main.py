import asyncio
import argparse
import logging
import signal

# Our modules from this project
import realtime
import serial_receiver as sr


# -------------------- logging --------------------
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
)
log = logging.getLogger("main")


async def run_ws_service(host: str, port: int, path: str) -> realtime.RealTimeWebSocketService:
    svc = realtime.RealTimeWebSocketService(host=host, port=port, path=path)
    await svc.start()
    return svc


async def run_serial_bridge() -> asyncio.Task:
    """
    Starts the serial->websocket forwarder as two tasks:
      - serial reader
      - websocket publisher (connects to ws://.../ws)
    Returns a task that waits on both forever.
    """
    queue: asyncio.Queue = asyncio.Queue(maxsize=1000)
    t_reader = asyncio.create_task(sr.serial_reader(queue), name="serial_reader")
    t_publisher = asyncio.create_task(sr.websocket_publisher(queue), name="ws_publisher")

    async def _wait_forever():
        # Wait on both tasks; if one fails, cancel the other.
        try:
            await asyncio.gather(t_reader, t_publisher)
        finally:
            for t in (t_reader, t_publisher):
                if not t.done():
                    t.cancel()
            await asyncio.gather(t_reader, t_publisher, return_exceptions=True)

    return asyncio.create_task(_wait_forever(), name="serial_bridge")


async def main_async(args):
    # Allow overriding serial_receiver defaults from CLI
    sr.SERIAL_PORT = args.serial_port or sr.SERIAL_PORT
    sr.BAUDRATE = args.baud or sr.BAUDRATE
    sr.WS_URI = args.ws_uri or sr.WS_URI

    ws_svc = None
    bridge_task = None

    # Start components per mode
    if args.mode in ("all", "ws"):
        ws_svc = await run_ws_service(args.host, args.port, args.path)
        log.info(f"WebSocket service listening at ws://{args.host}:{args.port}{args.path}")

    if args.mode in ("all", "bridge"):
        bridge_task = await run_serial_bridge()
        log.info(
            f"Serial bridge running (port={sr.SERIAL_PORT} baud={sr.BAUDRATE} -> {sr.WS_URI})"
        )

    # Graceful shutdown on SIGINT/SIGTERM
    stop_event = asyncio.Event()

    def _handle_signal():
        log.info("Shutdown requested...")
        stop_event.set()

    loop = asyncio.get_running_loop()
    for s in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(s, _handle_signal)
        except NotImplementedError:
            # Windows on Python <3.8 may not support signal handlers in Proactor loop
            pass

    try:
        await stop_event.wait()
    finally:
        # Tear down in reverse order
        if bridge_task:
            bridge_task.cancel()
            await asyncio.gather(bridge_task, return_exceptions=True)
        if ws_svc:
            await ws_svc.stop()
        log.info("Shutdown complete.")


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(
        description="Run the realtime broadcaster and/or the serial bridge."
    )
    p.add_argument(
        "--mode",
        choices=["all", "ws", "bridge"],
        default="all",
        help="What to run (default: all).",
    )
    # WS options
    p.add_argument("--host", default="0.0.0.0", help="WebSocket host (default: 0.0.0.0)")
    p.add_argument("--port", type=int, default=8001, help="WebSocket port (default: 8001)")
    p.add_argument("--path", default="/ws", help="WebSocket path (default: /ws)")
    # Serial bridge overrides
    p.add_argument("--serial-port", default=None, help="Serial port (default: from serial_receiver.py)")
    p.add_argument("--baud", type=int, default=None, help="Baudrate (default: from serial_receiver.py)")
    p.add_argument(
        "--ws-uri",
        default=None,
        help="WS URI for the bridge to publish to (default: from serial_receiver.py)",
    )
    return p


if __name__ == "__main__":
    try:
        args = build_parser().parse_args()
        asyncio.run(main_async(args))
    except KeyboardInterrupt:
        pass