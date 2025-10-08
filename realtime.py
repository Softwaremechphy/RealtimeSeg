import asyncio
import json
import logging
import websockets
from websockets.exceptions import ConnectionClosed

# -------------------- logging --------------------
logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
log = logging.getLogger("realtime")

# -------------------- WebSocket broadcast service --------------------
class RealTimeWebSocketService:
    """
    WebSocket broadcast server.
    - Listens on ws://0.0.0.0:8004/ws
    - Any message received from any client is broadcast to all other clients.
    - serial_receiver.py connects as a client and streams parsed packets.
    - Frontend(s) connect to receive the broadcast stream.
    """
    def __init__(self, host: str = "0.0.0.0", port: int = 8001, path: str = "/ws"):
        self.host = host
        self.port = port
        self.path = path
        self.connections = set()
        self.server = None

    async def start(self):
        self.server = await websockets.serve(self._handle_conn, self.host, self.port) # type: ignore
        log.info(f"RealTime WebSocket started at ws://{self.host}:{self.port}{self.path}")

    async def stop(self):
        # Close server and all connections gracefully
        if self.server:
            self.server.close()
            await self.server.wait_closed()
        if self.connections:
            await asyncio.gather(*(ws.close() for ws in list(self.connections)), return_exceptions=True)
            self.connections.clear()
        log.info("RealTime WebSocket stopped")

    async def _handle_conn(self, websocket, path):
        if path != self.path:
            log.warning(f"Rejected connection on unexpected path: {path}")
            await websocket.close(code=1003, reason="Invalid path")
            return

        self.connections.add(websocket)
        log.info(f"Client connected: {getattr(websocket, 'remote_address', None)} (total={len(self.connections)})")

        # Greet the client
        try:
            await websocket.send(json.dumps({"type": "connection", "status": "connected", "service": "realtime"}))
        except Exception:
            pass

        try:
            async for message in websocket:
                # Accept either JSON or text; broadcast as-is
                await self.broadcast(message, exclude={websocket})
        except ConnectionClosed:
            log.info("Client disconnected")
        except Exception as e:
            log.error(f"WS handler error: {e}")
        finally:
            self.connections.discard(websocket)
            log.info(f"Client removed (total={len(self.connections)})")

    async def broadcast(self, message, exclude=None):
        """
        Broadcast a message to all connected clients.
        - message: str | dict
        - exclude: optional set of websocket(s) not to send to (e.g., sender)
        """
        if isinstance(message, (dict, list)):
            try:
                message = json.dumps(message)
            except Exception as e:
                log.error(f"Broadcast serialize error: {e}")
                return

        targets = self.connections.copy()
        if exclude:
            targets = targets - set(exclude)

        if not targets:
            return

        send_tasks = []
        for ws in targets:
            try:
                send_tasks.append(asyncio.create_task(ws.send(message)))
            except Exception:
                # Skip any socket that errors during task creation
                pass

        if send_tasks:
            results = await asyncio.gather(*send_tasks, return_exceptions=True)
            # Clean up any dead sockets
            for ws, result in zip(list(targets), results):
                if isinstance(result, Exception):
                    try:
                        await ws.close()
                    except Exception:
                        pass
                    self.connections.discard(ws)

# -------------------- entrypoint --------------------
async def main():
    svc = RealTimeWebSocketService()
    await svc.start()
    # Run forever
    try:
        await asyncio.Future()
    finally:
        await svc.stop()

if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        log.info("realtime server stopped")