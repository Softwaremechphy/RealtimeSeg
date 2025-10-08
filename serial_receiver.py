import aioserial
import asyncio
import re
import json
import logging
import websockets
from typing import Optional

# -------------------- logging --------------------
logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger("serial_receiver")

# -------------------- config --------------------"/dev/ttyUSB0"
SERIAL_PORT = "/dev/ttyUSB0"  # adjust as needed
BAUDRATE = 9600
WS_URI = "ws://127.0.0.1:8001/ws"  # realtime.py server

# -------------------- data containers --------------------
class GPSData:
    def __init__(self, latitude: float, longitude: float):
        self.latitude = latitude
        self.longitude = longitude

class IMUData:
    def __init__(self, roll: float, pitch: float, yaw: float):
        self.roll = roll
        self.pitch = pitch
        self.yaw = yaw

class HitData:
    def __init__(self, hit_status: int):
        self.hit_status = hit_status

class AmmoData:
    def __init__(self, attacker_id: str, fire_mode: int, weapon_id: int):
        self.attacker_id = attacker_id
        self.fire_mode = fire_mode
        self.weapon_id = weapon_id

class SoldierData:
    def __init__(
        self,
        soldier_id: str,
        gps_data: GPSData,
        imu_data: IMUData,
        hit_data: HitData,
        ammo_data: AmmoData,
        weapon_id: int,
        fire_mode: int,
        trigger_event: int,
        bullet_count: int,
    ):
        self.soldier_id = soldier_id
        self.gps_data = gps_data
        self.imu_data = imu_data
        self.hit_data = hit_data
        self.ammo_data = ammo_data
        self.weapon_id = weapon_id
        self.fire_mode = fire_mode
        self.trigger_event = trigger_event
        self.bullet_count = bullet_count

    def to_dict(self) -> dict:
        # Minimal, self-contained payload for broadcasting
        return {
            "type": "soldier_raw",
            "soldier_id": self.soldier_id,
            "gps": {"latitude": self.gps_data.latitude, "longitude": self.gps_data.longitude},
            "imu": {"roll": self.imu_data.roll, "pitch": self.imu_data.pitch, "yaw": self.imu_data.yaw},
            "hit_status": self.hit_data.hit_status,
            "ammo": {
                "attacker_id": self.ammo_data.attacker_id,
                "fire_mode": self.ammo_data.fire_mode,
                "weapon_id": self.ammo_data.weapon_id,
            },
            "weapon_id": self.weapon_id,
            "fire_mode": self.fire_mode,
            "trigger_event": self.trigger_event,
            "bullet_count": self.bullet_count,
        }

    def __repr__(self):
        return (
            f"SoldierData(soldier_id={self.soldier_id}, "
            f"lat={self.gps_data.latitude:.6f}, lon={self.gps_data.longitude:.6f}, "
            f"rpy=({self.imu_data.roll},{self.imu_data.pitch},{self.imu_data.yaw}), "
            f"hit={self.hit_data.hit_status}, atk={self.ammo_data.attacker_id}, "
            f"mode={self.fire_mode}, wpn={self.weapon_id}, trig={self.trigger_event}, "
            f"bullets={self.bullet_count})"
        )

# -------------------- parsing --------------------
async def parse_raw_data(raw_body: str) -> Optional[SoldierData]:
    """
    Parse a single {...} body (comma-separated) into SoldierData.
    Latitude/Longitude provided as DDMM.mmmm (e.g., 2831.506) are converted to decimal degrees.
    """
    try:
        parts = [p.strip() for p in raw_body.split(",")]
        if len(parts) != 12:
            logger.warning(f"Invalid field count ({len(parts)}): {raw_body}")
            return None

        # IDs left as strings to match your session/DB flows
        soldier_id = parts[0]

        # lat DDMM.mmmm -> decimal degrees
        lat_raw = float(parts[1])
        lat_deg = int(lat_raw // 100)
        lat_min = lat_raw - lat_deg * 100
        latitude = lat_deg + (lat_min / 60.0)

        # lon DDDMM.mmmm -> decimal degrees
        lon_raw = float(parts[2])
        lon_deg = int(lon_raw // 100)
        lon_min = lon_raw - lon_deg * 100
        longitude = lon_deg + (lon_min / 60.0)

        roll = float(parts[3])
        pitch = float(parts[4])
        yaw = float(parts[5])
        hit_status = int(parts[6])
        attacker_id = parts[7]           # keep as string
        fire_mode = int(parts[8])
        weapon_id = int(parts[9])
        trigger_event = int(parts[10])
        bullet_count = int(parts[11])

        sd = SoldierData(
            soldier_id=soldier_id,
            gps_data=GPSData(latitude, longitude),
            imu_data=IMUData(roll, pitch, yaw),
            hit_data=HitData(hit_status),
            ammo_data=AmmoData(attacker_id, fire_mode, weapon_id),
            weapon_id=weapon_id,
            fire_mode=fire_mode,
            trigger_event=trigger_event,
            bullet_count=bullet_count,
        )
        return sd
    except Exception as e:
        logger.exception(f"Error parsing: {raw_body} -> {e}")
        return None

# -------------------- producers/consumers --------------------
async def serial_reader(queue: asyncio.Queue):
    """Read raw bytes from serial, extract {...} messages, parse, and enqueue JSON payloads."""
    while True:
        ser = None
        try:
            ser = aioserial.AioSerial(port=SERIAL_PORT, baudrate=BAUDRATE, timeout=1)
            logger.info(f"Connected to {SERIAL_PORT} at {BAUDRATE} baud")
            buffer = ""

            while True:
                data = await ser.read_async(1024)
                if not data:
                    await asyncio.sleep(0.05)
                    continue

                chunk = data.decode("utf-8", errors="ignore")
                buffer += chunk

                # find all {...} blocks
                for body in re.findall(r"\{(.*?)\}", buffer):
                    parsed = await parse_raw_data(body)
                    if parsed:
                        payload = parsed.to_dict()
                        try:
                            queue.put_nowait(payload)
                        except asyncio.QueueFull:
                            logger.warning("WS queue full; dropping oldest to enqueue latest")
                            _ = await queue.get()
                            queue.task_done()
                            await queue.put(payload)

                # trim processed part
                last_close = buffer.rfind("}")
                if last_close != -1:
                    buffer = buffer[last_close + 1 :]

        except Exception as e:
            logger.error(f"Serial error: {e}. Reconnecting in 3s...")
            await asyncio.sleep(3)
        finally:
            if ser and ser.is_open:
                ser.close()
                logger.info("Serial connection closed")

async def websocket_publisher(queue: asyncio.Queue):
    """Maintain a client connection to realtime.py and forward queued messages."""
    backoff = 1
    while True:
        try:
            async with websockets.connect(WS_URI, ping_interval=20, ping_timeout=20) as ws:
                logger.info(f"Connected to realtime WS at {WS_URI}")
                backoff = 1  # reset after success

                # Optionally consume greeting
                try:
                    greeting = await asyncio.wait_for(ws.recv(), timeout=1.0)
                    logger.debug(f"Server says: {greeting}")
                except Exception:
                    pass

                while True:
                    msg = await queue.get()
                    try:
                        await ws.send(json.dumps(msg))
                    except Exception as send_err:
                        logger.error(f"Send failed: {send_err}")
                        # put it back to avoid loss
                        await queue.put(msg)
                        raise
                    finally:
                        queue.task_done()

        except Exception as e:
            logger.error(f"WS connection error: {e}. Retrying in {backoff}s")
            await asyncio.sleep(backoff)
            backoff = min(backoff * 2, 10)

# -------------------- main --------------------
async def main():
    queue = asyncio.Queue(maxsize=1000)
    await asyncio.gather(
        serial_reader(queue),
        websocket_publisher(queue),
    )

if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        logger.info("serial_receiver stopped")