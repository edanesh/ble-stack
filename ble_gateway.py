"""
BLE → MQTT gateway for QUAN methane sensors.

Reads from each device:
  - temperature_ext      (SHT40, characteristic 0x2A6E, identified by CUD)
  - temperature_mcu      (nRF die, characteristic 0x2A6E, identified by CUD)
  - humidity             (0x2A6F)
  - pressure             (0x2A6D)
  - methane              (custom 12345678-…)

Firmware encoding (see app_ble.c / app_sensors.h):
  temperature  int16_t  0.01 °C units   sentinel: INT16_MIN (-32768)
  humidity     uint16_t 0.01 % units    sentinel: UINT16_MAX (65535)
  pressure     uint32_t 0.1 Pa units    sentinel: UINT32_MAX (4294967295)
               stored as hPa × 10000   → divide by 10000 to recover hPa
  methane      int16_t  ppm             sentinels: -30000 (bad length), -30001 (bad terminator),
                                       -30002 (bad CRC); also -32767/-32766/-32765 (sensor
                                       INDSIG Table 12 codes). All caught by value <= -30000.
"""

import asyncio
import json
import logging
import signal
import struct
import traceback

import paho.mqtt.client as mqtt
from bleak import BleakClient, BleakScanner
from bleak.exc import BleakError

# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------
MQTT_BROKER_HOST = "localhost"
MQTT_BROKER_PORT = 1884
MQTT_TOPIC_TEMPLATE = "ble/gateway/{gateway_id}/event"
GATEWAY_ID = "ble_gateway_01"

TARGET_DEVICE_NAME_PREFIX = "QUAN"

# Standard ESS UUIDs
UUID_TEMPERATURE = "00002a6e-0000-1000-8000-00805f9b34fb"
UUID_HUMIDITY    = "00002a6f-0000-1000-8000-00805f9b34fb"
UUID_PRESSURE    = "00002a6d-0000-1000-8000-00805f9b34fb"
UUID_METHANE     = "12345678-1234-5678-1234-56789abcde01"
UUID_GATT_CUD    = "00002901-0000-1000-8000-00805f9b34fb"  # Characteristic User Description

# Firmware error sentinels
SENTINEL_INT16_MIN  = -32768       # temperature / methane NaN sentinel
SENTINEL_UINT16_MAX = 65535        # humidity NaN sentinel
SENTINEL_UINT32_MAX = 4_294_967_295  # pressure NaN sentinel
METHANE_ERR_THRESHOLD = -30000     # any value <= this is a firmware comms error

READ_INTERVAL_SECONDS             = 60
RECONNECTION_INTERVAL_SECONDS     = 30
SCAN_TIMEOUT_SECONDS              = 15.0
DEVICE_DISCOVERY_INTERVAL_SECONDS = 30.0
MAX_EMPTY_READ_CYCLES             = 3
MAX_CONNECT_FAILURES              = 3
MQTT_RECONNECT_MIN_DELAY_SECONDS  = 1
MQTT_RECONNECT_MAX_DELAY_SECONDS  = 30

# ---------------------------------------------------------------------------
# Logging
# ---------------------------------------------------------------------------
logging.basicConfig(level=logging.INFO)

# ---------------------------------------------------------------------------
# MQTT
# ---------------------------------------------------------------------------
mqtt_client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2)
mqtt_reconnect_lock = asyncio.Lock()


def on_connect(client, userdata, flags, rc, properties=None):
    if rc == 0:
        print("✅ Connected to MQTT Broker!")
    else:
        print(f"❌ Failed to connect to MQTT Broker, return code {rc}")


def on_disconnect(client, userdata, disconnect_flags, rc, properties=None):
    if rc != 0:
        print(f"⚠️ MQTT disconnected unexpectedly (rc={rc}). Reconnect loop will retry.")


mqtt_client.on_connect = on_connect
mqtt_client.on_disconnect = on_disconnect
mqtt_client.reconnect_delay_set(
    min_delay=MQTT_RECONNECT_MIN_DELAY_SECONDS,
    max_delay=MQTT_RECONNECT_MAX_DELAY_SECONDS,
)

try:
    mqtt_client.connect_async(MQTT_BROKER_HOST, MQTT_BROKER_PORT, 60)
    mqtt_client.loop_start()
except Exception as e:
    print(f"❌ CRITICAL: Could not start MQTT client loop: {e}")


async def ensure_mqtt_connected() -> bool:
    if mqtt_client.is_connected():
        return True
    async with mqtt_reconnect_lock:
        if mqtt_client.is_connected():
            return True
        try:
            await asyncio.to_thread(mqtt_client.reconnect)
            return mqtt_client.is_connected()
        except Exception as e:
            print(f"⚠️ MQTT reconnect attempt failed: {e}")
            return False


async def publish_sensor_data(topic: str, payload: str, target_name: str) -> bool:
    if not await ensure_mqtt_connected():
        print(f"[{target_name}] ⚠️ MQTT not connected, cannot publish.")
        return False
    info = mqtt_client.publish(topic, payload, qos=1)
    if info.rc != mqtt.MQTT_ERR_SUCCESS:
        print(f"[{target_name}] ❌ Failed to queue MQTT publish (rc={info.rc}).")
        return False
    await asyncio.to_thread(info.wait_for_publish)
    if info.is_published():
        print(f"[{target_name}] ✔️ Published.")
        return True
    print(f"[{target_name}] ❌ MQTT publish did not complete.")
    return False


# ---------------------------------------------------------------------------
# Data parsers — all return None on sentinel / wrong length
# ---------------------------------------------------------------------------

def parse_temperature(data: bytes) -> float | None:
    """int16_t LE, 0.01 °C units. Sentinel: INT16_MIN."""
    if len(data) != 2:
        print(f"parse_temperature: unexpected length {len(data)}")
        return None
    raw = struct.unpack('<h', data)[0]
    if raw == SENTINEL_INT16_MIN:
        return None
    return raw / 100.0


def parse_humidity(data: bytes) -> float | None:
    """uint16_t LE, 0.01 % units. Sentinel: UINT16_MAX."""
    if len(data) != 2:
        print(f"parse_humidity: unexpected length {len(data)}")
        return None
    raw = struct.unpack('<H', data)[0]
    if raw == SENTINEL_UINT16_MAX:
        return None
    return raw / 100.0


def parse_pressure(data: bytes) -> float | None:
    """
    uint32_t LE, stored as hPa × 10000 (= 0.1 Pa units).
    Returns hPa. Sentinel: UINT32_MAX.
    """
    if len(data) != 4:
        print(f"parse_pressure: unexpected length {len(data)}")
        return None
    raw = struct.unpack('<I', data)[0]
    if raw == SENTINEL_UINT32_MAX:
        return None
    return round(raw / 10000.0, 2)


def parse_methane(data: bytes) -> float | None:
    """
    int16_t LE, already in ppm (firmware applies ×10 scaling before sending).
    Values <= -30000 are firmware comms error sentinels — returned as None.
    """
    if len(data) != 2:
        print(f"parse_methane: unexpected length {len(data)}")
        return None
    raw = struct.unpack('<h', data)[0]
    if raw <= METHANE_ERR_THRESHOLD:
        print(f"parse_methane: firmware error sentinel {raw}")
        return None
    return float(raw)


# ---------------------------------------------------------------------------
# BLE helpers
# ---------------------------------------------------------------------------

async def safe_read(
    client: BleakClient, target_name: str, identifier, description: str
) -> bytes | None:
    """Read a characteristic by UUID string or integer handle; return bytes or None."""
    try:
        data = await client.read_gatt_char(identifier)
        print(f"[{target_name}] {description}: {data.hex()} ({len(data)} B)")
        return data
    except Exception as e:
        print(f"[{target_name}] Failed to read {description}: {e}")
        return None


async def find_temperature_handles(
    client: BleakClient, target_name: str
) -> dict[str, int | None]:
    """
    Both temperature characteristics share UUID 0x2A6E. Distinguish them by reading
    the Characteristic User Description (CUD, 0x2901) descriptor on each.
    Falls back to positional order (first = temperature_ext, second = temperature_mcu)
    if CUD descriptors are absent or unreadable.

    Returns {"ambient": handle_or_None, "mcu": handle_or_None}.
    """
    handles: dict[str, int | None] = {"ambient": None, "mcu": None}
    temp_chars = [
        char
        for svc in client.services
        for char in svc.characteristics
        if char.uuid.lower() == UUID_TEMPERATURE
    ]

    for char in temp_chars:
        for desc in char.descriptors:
            if desc.uuid.lower() != UUID_GATT_CUD:
                continue
            try:
                cud = (await client.read_gatt_descriptor(desc.handle)).decode("utf-8")
                print(f"[{target_name}] CUD handle {char.handle}: '{cud}'")
                cud_upper = cud.upper()
                if "SHT40" in cud_upper or "AMBIENT" in cud_upper:
                    handles["ambient"] = char.handle
                elif "MCU" in cud_upper:
                    handles["mcu"] = char.handle
            except Exception as e:
                print(f"[{target_name}] Could not read CUD for handle {char.handle}: {e}")

    # Positional fallback: if CUD discovery yielded nothing, assign by order
    if handles["ambient"] is None and handles["mcu"] is None:
        print(
            f"[{target_name}] No CUD found — assigning temperature handles by position."
        )
        if len(temp_chars) >= 1:
            handles["ambient"] = temp_chars[0].handle
        if len(temp_chars) >= 2:
            handles["mcu"] = temp_chars[1].handle

    return handles


async def read_sensors(client: BleakClient, target_name: str) -> dict:
    """Read all sensor characteristics and return a dict of parsed values."""
    # Build UUID → char map for O(1) lookup
    char_map: dict[str, object] = {
        char.uuid.lower(): char
        for svc in client.services
        for char in svc.characteristics
    }

    result: dict = {}

    # --- Temperatures: use CUD to distinguish the two 0x2A6E characteristics ---
    temp_handles = await find_temperature_handles(client, target_name)
    for key, handle in temp_handles.items():
        label = "temperature_ext" if key == "ambient" else "temperature_mcu"
        if handle is None:
            print(f"[{target_name}] {label} characteristic not found via CUD")
            continue
        data = await safe_read(client, target_name, handle, label)
        if data:
            val = parse_temperature(data)
            if val is not None:
                result[label] = val

    # --- Single-UUID characteristics ---
    single = {
        "humidity": (UUID_HUMIDITY, parse_humidity),
        "pressure": (UUID_PRESSURE, parse_pressure),
        "methane":  (UUID_METHANE,  parse_methane),
    }
    for sensor, (uuid, parser) in single.items():
        char = char_map.get(uuid.lower())
        if char is None:
            print(f"[{target_name}] {sensor} characteristic not found")
            continue
        data = await safe_read(client, target_name, char.uuid, sensor)
        if data:
            val = parser(data)
            if val is not None:
                result[sensor] = val

    return result


# ---------------------------------------------------------------------------
# Device handler
# ---------------------------------------------------------------------------

async def handle_device(target_name: str, device_address: str) -> None:
    """Manage connection, reads, and MQTT publishing for one discovered device."""
    print(f"[{target_name}] Task started for {device_address}.")
    connect_failures = 0

    while connect_failures < MAX_CONNECT_FAILURES:
        client = BleakClient(device_address, timeout=30.0)
        try:
            print(f"[{target_name}] Connecting to {device_address}...")
            await client.connect()
            if not client.is_connected:
                connect_failures += 1
                print(
                    f"[{target_name}] ⚠️ Connection failed "
                    f"({connect_failures}/{MAX_CONNECT_FAILURES})."
                )
                await asyncio.sleep(RECONNECTION_INTERVAL_SECONDS)
                continue

            print(f"[{target_name}] ✅ Connected.")
            connect_failures = 0
            empty_cycles = 0

            while client.is_connected:
                print(f"[{target_name}] Reading sensors...")
                try:
                    sensors = await read_sensors(client, target_name)
                except BleakError as e:
                    print(f"[{target_name}] ⚠️ GATT error: {e}. Reconnecting.")
                    await asyncio.sleep(5)
                    break
                except Exception as e:
                    print(f"[{target_name}] ⚠️ Read error: {e}")
                    traceback.print_exc()
                    break

                if sensors:
                    empty_cycles = 0
                    payload = {
                        "deviceName": target_name,
                        "deviceMac": device_address,
                        "gatewayId": GATEWAY_ID,
                        **sensors,
                    }
                    topic = MQTT_TOPIC_TEMPLATE.format(gateway_id=GATEWAY_ID)
                    await publish_sensor_data(topic, json.dumps(payload), target_name)
                    print(
                        f"[{target_name}] Sensors read: {list(sensors.keys())}"
                    )
                else:
                    empty_cycles += 1
                    print(
                        f"[{target_name}] ⚠️ No sensor data "
                        f"({empty_cycles}/{MAX_EMPTY_READ_CYCLES})."
                    )
                    if empty_cycles >= MAX_EMPTY_READ_CYCLES:
                        print(f"[{target_name}] ⚠️ Forcing reconnect.")
                        break

                await asyncio.sleep(READ_INTERVAL_SECONDS)

        except BleakError as e:
            connect_failures += 1
            msg = str(e).lower()
            if "peer removed pairing information" in msg or "code=14" in msg:
                print(
                    f"[{target_name}] 🔑 Pairing cache stale — open System Settings > "
                    f"Bluetooth, find {target_name} and click 'Forget Device'."
                )
            else:
                print(
                    f"[{target_name}] ❌ BLE error: {e} "
                    f"({connect_failures}/{MAX_CONNECT_FAILURES})."
                )
        except asyncio.TimeoutError:
            connect_failures += 1
            print(
                f"[{target_name}] ❌ Timeout "
                f"({connect_failures}/{MAX_CONNECT_FAILURES})."
            )
        except Exception as e:
            connect_failures += 1
            print(
                f"[{target_name}] ❌ Unexpected error: {e} "
                f"({connect_failures}/{MAX_CONNECT_FAILURES})."
            )
            traceback.print_exc()
        finally:
            try:
                if client.is_connected:
                    await client.disconnect()
                    print(f"[{target_name}] 🔒 Disconnected.")
            except Exception:
                pass

        print(f"[{target_name}] Waiting {RECONNECTION_INTERVAL_SECONDS}s before retry...")
        await asyncio.sleep(RECONNECTION_INTERVAL_SECONDS)

    print(
        f"[{target_name}] Giving up after {MAX_CONNECT_FAILURES} failures. "
        "Awaiting rediscovery."
    )


# ---------------------------------------------------------------------------
# Discovery loop
# ---------------------------------------------------------------------------

async def discover_target_devices() -> dict[str, str]:
    """Scan and return {device_name: address} for all matching devices."""
    print(
        f"🔎 Scanning {SCAN_TIMEOUT_SECONDS}s for devices "
        f"starting with '{TARGET_DEVICE_NAME_PREFIX}'..."
    )
    devices = await BleakScanner.discover(timeout=SCAN_TIMEOUT_SECONDS)
    found = {
        (d.name or "").strip(): d.address
        for d in devices
        if (d.name or "").strip().startswith(TARGET_DEVICE_NAME_PREFIX)
    }
    print(f"🔎 Found: {sorted(found) or 'none'}")
    return found


async def main() -> None:
    print("🚀 Starting QUAN BLE → MQTT gateway...")
    active_tasks: dict[str, asyncio.Task] = {}
    shutdown_event = asyncio.Event()

    loop = asyncio.get_running_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(sig, shutdown_event.set)

    while not shutdown_event.is_set():
        discovered = await discover_target_devices()

        # Reap finished tasks
        for name in list(active_tasks):
            if active_tasks[name].done():
                try:
                    active_tasks[name].result()
                except Exception as e:
                    print(f"[{name}] ⚠️ Task ended with error: {e}")
                del active_tasks[name]

        # Spawn tasks for new or restarted devices
        for name in sorted(discovered):
            if name in active_tasks and not active_tasks[name].done():
                continue
            address = discovered[name]
            print(f"[{name}] Spawning task for {address}.")
            active_tasks[name] = asyncio.create_task(handle_device(name, address))
            await asyncio.sleep(0.5)

        try:
            await asyncio.wait_for(
                asyncio.shield(shutdown_event.wait()),
                timeout=DEVICE_DISCOVERY_INTERVAL_SECONDS,
            )
        except asyncio.TimeoutError:
            pass

    # Cancel all device tasks on shutdown
    print("🛑 Shutdown signal received — cancelling device tasks...")
    for task in active_tasks.values():
        task.cancel()
    if active_tasks:
        await asyncio.gather(*active_tasks.values(), return_exceptions=True)


# ---------------------------------------------------------------------------
# Entry point
# ---------------------------------------------------------------------------

if __name__ == "__main__":
    try:
        asyncio.run(main())
    except Exception as e:
        print(f"❌ CRITICAL: {e}")
        traceback.print_exc()
    finally:
        if mqtt_client.is_connected():
            mqtt_client.loop_stop()
            mqtt_client.disconnect()
        print("Gateway stopped.")
