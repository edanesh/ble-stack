import asyncio
import logging
import paho.mqtt.client as mqtt
import json
import struct
import time
from bleak import BleakClient, BleakScanner
from bleak.exc import BleakError
import traceback # For detailed error printing

# --- Configuration ---
MQTT_BROKER_HOST = "localhost" # "192.168.0.44" or "localhost" if running from Pi directly
MQTT_BROKER_PORT = 1884 # 1883
#MQTT_TOPIC = "ble/gateway/{gateway_id}/event"
MQTT_TOPIC_TEMPLATE = "ble/gateway/{gateway_id}/event"
GATEWAY_ID = "ble_gateway_01"

TARGET_DEVICE_NAME_PREFIX = "QUAN"

# --- BLE Characteristics Configuration ---
# Define Handles AND UUIDs based on the engineer's script

# Handles (Used only for Temperature in this case)
TEMP1_HANDLE = 17 
TEMP2_HANDLE = 20 # Example Handle for Temperature 2 (if present)

# UUIDs (Used for Humidity, Pressure, Methane)
HUMIDITY_CHARACTERISTIC_UUID = "00002a6f-0000-1000-8000-00805f9b34fb"  # Standard humidity UUID
PRESSURE_CHARACTERISTIC_UUID = "00002a6d-0000-1000-8000-00805f9b34fb"  # Standard pressure UUID
# TODO: Verify this UUID is correct for your Methane sensor
METHANE_CHARACTERISTIC_UUID = "12345678-1234-5678-1234-56789abcde01" # Example Custom UUID for Methane

READ_INTERVAL_SECONDS = 60 # How often to read data from connected sensors
RECONNECTION_INTERVAL_SECONDS = 30 # How long to wait before retrying a failed connection
SCAN_TIMEOUT_SECONDS = 15.0 # How long to scan if a device isn't found immediately
DEVICE_DISCOVERY_INTERVAL_SECONDS = 30.0 # How often to scan for new matching devices
MAX_EMPTY_READ_CYCLES = 3 # Force a reconnect if a device stays connected but yields no data
MAX_CONNECT_FAILURES = 3 # Let the main discovery loop rediscover a device after repeated connect failures
MQTT_RECONNECT_MIN_DELAY_SECONDS = 1
MQTT_RECONNECT_MAX_DELAY_SECONDS = 30

# --- MQTT Setup ---
mqtt_client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2)
mqtt_reconnect_lock = asyncio.Lock()

# Basic logging for diagnostics (set to DEBUG for more verbosity)
logging.basicConfig(level=logging.INFO)

def on_connect(client, userdata, flags, rc, properties=None):
    if rc == 0:
        print("✅ Connected to MQTT Broker!")
    else:
        print(f"❌ Failed to connect to MQTT Broker, return code {rc}\n")

def on_disconnect(client, userdata, disconnect_flags, rc, properties=None):
    if rc == 0:
        print("MQTT client disconnected.")
    else:
        print(f"⚠️ MQTT disconnected unexpectedly (rc={rc}). Reconnect loop will retry.")


async def ensure_mqtt_connected():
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


async def publish_sensor_data(topic, payload, target_name):
    if not await ensure_mqtt_connected():
        print(f"[{target_name}] ⚠️ MQTT client disconnected, cannot publish.")
        return False

    message_info = mqtt_client.publish(topic, payload, qos=1)
    if message_info.rc != mqtt.MQTT_ERR_SUCCESS:
        print(f"[{target_name}] ❌ Failed to queue MQTT publish (rc={message_info.rc}).")
        return False

    await asyncio.to_thread(message_info.wait_for_publish)
    if message_info.is_published():
        print(f"[{target_name}] ✔️ Published data.")
        return True

    print(f"[{target_name}] ❌ MQTT publish did not complete.")
    return False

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


# --- Data Parsing Functions (From Engineer, Methane updated) ---

def parse_temperature(data):
    """Parses temperature data (handles 2 or 4 bytes)."""
    try:
        if len(data) == 4:
            temp_value = struct.unpack('<i', data[0:4])[0] # Signed integer for temp
            return temp_value / 100.0
        elif len(data) == 2:
            temp_value = struct.unpack('<h', data)[0] # Signed short for temp
            return temp_value / 100.0
        else:
            print(f"Error parsing temperature: Unexpected data length {len(data)}")
            return None
    except Exception as e:
        print(f"Error parsing temperature data: {data.hex()}, error: {e}")
        return None

def parse_humidity(data):
    """Parses humidity data (handles 2 byte int or 4 byte float)."""
    try:
        if len(data) == 2:
            humidity_value = struct.unpack('<H', data)[0] # Unsigned short
            return humidity_value / 100.0
        elif len(data) == 4:
            # Assumes standard float representation if 4 bytes
            return struct.unpack('<f', data)[0] 
        else:
            print(f"Error parsing humidity: Unexpected data length {len(data)}")
            return None
    except Exception as e:
        print(f"Error parsing humidity data: {data.hex()}, error: {e}")
        return None

def parse_pressure(data):
    """Parses pressure data (handles 4 bytes Pa*100 or 2 bytes Pa)."""
    # NOTE: Using the engineer's logic here, assuming it's correct for the sensor
    try:
        if len(data) == 4: # Assumes uint32, Pa * 100 from sensor
            pressure_value = struct.unpack('<I', data)[0]
            # Convert Pa*100 (0.01 Pa units) to hPa (divide by 10000)
            return round(pressure_value / 10000.0, 2) 
        elif len(data) == 2: # Assumes uint16, Pa from sensor
            pressure_value = struct.unpack('<H', data)[0]
            # Convert Pa to hPa (divide by 100)
            return round(pressure_value / 100.0, 2) 
        else:
             print(f"Error parsing pressure: Unexpected data length {len(data)}")
             return None
    except Exception as e:
        print(f"Error parsing pressure data: {data.hex()}, error: {e}")
        return None
    
def parse_methane(data: bytearray): # Use specific name
    """
    Parses the methane sensor data.
    Assumes value is a 2-byte, little-endian, unsigned integer.
    Applies scaling factor (*10) to get PPM.
    """
    try:
        # '<' means little-endian, 'H' means unsigned short (2 bytes).
        raw_value = struct.unpack('<H', data)[0]
        # Apply the known scaling factor.
        methane_ppm = raw_value  # Assuming the raw value is in PPM units
        return round(methane_ppm, 2)
    except (struct.error, IndexError) as e:
        # This will catch errors if the data is not 2 bytes long.
        print(f"Error parsing methane data: {e}. Raw data: {data.hex()}")
        return None

# --- Notification-based Sensor Reading Functions ---
async def setup_notifications(client, target_name, char_map):
    """
    Set up notifications for all available sensor characteristics.
    Returns a dict to store incoming notification data.
    """
    notification_data = {}
    
    # Define characteristic mappings for notifications
    sensor_chars = {
        'temperature': [str(TEMP1_HANDLE)],  # Use handle first to avoid UUID duplicates
        'humidity': ['00002a6f-0000-1000-8000-00805f9b34fb'],
        'pressure': ['00002a6d-0000-1000-8000-00805f9b34fb'],
        'methane': ['12345678-1234-5678-1234-56789abcde01']
    }
    
    for sensor_type, possible_uuids in sensor_chars.items():
        for uuid_or_handle in possible_uuids:
            char_key = uuid_or_handle.lower() if not uuid_or_handle.isdigit() else uuid_or_handle
            if char_key in char_map:
                char = char_map[char_key]
                if 'notify' in [prop.lower() for prop in char.properties]:
                    try:
                        # Create notification handler for this sensor
                        def make_handler(sensor_name, sensor_type):
                            def notification_handler(sender, data):
                                print(f"[{sensor_name}] 📡 {sensor_type} notification: {data.hex()} ({len(data)} bytes)")
                                # Parse the data based on sensor type
                                if sensor_type == 'temperature':
                                    parsed = parse_temperature(data)
                                elif sensor_type == 'humidity':
                                    parsed = parse_humidity(data)
                                elif sensor_type == 'pressure':
                                    parsed = parse_pressure(data)
                                elif sensor_type == 'methane':
                                    parsed = parse_methane(data)
                                else:
                                    parsed = None
                                
                                if parsed is not None:
                                    notification_data[sensor_type] = parsed
                                    print(f"[{sensor_name}] ✅ {sensor_type} = {parsed}")
                            return notification_handler
                        
                        handler = make_handler(target_name, sensor_type)
                        if uuid_or_handle.isdigit():
                            # Use handle for subscription
                            await client.start_notify(int(uuid_or_handle), handler)
                        else:
                            # Use UUID for subscription
                            await client.start_notify(uuid_or_handle, handler)
                        print(f"[{target_name}] 🔔 Subscribed to {sensor_type} notifications ({uuid_or_handle})")
                        break  # Found and subscribed, move to next sensor
                        
                    except Exception as e:
                        print(f"[{target_name}] ⚠️ Failed to subscribe to {sensor_type} notifications: {e}")
                        continue
    
    return notification_data

async def wait_for_notifications(target_name, notification_data, timeout_seconds=10):
    """
    Wait for notification data to arrive, with timeout.
    Returns True if we got at least some sensor data.
    """
    print(f"[{target_name}] ⏳ Waiting up to {timeout_seconds}s for sensor notifications...")
    
    start_time = asyncio.get_event_loop().time()
    while (asyncio.get_event_loop().time() - start_time) < timeout_seconds:
        if len(notification_data) > 0:
            print(f"[{target_name}] ✅ Received {len(notification_data)} sensor notifications")
            return True
        await asyncio.sleep(0.5)  # Check every 500ms
    
    print(f"[{target_name}] ⏰ Timeout waiting for notifications")
    return False

async def try_wake_up_sensors(client, target_name, char_map):
    """
    Attempt to wake up sensors by writing to command characteristics.
    """
    # Look for command characteristics (write-without-response or write)
    command_characteristics = []
    
    for uuid, char in char_map.items():
        props = [prop.lower() for prop in char.properties]
        if ('write-without-response' in props or 'write' in props) and len(str(uuid)) > 20:
            command_characteristics.append(char)
    
    for char in command_characteristics:
        try:
            # Try common wake-up commands
            wake_commands = [
                b'\x01',          # Wake up sensors
                b'\x02',          # Start continuous readings  
                b'\xFF',          # General activation
                b'\x01\x01',      # Extended wake up
            ]
            
            for cmd in wake_commands:
                try:
                    await client.write_gatt_char(char.uuid, cmd, response=False)
                    print(f"[{target_name}] 📤 Sent wake-up command {cmd.hex()} to {char.uuid}")
                    await asyncio.sleep(0.5)  # Give sensor time to respond
                except Exception as e:
                    continue  # Try next command
                    
        except Exception as e:
            print(f"[{target_name}] ⚠️ Failed to send command to {char.uuid}: {e}")
            continue

async def discover_and_read_sensors(client, target_name):
    """
    Discovers available services/characteristics and attempts to read sensor data
    using notification-based approach first, then fallback to polling.
    """
    sensor_data = {}

    try:
        print(f"[{target_name}] Discovering services and characteristics...")
        services = client.services  # Use property instead of method

        # Build a map of all available characteristics
        char_map = {}
        for service in services:
            print(f"[{target_name}] Service: {service.uuid}")
            for char in service.characteristics:
                print(f"[{target_name}]   Characteristic: {char.uuid} (handle {char.handle}) - {char.properties}")
                char_map[char.uuid.lower()] = char
                char_map[str(char.handle)] = char

        # Send wake-up command to ensure sensors are active (only on first connection)
        print(f"[{target_name}] 📤 Sending sensor wake-up command...")
        await try_wake_up_sensors(client, target_name, char_map)
        await asyncio.sleep(1.0)  # Brief delay for sensor initialization

        print(f"[{target_name}] 📖 Using direct polling for reliable data collection")

        # Fallback to polling if notifications didn't work
        print(f"[{target_name}] 📖 Falling back to polling-based sensor reading...")

        # Temperature reading strategies (multiple fallbacks)
        temp_value = await try_read_temperature(client, target_name, char_map)
        if temp_value is not None:
            sensor_data["temperature"] = temp_value

        # Humidity reading strategies
        hum_value = await try_read_humidity(client, target_name, char_map)
        if hum_value is not None:
            sensor_data["humidity"] = hum_value

        # Pressure reading strategies
        pres_value = await try_read_pressure(client, target_name, char_map)
        if pres_value is not None:
            sensor_data["pressure"] = pres_value

        # Methane reading strategies
        methane_value = await try_read_methane(client, target_name, char_map)
        if methane_value is not None:
            sensor_data["methane"] = methane_value

        return sensor_data
    except BleakError:
        raise
    except Exception as e:
        print(f"[{target_name}] Error during service discovery: {e}")
        raise

async def safe_read_characteristic(client, target_name, identifier, description):
    """Safely read a characteristic by UUID or handle with error handling."""
    try:
        if isinstance(identifier, int) or identifier.isdigit():
            print(f"[{target_name}] Reading {description} from handle {identifier}...")
            data = await client.read_gatt_char(int(identifier))
        else:
            print(f"[{target_name}] Reading {description} from UUID {identifier}...")
            data = await client.read_gatt_char(identifier)
        
        print(f"[{target_name}] {description} raw data: {data.hex()} ({len(data)} bytes)")
        return data
    except Exception as e:
        print(f"[{target_name}] Failed to read {description} from {identifier}: {e}")
        return None

async def try_read_temperature(client, target_name, char_map):
    """Try multiple strategies to read temperature data."""
    # Strategy 1: Use predefined handle
    data = await safe_read_characteristic(client, target_name, TEMP1_HANDLE, "temperature (handle)")
    if data:
        temp = parse_temperature(data)
        if temp is not None:
            return temp
    
    # Strategy 2: Use standard temperature UUID
    temp_uuid = "00002a6e-0000-1000-8000-00805f9b34fb"  # Standard temperature UUID
    if temp_uuid.lower() in char_map:
        data = await safe_read_characteristic(client, target_name, temp_uuid, "temperature (standard UUID)")
        if data:
            temp = parse_temperature(data)
            if temp is not None:
                return temp
    
    # Strategy 3: Search for temperature-like characteristics
    for uuid, char in char_map.items():
        if "temp" in str(uuid).lower() and "read" in [prop.lower() for prop in char.properties]:
            data = await safe_read_characteristic(client, target_name, char.uuid, "temperature (discovered)")
            if data:
                temp = parse_temperature(data)
                if temp is not None:
                    return temp
    
    print(f"[{target_name}] No valid temperature characteristic found")
    return None

async def try_read_humidity(client, target_name, char_map):
    """Try multiple strategies to read humidity data."""
    # Strategy 1: Use predefined UUID
    if HUMIDITY_CHARACTERISTIC_UUID.lower() in char_map:
        data = await safe_read_characteristic(client, target_name, HUMIDITY_CHARACTERISTIC_UUID, "humidity (predefined UUID)")
        if data:
            hum = parse_humidity(data)
            if hum is not None:
                return hum
    
    # Strategy 2: Use standard humidity UUID
    std_hum_uuid = "00002a6f-0000-1000-8000-00805f9b34fb"
    if std_hum_uuid.lower() in char_map:
        data = await safe_read_characteristic(client, target_name, std_hum_uuid, "humidity (standard UUID)")
        if data:
            hum = parse_humidity(data)
            if hum is not None:
                return hum
    
    # Strategy 3: Search for humidity-like characteristics
    for uuid, char in char_map.items():
        if "hum" in str(uuid).lower() and "read" in [prop.lower() for prop in char.properties]:
            data = await safe_read_characteristic(client, target_name, char.uuid, "humidity (discovered)")
            if data:
                hum = parse_humidity(data)
                if hum is not None:
                    return hum
    
    print(f"[{target_name}] No valid humidity characteristic found")
    return None

async def try_read_pressure(client, target_name, char_map):
    """Try multiple strategies to read pressure data."""
    # Strategy 1: Use predefined UUID
    if PRESSURE_CHARACTERISTIC_UUID.lower() in char_map:
        data = await safe_read_characteristic(client, target_name, PRESSURE_CHARACTERISTIC_UUID, "pressure (predefined UUID)")
        if data:
            pres = parse_pressure(data)
            if pres is not None:
                return pres
    
    # Strategy 2: Use standard pressure UUID
    std_pres_uuid = "00002a6d-0000-1000-8000-00805f9b34fb"
    if std_pres_uuid.lower() in char_map:
        data = await safe_read_characteristic(client, target_name, std_pres_uuid, "pressure (standard UUID)")
        if data:
            pres = parse_pressure(data)
            if pres is not None:
                return pres
    
    # Strategy 3: Search for pressure-like characteristics
    for uuid, char in char_map.items():
        if ("pres" in str(uuid).lower() or "baro" in str(uuid).lower()) and "read" in [prop.lower() for prop in char.properties]:
            data = await safe_read_characteristic(client, target_name, char.uuid, "pressure (discovered)")
            if data:
                pres = parse_pressure(data)
                if pres is not None:
                    return pres
    
    print(f"[{target_name}] No valid pressure characteristic found")
    return None

async def try_read_methane(client, target_name, char_map):
    """Try multiple strategies to read methane data."""
    # Strategy 1: Use predefined UUID
    if METHANE_CHARACTERISTIC_UUID.lower() in char_map:
        data = await safe_read_characteristic(client, target_name, METHANE_CHARACTERISTIC_UUID, "methane (predefined UUID)")
        if data:
            methane = parse_methane(data)
            if methane is not None:
                return methane
    
    # Strategy 2: Search for methane/gas-like characteristics
    for uuid, char in char_map.items():
        if ("methane" in str(uuid).lower() or "gas" in str(uuid).lower() or "ch4" in str(uuid).lower()) and "read" in [prop.lower() for prop in char.properties]:
            data = await safe_read_characteristic(client, target_name, char.uuid, "methane (discovered)")
            if data:
                methane = parse_methane(data)
                if methane is not None:
                    return methane
    
    # Strategy 3: Try any custom UUIDs that might be sensors
    for uuid, char in char_map.items():
        if len(str(uuid)) > 20 and not str(uuid).startswith("0000") and "read" in [prop.lower() for prop in char.properties]:
            data = await safe_read_characteristic(client, target_name, char.uuid, "methane (custom UUID)")
            if data:
                methane = parse_methane(data)
                if methane is not None and methane > 0:  # Only accept non-zero readings for methane
                    return methane
    
    print(f"[{target_name}] No valid methane characteristic found")
    return None
async def handle_device(target_name: str, device_address: str):
    """Manage connection and reads for a discovered device without performing extra scans."""
    print(f"[{target_name}] Task started for discovered device {device_address}.")
    connect_failures = 0

    while connect_failures < MAX_CONNECT_FAILURES:
        client = BleakClient(device_address, timeout=30.0)

        try:
            print(f"[{target_name}] Attempting connection to {device_address}...")
            await client.connect()
            if not client.is_connected:
                connect_failures += 1
                print(f"[{target_name}] ⚠️ Failed to establish connection. Attempt {connect_failures}/{MAX_CONNECT_FAILURES}.")
                await asyncio.sleep(RECONNECTION_INTERVAL_SECONDS)
                continue

            print(f"[{target_name}] ✅ Connected.")
            connect_failures = 0
            empty_read_cycles = 0

            while client.is_connected:
                print(f"[{target_name}] Reading sensor data...")
                base_sensor_data = {
                    "deviceName": target_name,
                    "deviceMac": device_address,
                    "gatewayId": GATEWAY_ID,
                }

                try:
                    discovered_sensors = await discover_and_read_sensors(client, target_name)
                    sensor_data = {**base_sensor_data, **discovered_sensors}
                    print(f"[{target_name}] Successfully read {len(discovered_sensors)} sensors: {list(discovered_sensors.keys())}")
                except BleakError as e:
                    print(f"[{target_name}] ⚠️ GATT Error reading data: {e}. Will attempt reconnect.")
                    await asyncio.sleep(5)
                    break
                except Exception as e:
                    print(f"[{target_name}] ⚠️ Error during read/parse cycle: {e}")
                    traceback.print_exc()
                    break

                if discovered_sensors:
                    empty_read_cycles = 0
                    topic = MQTT_TOPIC_TEMPLATE.format(gateway_id=GATEWAY_ID)
                    await publish_sensor_data(topic, json.dumps(sensor_data), target_name)
                else:
                    empty_read_cycles += 1
                    print(
                        f"[{target_name}] ⚠️ No sensor data discovered, cycle "
                        f"{empty_read_cycles}/{MAX_EMPTY_READ_CYCLES}."
                    )
                    if empty_read_cycles >= MAX_EMPTY_READ_CYCLES:
                        print(f"[{target_name}] ⚠️ Connected but not receiving data. Forcing reconnect.")
                        break

                wait_time = READ_INTERVAL_SECONDS if not discovered_sensors else READ_INTERVAL_SECONDS * 2
                print(f"[{target_name}] Waiting {wait_time} seconds...")
                await asyncio.sleep(wait_time)

        except BleakError as e:
            connect_failures += 1
            error_msg = str(e).lower()
            if "peer removed pairing information" in error_msg or "code=14" in error_msg:
                print(f"[{target_name}] 🔑 Pairing cache issue detected. Device was likely reflashed.")
                print(f"[{target_name}] 💡 To fix: Go to System Settings > Bluetooth, find {target_name}, click 'i' and 'Forget Device'")
            else:
                print(f"[{target_name}] ❌ BLE Error during connection: {e}")
            print(f"[{target_name}] Retry attempt {connect_failures}/{MAX_CONNECT_FAILURES}.")
        except asyncio.TimeoutError:
            connect_failures += 1
            print(f"[{target_name}] ❌ Timeout during connection. Attempt {connect_failures}/{MAX_CONNECT_FAILURES}.")
        except Exception as e:
            connect_failures += 1
            print(f"[{target_name}] ❌ Unexpected Error: {e}. Attempt {connect_failures}/{MAX_CONNECT_FAILURES}.")
            traceback.print_exc()
        finally:
            try:
                if client.is_connected:
                    print(f"[{target_name}] 🔇 Cleaning up notifications...")
                    try:
                        services = client.services
                        for service in services:
                            for char in service.characteristics:
                                if 'notify' in [prop.lower() for prop in char.properties]:
                                    try:
                                        await client.stop_notify(char.uuid)
                                    except Exception:
                                        pass
                    except Exception:
                        pass

                    await client.disconnect()
                    print(f"[{target_name}] 🔒 Client disconnected cleanly in finally block.")
            except Exception:
                pass

        print(f"[{target_name}] Retrying connection after {RECONNECTION_INTERVAL_SECONDS} seconds...")
        await asyncio.sleep(RECONNECTION_INTERVAL_SECONDS)

    print(f"[{target_name}] Exiting task after repeated connection failures. Waiting for rediscovery.")


async def discover_target_devices():
    """Scan for BLE devices and return matching device names mapped to addresses."""
    print(
        f"🔎 Scanning for BLE devices whose name starts with {TARGET_DEVICE_NAME_PREFIX} "
        f"for {SCAN_TIMEOUT_SECONDS} seconds..."
    )
    devices = await BleakScanner.discover(timeout=SCAN_TIMEOUT_SECONDS)

    matching_devices = {}
    for device in devices:
        device_name = (device.name or "").strip()
        if device_name.startswith(TARGET_DEVICE_NAME_PREFIX):
            matching_devices[device_name] = device.address

    if matching_devices:
        print(f"🔎 Found matching devices: {sorted(matching_devices)}")
    else:
        print(f"🔎 No BLE devices found with name prefix {TARGET_DEVICE_NAME_PREFIX}.")

    return matching_devices


# --- Main Coroutine ---
async def main():
    print("🚀 Starting Multi-Device GATT BLE Gateway...")
    active_tasks = {}

    while True:
        discovered_devices = await discover_target_devices()

        for name, task in list(active_tasks.items()):
            if task.done():
                try:
                    task.result()
                except Exception as e:
                    print(f"[{name}] ⚠️ Device task ended with error: {e}")
                del active_tasks[name]

        for name in sorted(discovered_devices):
            existing_task = active_tasks.get(name)
            if existing_task and not existing_task.done():
                continue

            device_address = discovered_devices[name]
            print(f"[{name}] Starting device task from discovery scan at {device_address}.")
            active_tasks[name] = asyncio.create_task(handle_device(name, device_address))
            await asyncio.sleep(0.5)

        await asyncio.sleep(DEVICE_DISCOVERY_INTERVAL_SECONDS)


# --- Script Execution ---
if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        print("\n🛑 Stopping gateway by user request.")
    except Exception as e:
         print(f"❌ CRITICAL: Main loop encountered an unrecoverable error: {e}")
         traceback.print_exc()
    finally:
        # Clean up MQTT connection on exit
        if mqtt_client.is_connected():
            mqtt_client.loop_stop()
            mqtt_client.disconnect()
            print("MQTT client disconnected.")
        print("Gateway stopped.")
