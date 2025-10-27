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
MQTT_BROKER_HOST = "192.168.0.44" #"localhost" if running from Pi directly
MQTT_BROKER_PORT = 1883
#MQTT_TOPIC = "ble/gateway/{gateway_id}/event"
MQTT_TOPIC_TEMPLATE = "ble/gateway/{gateway_id}/event"
GATEWAY_ID = "ble_gateway_01"

# TODO: Define ALL your target sensor names here
TARGET_DEVICE_NAMES = {
    "QUAN-01",
    "QUAN-02",
    "QUAN-03",
    "QUAN-04",
    "QUAN-05"
}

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

# --- MQTT Setup ---
mqtt_client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2)

# Basic logging for diagnostics (set to DEBUG for more verbosity)
logging.basicConfig(level=logging.INFO)

def on_connect(client, userdata, flags, rc, properties=None):
    if rc == 0:
        print("✅ Connected to MQTT Broker!")
    else:
        print(f"❌ Failed to connect to MQTT Broker, return code {rc}\n")

mqtt_client.on_connect = on_connect
try:
    mqtt_client.connect(MQTT_BROKER_HOST, MQTT_BROKER_PORT, 60)
    mqtt_client.loop_start()
except Exception as e:
    print(f"❌ CRITICAL: Could not connect to MQTT Broker on startup: {e}")
    # Consider exiting or implementing retry logic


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
        methane_ppm = raw_value * 10.0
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
            
    except Exception as e:
        print(f"[{target_name}] Error during service discovery: {e}")
        
    return sensor_data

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
async def handle_device(target_name: str):
    """Manages finding, connecting, and reading data for a single target device name."""
    print(f"[{target_name}] Task started. Looking for device...")
    device = None
    
    while True: # Outer loop for finding/reconnecting
        # Find the device by name
        try:
            device = await BleakScanner.find_device_by_name(target_name, timeout=SCAN_TIMEOUT_SECONDS)
            if not device:
                print(f"[{target_name}] ✗ Device not found during scan. Will retry after {RECONNECTION_INTERVAL_SECONDS}s.")
                await asyncio.sleep(RECONNECTION_INTERVAL_SECONDS)
                continue # Go back to scanning

            rssi = getattr(device, 'rssi', None)
            if rssi is not None:
                print(f"[{target_name}] ✓ Device found: {device.address} (RSSI {rssi} dBm). Attempting connection...")
            else:
                print(f"[{target_name}] ✓ Device found: {device.address}. Attempting connection...")

            # Use explicit client.connect()/disconnect() to control backoff/retries more reliably.
            client = BleakClient(device, timeout=30.0)

            try:
                await client.connect()
                if client.is_connected:
                    print(f"[{target_name}] ✅ Connected.")

                    while client.is_connected: # Inner loop for reading data while connected
                        print(f"[{target_name}] Reading sensor data...")
                        base_sensor_data = {"deviceName": target_name, "deviceMac": device.address, "gatewayId": GATEWAY_ID}
                        read_successful = True
                        
                        try:
                            # Use discovery-based robust sensor reading
                            discovered_sensors = await discover_and_read_sensors(client, target_name)
                            
                            # Merge discovered sensor data with base data
                            sensor_data = {**base_sensor_data, **discovered_sensors}
                            
                            print(f"[{target_name}] Successfully read {len(discovered_sensors)} sensors: {list(discovered_sensors.keys())}")

                        except BleakError as e:
                            print(f"[{target_name}] ⚠️ GATT Error reading data: {e}. Will attempt reconnect.")
                            read_successful = False
                            # Give device a moment to recover before reconnect attempt
                            await asyncio.sleep(5)
                            break # Break inner loop to trigger reconnect
                        except Exception as e:
                            print(f"[{target_name}] ⚠️ Error during read/parse cycle: {e}")
                            traceback.print_exc()
                            read_successful = False
                            # Wait and retry reading in the next cycle
                            await asyncio.sleep(READ_INTERVAL_SECONDS / 2) 

                        # --- Publish to MQTT if read was successful ---
                        if read_successful and len(discovered_sensors) > 0 : # Check if we have actual sensor fields
                             if mqtt_client.is_connected():
                                topic = MQTT_TOPIC_TEMPLATE.format(gateway_id=GATEWAY_ID)
                                result, _ = mqtt_client.publish(topic, json.dumps(sensor_data))
                                if result == 0:
                                    print(f"[{target_name}] ✔️ Published data.")
                                else:
                                    print(f"[{target_name}] ❌ Failed to publish data.")
                             else:
                                print(f"[{target_name}] ⚠️ MQTT client disconnected, cannot publish.")
                        elif read_successful:
                             print(f"[{target_name}] ⚠️ No sensor data discovered, nothing to publish.")


                        # Wait before next read cycle (longer for notification mode)
                        wait_time = READ_INTERVAL_SECONDS if len(discovered_sensors) == 0 else READ_INTERVAL_SECONDS * 2
                        print(f"[{target_name}] Waiting {wait_time} seconds...")
                        await asyncio.sleep(wait_time)
                else:
                    print(f"[{target_name}] ⚠️ Failed to establish connection after finding device.")
            except Exception as e:
                print(f"[{target_name}] ❌ Exception during connect/session: {e}")
                traceback.print_exc()
            finally:
                try:
                    if client and client.is_connected:
                        # Clean up notifications before disconnecting
                        print(f"[{target_name}] 🔇 Cleaning up notifications...")
                        try:
                            # Stop all notifications (best effort)
                            services = client.services
                            for service in services:
                                for char in service.characteristics:
                                    if 'notify' in [prop.lower() for prop in char.properties]:
                                        try:
                                            await client.stop_notify(char.uuid)
                                        except:
                                            pass  # Ignore errors during cleanup
                        except:
                            pass  # Ignore errors during cleanup
                            
                        await client.disconnect()
                        print(f"[{target_name}] 🔒 Client disconnected cleanly in finally block.")
                except Exception:
                    # ignore errors on final disconnect
                    pass

        except BleakError as e:
            error_msg = str(e).lower()
            if "peer removed pairing information" in error_msg or "code=14" in error_msg:
                print(f"[{target_name}] 🔑 Pairing cache issue detected. Device was likely reflashed.")
                print(f"[{target_name}] 💡 To fix: Go to System Settings > Bluetooth, find {target_name}, click 'i' and 'Forget Device'")
                print(f"[{target_name}] 🔄 Will retry connection attempt...")
            else:
                print(f"[{target_name}] ❌ BLE Error during connection/scan: {e}. Retrying...")
        except asyncio.TimeoutError:
             print(f"[{target_name}] ❌ Timeout during scan/connection. Retrying...")
        except Exception as e:
            print(f"[{target_name}] ❌ Unexpected Error: {e}. Retrying...")
            traceback.print_exc()
        
        # General wait before retrying connection/scan loop
        print(f"[{target_name}] Retrying connection/scan after {RECONNECTION_INTERVAL_SECONDS} seconds...")
        await asyncio.sleep(RECONNECTION_INTERVAL_SECONDS)


# --- Main Coroutine ---
async def main():
    print("🚀 Starting Multi-Device GATT BLE Gateway...")
    # Create and start a task for each device name in our target list,
    # staggering startups to avoid bursting many simultaneous connections.
    tasks = []
    for name in sorted(TARGET_DEVICE_NAMES):
        tasks.append(asyncio.create_task(handle_device(name)))
        # Small stagger between starting tasks (helps adapters that struggle with many connects)
        await asyncio.sleep(0.5)

    # Run all tasks concurrently and indefinitely
    await asyncio.gather(*tasks)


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
