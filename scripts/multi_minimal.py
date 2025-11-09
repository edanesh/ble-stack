import asyncio
import paho.mqtt.client as mqtt
import json
import struct
from bleak import BleakClient, BleakScanner
from bleak.exc import BleakError

# --- Configuration ---
MQTT_BROKER_HOST = "localhost" #"192.168.0.44" 
MQTT_BROKER_PORT = 1883
MQTT_TOPIC_TEMPLATE = "ble/gateway/{gateway_id}/event"
GATEWAY_ID = "ble_gateway_01"

# Target sensor device names
TARGET_DEVICE_NAMES = {
    "QUAN-01",
    "QUAN-02", 
    "QUAN-03",
    "QUAN-04",
    "QUAN-05"
}

# BLE Configuration
TEMP1_HANDLE = 17
TEMP2_HANDLE = 20  # MCU temperature
HUMIDITY_CHARACTERISTIC_UUID = "00002a6f-0000-1000-8000-00805f9b34fb"
PRESSURE_CHARACTERISTIC_UUID = "00002a6d-0000-1000-8000-00805f9b34fb"
METHANE_CHARACTERISTIC_UUID = "12345678-1234-5678-1234-56789abcde01"
WAKE_UP_CHARACTERISTIC_UUID = "da2e7828-fbce-4e01-ae9e-261174997c48"

# Configuration
READ_INTERVAL_SECONDS = 60
RECONNECTION_INTERVAL_SECONDS = 30
SCAN_TIMEOUT_SECONDS = 15.0
ENABLE_WAKE_UP_COMMANDS = False  # Set to False if wake-up not needed

# --- MQTT Setup ---
mqtt_client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2)

def on_connect(client, userdata, flags, rc, properties=None):
    if rc == 0:
        print("✅ Connected to MQTT Broker!")

mqtt_client.on_connect = on_connect
try:
    mqtt_client.connect(MQTT_BROKER_HOST, MQTT_BROKER_PORT, 60)
    mqtt_client.loop_start()
except Exception as e:
    print(f"❌ CRITICAL: Could not connect to MQTT Broker: {e}")

# --- Data Parsing Functions ---
def parse_temperature(data):
    try:
        if len(data) == 4:
            temp_value = struct.unpack('<i', data[0:4])[0]
            return temp_value / 100.0
        elif len(data) == 2:
            temp_value = struct.unpack('<h', data)[0]
            return temp_value / 100.0
        else:
            return None
    except Exception:
        return None

def parse_humidity(data):
    try:
        if len(data) == 2:
            humidity_value = struct.unpack('<H', data)[0]
            return humidity_value / 100.0
        elif len(data) == 4:
            return struct.unpack('<f', data)[0]
        else:
            return None
    except Exception:
        return None

def parse_pressure(data):
    try:
        if len(data) == 4:
            pressure_value = struct.unpack('<I', data)[0]
            return round(pressure_value / 10000.0, 2)
        elif len(data) == 2:
            pressure_value = struct.unpack('<H', data)[0]
            return round(pressure_value / 100.0, 2)
        else:
            return None
    except Exception:
        return None

def parse_methane(data):
    try:
        raw_value = struct.unpack('<H', data)[0]
        methane_ppm = raw_value * 10.0
        return round(methane_ppm, 2)
    except Exception:
        return None

# --- Device Handling Function ---
async def handle_device(target_name: str):
    print(f"[{target_name}] Task started. Looking for device...")
    device = None
    
    while True:
        try:
            # Use BleakScanner.find_device_by_name in a guarded way. If the adapter fails
            # Bleak may raise; catch those exceptions and retry instead of allowing
            # the whole process to crash.
            try:
                device = await BleakScanner.find_device_by_name(target_name, timeout=SCAN_TIMEOUT_SECONDS)
            except Exception as e:
                # Likely adapter failure or internal scanner crash. Log and retry after delay.
                print(f"[{target_name}] ⚠️ BLE adapter/scan error: {e}. Will retry scan in {RECONNECTION_INTERVAL_SECONDS}s.")
                await asyncio.sleep(RECONNECTION_INTERVAL_SECONDS)
                continue
            if not device:
                print(f"[{target_name}] ✗ Device not found during scan. Will retry after {RECONNECTION_INTERVAL_SECONDS}s.")
                await asyncio.sleep(RECONNECTION_INTERVAL_SECONDS)
                continue

            print(f"[{target_name}] ✓ Device found: {device.address}. Attempting connection...")

            client = BleakClient(device, timeout=30.0)

            try:
                await client.connect()
                if client.is_connected:
                    print(f"[{target_name}] ✅ Connected.")
                    
                    # Send wake-up command to ensure sensors are active (if enabled)
                    if ENABLE_WAKE_UP_COMMANDS:
                        try:
                            await client.write_gatt_char(WAKE_UP_CHARACTERISTIC_UUID, b'\x01', response=False)
                            await asyncio.sleep(1.0)  # Wait for sensor initialization
                        except Exception:
                            pass  # Continue if wake-up fails

                    while client.is_connected:
                        sensor_data = {"deviceName": target_name, "deviceMac": device.address, "gatewayId": GATEWAY_ID}
                        read_successful = True
                        
                        try:
                            # Read sensor data
                            temp_data = await client.read_gatt_char(TEMP1_HANDLE)
                            await asyncio.sleep(0.1)
                            temp_mcu_data = await client.read_gatt_char(TEMP2_HANDLE)
                            await asyncio.sleep(0.1)
                            hum_data = await client.read_gatt_char(HUMIDITY_CHARACTERISTIC_UUID)
                            await asyncio.sleep(0.1)
                            pres_data = await client.read_gatt_char(PRESSURE_CHARACTERISTIC_UUID)
                            await asyncio.sleep(0.1)
                            methane_data = await client.read_gatt_char(METHANE_CHARACTERISTIC_UUID)

                            # Parse and add to payload
                            temp = parse_temperature(temp_data)
                            temp_mcu = parse_temperature(temp_mcu_data)
                            hum = parse_humidity(hum_data)
                            pres = parse_pressure(pres_data)
                            methane = parse_methane(methane_data)

                            if temp is not None: sensor_data["temperature"] = temp
                            if temp_mcu is not None: sensor_data["temperature_mcu"] = temp_mcu
                            if hum is not None: sensor_data["humidity"] = hum
                            if pres is not None: sensor_data["pressure"] = pres
                            if methane is not None: sensor_data["methane"] = methane

                        except BleakError as e:
                            print(f"[{target_name}] ⚠️ GATT Error: {e}. Will attempt reconnect.")
                            read_successful = False
                            await asyncio.sleep(5)
                            break
                        except Exception as e:
                            print(f"[{target_name}] ⚠️ Error during read: {e}")
                            read_successful = False
                            await asyncio.sleep(READ_INTERVAL_SECONDS / 2)

                        # Publish to MQTT if successful
                        if read_successful and len(sensor_data) > 3:
                            if mqtt_client.is_connected():
                                topic = MQTT_TOPIC_TEMPLATE.format(gateway_id=GATEWAY_ID)
                                result, _ = mqtt_client.publish(topic, json.dumps(sensor_data))
                                if result == 0:
                                    print(f"[{target_name}] ✔️ Published data.")
                                else:
                                    print(f"[{target_name}] ❌ Failed to publish data.")
                            else:
                                print(f"[{target_name}] ⚠️ MQTT client disconnected.")

                        await asyncio.sleep(READ_INTERVAL_SECONDS)
                else:
                    print(f"[{target_name}] ⚠️ Failed to establish connection.")

            except Exception as e:
                print(f"[{target_name}] ❌ Exception during connect/session: {e}")
            finally:
                try:
                    if client and client.is_connected:
                        await client.disconnect()
                except Exception:
                    pass

        except BleakError as e:
            error_msg = str(e).lower()
            if "peer removed pairing information" in error_msg or "code=14" in error_msg:
                print(f"[{target_name}] 🔑 Pairing cache issue detected. Device was likely reflashed.")
            else:
                print(f"[{target_name}] ❌ BLE Error: {e}. Retrying...")
        except Exception as e:
            print(f"[{target_name}] ❌ Unexpected Error: {e}. Retrying...")
        
        print(f"[{target_name}] Retrying connection after {RECONNECTION_INTERVAL_SECONDS} seconds...")
        await asyncio.sleep(RECONNECTION_INTERVAL_SECONDS)

# --- Main Coroutine ---
async def main():
    print("🚀 Starting Multi-Device GATT BLE Gateway...")
    tasks = []
    for name in sorted(TARGET_DEVICE_NAMES):
        tasks.append(asyncio.create_task(handle_device(name)))
        await asyncio.sleep(0.5)  # Stagger startup
    await asyncio.gather(*tasks)

# --- Script Execution ---
if __name__ == "__main__":
    # Run the main asyncio loop inside a restart loop. If the BLE adapter or the
    # asyncio event loop crashes for any reason, catch the exception, wait, and
    # restart the whole main loop. This prevents the script from exiting in the
    # field when the adapter fails transiently.
    try:
        while True:
            try:
                asyncio.run(main())
                # If main ever returns normally, break out (clean shutdown)
                break
            except KeyboardInterrupt:
                print("\n🛑 Stopping gateway by user request.")
                break
            except Exception as e:
                # Log and restart after a pause
                print(f"❌ CRITICAL: Main loop crashed: {e}. Restarting in {RECONNECTION_INTERVAL_SECONDS}s...")
                try:
                    # Best-effort clean up: stop MQTT loop if active
                    if mqtt_client.is_connected():
                        mqtt_client.loop_stop()
                        mqtt_client.disconnect()
                except Exception:
                    pass
                asyncio.sleep(RECONNECTION_INTERVAL_SECONDS)
        
    finally:
        try:
            if mqtt_client.is_connected():
                mqtt_client.loop_stop()
                mqtt_client.disconnect()
        except Exception:
            pass
        print("Gateway stopped.")