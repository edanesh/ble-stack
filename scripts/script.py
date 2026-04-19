import asyncio
import sys
from bleak import BleakScanner, BleakClient, BleakError
import paho.mqtt.client as mqtt
import json
import struct
from datetime import datetime

# --- Configuration ---
BLE_DEVICE_NAME = "QUAN-4CF49657"  # Set sensor name
BLE_DEVICE_ADDRESS = None  # Or set MAC address directly eg "C0:CE:86:B4:B2:97"


TEMP1_CHARACTERISTIC_UUID = "00002a6e-0000-1000-8000-00805f9b34fb"  # Standard temp UUID
TEMP2_CHARACTERISTIC_UUID = "00002a6e-0000-1000-8000-00805f9b34fb"  # Set this if you have a second, different temp UUID
TEMP1_CHARACTERISTIC_HANDLE = 17
TEMP2_CHARACTERISTIC_HANDLE = 20
HUMIDITY_CHARACTERISTIC_UUID = "00002a6f-0000-1000-8000-00805f9b34fb"  # Standard humidity UUIDdocker
PRESSURE_CHARACTERISTIC_UUID = "00002a6d-0000-1000-8000-00805f9b34fb"  # Standard pressure UUID
CUSTOM_CHARACTERISTIC_UUID = "12345678-1234-5678-1234-56789abcde01"

MQTT_BROKER_HOST = "localhost" # "192.168.0.44"
MQTT_BROKER_PORT = 1884 # edit as needed
MQTT_TOPIC_TEMPLATE = "ble/gateway/{gateway_id}/event"
GATEWAY_ID = "ble_gateway_01"

SCAN_DURATION = 15.0
READ_INTERVAL = 60  # seconds between successful readings
RECONNECTION_INTERVAL = 15 # seconds to wait before trying to reconnect


class BLETemperatureSensor:
    def __init__(self):
        self.client = None
        self.mqtt_client = None
        self.device_address = BLE_DEVICE_ADDRESS
        self.device_name = BLE_DEVICE_NAME

    async def scan_for_device(self):
        """Scan for BLE device by name"""
        print(f"Scanning for device '{BLE_DEVICE_NAME}'...")
        devices = await BleakScanner.discover(timeout=SCAN_DURATION)

        for device in devices:
            print(f"Found: {device.name} ({device.address})")
            if device.name and BLE_DEVICE_NAME.lower() in device.name.lower():
                self.device_address = device.address
                self.device_name = device.name
                print(f"Target device found: {self.device_name} ({self.device_address})")
                return True

        print(f"✗ Device '{BLE_DEVICE_NAME}' not found during scan.")
        return False

    def on_connect(self, client, userdata, flags, rc, properties=None):
        if rc == 0:
            print("Connected to MQTT Broker!")
        else:
            print(f"Failed to connect to MQTT, return code {rc}\n")

    def setup_mqtt(self):
        """Setup MQTT client"""
        try:
            self.mqtt_client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2)
        except AttributeError:
            self.mqtt_client = mqtt.Client()

        self.mqtt_client.on_connect = self.on_connect

        try:
            self.mqtt_client.connect(MQTT_BROKER_HOST, MQTT_BROKER_PORT, 60)
            self.mqtt_client.loop_start()
        except ConnectionRefusedError:
            print("Connection refused. Is the MQTT broker running?")
            raise
        except Exception as e:
            print(f"Failed to connect to MQTT broker: {e}")
            raise

    def parse_temperature(self, data):
        try:
            if len(data) == 4:
                temp_value = struct.unpack('<i', data[0:4])[0]
                return temp_value / 100.0
            elif len(data) == 2:
                temp_value = struct.unpack('<h', data)[0]
                return temp_value / 100.0
            else:
                return None
        except Exception as e:
            print(f"Error parsing temperature data: {data.hex()}, error: {e}")
            return None

    def parse_humidity(self, data):
        try:
            if len(data) == 2:
                humidity_value = struct.unpack('<H', data)[0]
                return humidity_value / 100.0
            elif len(data) == 4:
                return struct.unpack('<f', data)[0]
            else:
                return None
        except Exception as e:
            print(f"Error parsing humidity data: {data.hex()}, error: {e}")
            return None

    def parse_pressure(self, data):
        try:
            if len(data) == 4: # uint32, Pa * 100
                pressure_value = struct.unpack('<I', data)[0]
                return pressure_value / 10000.0 # Convert Pa*100 to hPa
            elif len(data) == 2: # uint16, Pa
                pressure_value = struct.unpack('<H', data)[0]
                return pressure_value / 100.0 # Convert Pa to hPa
            else:
                return None
        except Exception as e:
            print(f"Error parsing pressure data: {data.hex()}, error: {e}")
            return None

    # def parse_custom_data(self, data):
    #     return data.hex()
    
    def parse_custom_data(self, data: bytearray):
        """
        Parses the methane sensor data and returns the RAW integer value.
        The value is a 2-byte, little-endian, unsigned integer.
        """
        try:
            # '<' means little-endian, 'H' means unsigned short (2 bytes).
            raw_value = struct.unpack('<H', data)[0]
            return raw_value # assuming raw value from methane sensor is already in PPM 
        except (struct.error, IndexError) as e:
            print(f"Error parsing methane data: {e}. Raw data: {data.hex()}")
            return None
    
    async def read_characteristic(self, client, handle, uuid, name, parser_func, key_name=None):
        """Helper to read a characteristic by handle (preferred) or UUID."""
        if not handle and not uuid:
            return None, None
        
        key_name = key_name or name.lower().replace(" ", "")

        try:
            data = None
            if handle:
                data = await client.read_gatt_char(handle)
            else:
                data = await client.read_gatt_char(uuid)

            value = parser_func(data)
            if value is not None:
                if isinstance(value, (int, float)):
                    rounded_value = round(value, 2)
                    print(f"  {name}: {rounded_value}")
                    return key_name, rounded_value
                else:
                    print(f"  {name}: {value}")
                    return key_name, value
            else:
                print(f"  Failed to parse {name}. Raw: {data.hex()}")
        except BleakError as e:
            err_msg = f"UUID: {uuid}" if not handle else f"Handle: {handle}"
            print(f"  Could not read {name} ({err_msg}): {e}")
        except Exception as e:
            print(f" Unexpected error reading {name}: {e}")

        return None, None


    async def read_all_sensors(self, client):
        print("\n Reading sensor data...")
        sensor_data = {}

        key, val = await self.read_characteristic(client, TEMP1_CHARACTERISTIC_HANDLE, TEMP1_CHARACTERISTIC_UUID, "Temperature", self.parse_temperature, key_name="temperature")
        if key: sensor_data[key] = val
        
        key, val = await self.read_characteristic(client, TEMP2_CHARACTERISTIC_HANDLE, TEMP2_CHARACTERISTIC_UUID, "Temperature_mcu", self.parse_temperature, key_name="temperature_mcu")
        if key: sensor_data[key] = val

        key, val = await self.read_characteristic(client, None, HUMIDITY_CHARACTERISTIC_UUID, "Humidity", self.parse_humidity)
        if key: sensor_data[key] = val

        key, val = await self.read_characteristic(client, None, PRESSURE_CHARACTERISTIC_UUID, "Pressure", self.parse_pressure)
        if key: sensor_data[key] = val

        key, val = await self.read_characteristic(client, None, CUSTOM_CHARACTERISTIC_UUID, "Methane", self.parse_custom_data)
        if key: sensor_data[key] = val

        return sensor_data if sensor_data else None

    def publish_sensor_data(self, sensor_data):
        try:
            payload = { "deviceName": self.device_name, "deviceMac": self.device_address, "gatewayId": GATEWAY_ID, **sensor_data }
            topic = MQTT_TOPIC_TEMPLATE.format(gateway_id=GATEWAY_ID)
            result = self.mqtt_client.publish(topic, json.dumps(payload))
            if result[0] == 0:
                print(f"Published data for {self.device_name}")
            else:
                print(f"Failed to publish MQTT message (Code: {result[0]})")
        except Exception as e:
            print(f"✗ Error publishing to MQTT: {e}")

    async def run(self):
        if not self.device_address and not await self.scan_for_device():
            return
        self.setup_mqtt()
        print(f"\nStarting BLE Gateway for {self.device_name} ({self.device_address})... Press Ctrl+C to stop.")
        print(f"Reading every {READ_INTERVAL}s\n")

        while True:
            try:
                if not self.client or not self.client.is_connected:
                    print(f"Connecting to {self.device_address}...")
                    self.client = BleakClient(self.device_address)
                    await self.client.connect(timeout=20.0)
                    print(f"Connected to {self.device_name}")

                sensor_data = await self.read_all_sensors(self.client)
                if sensor_data:
                    self.publish_sensor_data(sensor_data)
                    await asyncio.sleep(READ_INTERVAL)
                else:
                    print("Failed to read any sensor data, will retry shortly.")
                    await asyncio.sleep(RECONNECTION_INTERVAL)
            except BleakError as e:
                print(f"BLE Error: {e}. Connection lost...")
                self.client = None
                await asyncio.sleep(RECONNECTION_INTERVAL)
            except asyncio.TimeoutError:
                print(f"Connection timed out...")
                self.client = None
                await asyncio.sleep(RECONNECTION_INTERVAL)
            except Exception as e:
                print(f"An unexpected error occurred: {e}")
                self.client = None
                await asyncio.sleep(RECONNECTION_INTERVAL)

    async def stop(self):
        print("\nStopping BLE Gateway.")
        if self.client and self.client.is_connected:
            await self.client.disconnect()
        if self.mqtt_client:
            self.mqtt_client.loop_stop(); self.mqtt_client.disconnect()
        print("Cleanup complete")

async def main():
    sensor = BLETemperatureSensor()
    try:
        await sensor.run()
    except KeyboardInterrupt:
        print("\nKeyboardInterrupt detected. Stopping...")
    except Exception as e:
        print(f"An unhandled error occurred in main: {e}")
    finally:
        await sensor.stop()

if __name__ == "__main__":
    asyncio.run(main())