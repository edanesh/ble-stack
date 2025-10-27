import paho.mqtt.client as mqtt
import time
import json
import random

# --- Configuration ---
MQTT_BROKER_HOST = "localhost"
MQTT_BROKER_PORT = 1884
# This topic MUST match the topic in telegraf.conf
MQTT_TOPIC_TEMPLATE = "ble/gateway/{gateway_id}/event"

DEVICES = [
    {"name": "PodSensor-A1", "mac": "AA:BB:CC:DD:EE:01"},
    {"name": "PodSensor-B2", "mac": "AA:BB:CC:DD:EE:02"}
]

# --- Main Simulation Logic ---
def on_connect(client, userdata, flags, rc):
    if rc == 0:
        print("✅ Connected to MQTT Broker!")
    else:
        print(f"❌ Failed to connect, return code {rc}\n")

client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION1)
client.on_connect = on_connect

try:
    client.connect(MQTT_BROKER_HOST, MQTT_BROKER_PORT, 60)
except ConnectionRefusedError:
    print("❌ Connection refused. Is the Mosquitto Docker container running?")
    exit()

client.loop_start()
print("🚀 Starting BLE Gateway Simulator... Press Ctrl+C to stop.")

try:
    while True:
        device = random.choice(DEVICES)
        temperature = round(random.uniform(20.0, 25.0), 2)
        humidity = round(random.uniform(45.0, 55.0), 2)
        
        payload = {
            "deviceName": device["name"],
            "deviceMac": device["mac"],
            "gatewayId": "simulated_gateway_01",
            "temperature": temperature,
            "humidity": humidity,
            "battery": round(random.uniform(3.0, 4.2), 2)
        }
        
        topic = MQTT_TOPIC_TEMPLATE.format(gateway_id=payload["gatewayId"])
        result = client.publish(topic, json.dumps(payload))
        
        if result[0] == 0:
            print(f"✔️ Published data for {device['name']}: Temp={temperature}°C")
        else:
            print(f"❌ Failed to send message to topic {topic}")
            
        time.sleep(10)

except KeyboardInterrupt:
    print("\n🛑 Stopping simulator.")
    client.loop_stop()
    client.disconnect()

