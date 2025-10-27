import asyncio
from bleak import BleakScanner

async def main():
    print("Scanning for BLE devices for 10 seconds...")
    devices = await BleakScanner.discover(timeout=10.0)

    if not devices:
        print("No devices found.")
        return

    print("\n--- Discovered Devices ---")
    for device in devices:
        # device.name might be None if the device doesn't broadcast a name
        name = device.name if device.name else "Unknown/Unnamed"
        address = device.address
        print(f"Name: {name:<30} Address: {address}")
    print("------------------------")

if __name__ == "__main__":
    try:
        asyncio.run(main())
    except Exception as e:
        print(f"An error occurred: {e}")
        print("Ensure Bluetooth is turned on and Terminal has permission (System Settings > Privacy & Security > Bluetooth).")
