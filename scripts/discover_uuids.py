import asyncio
from bleak import BleakScanner, BleakClient
import sys

# Standard BLE characteristic descriptions
GATT_DESCRIPTIONS = {
    "00002a6e-0000-1000-8000-00805f9b34fb": "Temperature",
    "00002a6f-0000-1000-8000-00805f9b34fb": "Humidity",
    "00002a6d-0000-1000-8000-00805f9b34fb": "Pressure",
    "00002a19-0000-1000-8000-00805f9b34fb": "Battery Level",
    "00002a1c-0000-1000-8000-00805f9b34fb": "Temperature Celsius",
    "00002a29-0000-1000-8000-00805f9b34fb": "Manufacturer Name",
}

async def discover_all_devices():
    """First, scan and list ALL nearby BLE devices"""
    print("🔍 Scanning for ALL BLE devices (10 seconds)...\n")
    
    try:
        devices = await BleakScanner.discover(timeout=10)
        
        if not devices:
            print("❌ No BLE devices found!")
            print("   - Is Bluetooth enabled?")
            print("   - Are your sensors powered on?")
            print("   - Are they in pairing/advertising mode?")
            return []
        
        print(f"✓ Found {len(devices)} device(s):\n")
        
        for i, device in enumerate(devices, 1):
            rssi = device.rssi if hasattr(device, 'rssi') else "N/A"
            print(f"{i}. {device.name or 'Unknown':<20} | {device.address:<20} | RSSI: {rssi}")
        
        return devices
        
    except Exception as e:
        print(f"❌ Scan error: {e}")
        print(f"   Make sure Bluetooth is enabled and you have permissions")
        return []

async def discover_detailed_uuids(device_name_filter="QUAN"):
    """Discover UUIDs for specific device"""
    print(f"\n{'='*80}")
    print(f"🔍 Looking for devices matching: '{device_name_filter}'")
    print(f"{'='*80}\n")
    
    devices = await BleakScanner.discover(timeout=10)
    
    if not devices:
        print("❌ No devices found during scan")
        return
    
    # Filter matching devices
    matching_devices = [
        d for d in devices 
        if d.name and device_name_filter.lower() in d.name.lower()
    ]
    
    if not matching_devices:
        print(f"❌ No devices found matching '{device_name_filter}'")
        print(f"\n📋 Available devices:")
        for device in devices:
            print(f"   - {device.name or 'Unknown'} ({device.address})")
        return
    
    print(f"✓ Found {len(matching_devices)} matching device(s)\n")
    
    for device in matching_devices:
        print(f"\n{'='*80}")
        print(f"📱 Device: {device.name}")
        print(f"   MAC: {device.address}")
        print(f"{'='*80}\n")
        
        try:
            print("⏳ Connecting...")
            async with BleakClient(device.address, timeout=10.0) as client:
                print("✓ Connected!\n")
                print("📋 SERVICES & CHARACTERISTICS:\n")
                
                service_count = 0
                char_count = 0
                
                for service in client.services:
                    service_count += 1
                    print(f"🔹 Service #{service_count}: {service.uuid}")
                    print(f"   (Handle: {service.handle})\n")
                    
                    for char in service.characteristics:
                        char_count += 1
                        uuid_str = str(char.uuid).lower()
                        description = GATT_DESCRIPTIONS.get(uuid_str, "Custom/Unknown")
                        properties = ", ".join(char.properties) if char.properties else "None"
                        
                        print(f"   ├─ Char #{char_count}")
                        print(f"      UUID: {char.uuid}")
                        print(f"      Name: {description}")
                        print(f"      Handle: {char.handle}")
                        print(f"      Properties: {properties}")
                        
                        # Try to read value
                        if "read" in (char.properties or []):
                            try:
                                value = await client.read_gatt_char(char.uuid)
                                hex_val = value.hex()
                                print(f"      Value (hex): {hex_val}")
                                
                                # Try to decode as string
                                try:
                                    string_val = value.decode('utf-8')
                                    print(f"      Value (string): {string_val}")
                                except:
                                    pass
                                    
                            except Exception as e:
                                print(f"      Value: [Cannot read - {str(e)[:50]}]")
                        
                        print()
                
                print(f"\n✓ Summary: {service_count} services, {char_count} characteristics\n")
                    
        except asyncio.TimeoutError:
            print(f"❌ Connection timeout to {device.address}")
        except Exception as e:
            print(f"❌ Error connecting to {device.address}:")
            print(f"   {type(e).__name__}: {e}\n")

async def main():
    print("🚀 BLE UUID Discovery Tool\n")
    
    # First: Show all available devices
    all_devices = await discover_all_devices()
    
    if not all_devices:
        print("\n⚠️  No devices found. Please check:")
        print("   1. Bluetooth is enabled on this computer")
        print("   2. Your BLE sensors are powered on")
        print("   3. Your sensors are in advertising mode")
        print("   4. You have proper permissions (may need sudo on Linux)\n")
        return
    
    # Second: Detailed scan for specific device
    device_name = input("\n📝 Enter device name to scan (default: QUAN): ").strip() or "QUAN"
    await discover_detailed_uuids(device_name)

if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        print("\n\n⚠️  Scan cancelled by user")
        sys.exit(0)
    except Exception as e:
        print(f"\n❌ Fatal error: {e}")
        sys.exit(1)
