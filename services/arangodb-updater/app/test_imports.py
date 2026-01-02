#!/usr/bin/env python3

print("Testing basic imports...")

try:
    import os
    print("✓ os imported")
    
    from app.config import get_settings
    print("✓ config imported")
    
    settings = get_settings()
    print(f"✓ settings created: {settings.service_name}")
    
except Exception as e:
    print(f"✗ Error: {e}")
    import traceback
    traceback.print_exc()

print("Test complete")