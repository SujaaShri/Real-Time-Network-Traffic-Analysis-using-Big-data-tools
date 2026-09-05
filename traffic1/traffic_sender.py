import requests
import random
import time
import os

MONITOR_URL = "http://monitor:5000/traffic"
SOURCE = os.environ.get("SOURCE", "unknown")

PROTOCOLS = ["TCP", "UDP", "ICMP", "HTTP", "HTTPS"]
IPS = [f"192.168.{random.randint(0,255)}.{random.randint(1,254)}" for _ in range(10)]

def generate_packet():
    return {
        "source_ip": SOURCE,
        "dest_ip": random.choice(IPS),
        "protocol": random.choice(PROTOCOLS),
        "size": random.randint(64, 65535)
    }

print(f"Traffic sender [{SOURCE}] starting...")
while True:
    try:
        packet = generate_packet()
        r = requests.post(MONITOR_URL, json=packet, timeout=3)
        print(f"Sent: {packet} → {r.status_code}")
    except Exception as e:
        print(f"Error sending: {e}")
    time.sleep(random.uniform(0.5, 2.0))
