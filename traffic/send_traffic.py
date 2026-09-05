import requests
import random
import time
import os

MONITOR_URL = "http://monitor:5000/traffic"
SOURCE = os.environ.get("SOURCE", "unknown")

# Fixed pool of 20 realistic IPs per sender
random.seed(hash(SOURCE) % 1000)
IP_POOL = [f"192.168.{random.randint(1,254)}.{random.randint(1,254)}"
           for _ in range(20)]

# More protocols with realistic weights
PROTOCOLS = ["TCP", "UDP", "ICMP", "HTTP", "HTTPS", "DNS", "FTP", "SSH", "SMTP"]
WEIGHTS = [0.35, 0.20, 0.08, 0.15, 0.12, 0.05, 0.03, 0.01, 0.01]

def generate_packet():
    protocol = random.choices(PROTOCOLS, weights=WEIGHTS, k=1)[0]
    return {
        "src_ip": random.choice(IP_POOL),      # ← Changed: Now real IP
        "dst_ip": random.choice(IP_POOL),      # Also using realistic IP
        "protocol": protocol,
        "packet_size": random.randint(64, 65535)
    }

print(f"Traffic sender [{SOURCE}] starting with 20 IPs...")

while True:
    try:
        packet = generate_packet()
        r = requests.post(MONITOR_URL, json=packet, timeout=3)
        print(f"Sent: {packet} → {r.status_code}")
    except Exception as e:
        print(f"Error sending: {e}")
    time.sleep(random.uniform(0.5, 2.0))
