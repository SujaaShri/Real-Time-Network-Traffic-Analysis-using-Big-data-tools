import requests
import time
import random
import os

TARGET = "http://monitor:5000/traffic"
SOURCE = os.getenv("SOURCE","traffic")

while True:

    data = {
        "source": SOURCE,
        "destination": "server",
        "size": random.randint(100,1000)
    }

    try:
        r = requests.post(TARGET, json=data)
        print("Sent:", data)
    except Exception as e:
        print("Error:", e)

    time.sleep(random.uniform(0.5,2))
