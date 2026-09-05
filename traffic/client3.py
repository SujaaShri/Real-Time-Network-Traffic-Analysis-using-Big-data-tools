from scapy.all import *
import time
import random

while True:
    size = random.randint(100,1000)
    payload = "X"*size
    send(IP(dst="traffic1")/TCP(dport=443)/Raw(load=payload), verbose=0)
    print("Large packet sent")
    time.sleep(3)

