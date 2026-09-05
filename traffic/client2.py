from scapy.all import *
import time

while True:
    send(IP(dst="traffic1")/TCP(dport=80), verbose=0)
    print("TCP packet sent from client2")
    time.sleep(2)
