from scapy.all import *
import time

while True:
    send(IP(dst="traffic2")/ICMP(), verbose=0)
    print("Ping sent from client1")
    time.sleep(2)
