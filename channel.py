import random, time, threading

from packet import TYPE_NAMES, parse_packet

def unreliable_send(sock, packet: bytes, addr, loss: float, corrupt: float, delay_ms: int, rng, log=None) -> None:
    r1 = rng.random()
    if r1 < loss:
        if log is not None:                                 # If someone gave us a log function, use it
                ptype, seq, _, _ = parse_packet(packet)
                log(f"DROP {TYPE_NAMES[ptype]} {seq}")
        return

    r2 = rng.random()
    if r2 < corrupt:
        b = bytearray(packet)
        byte_pos = rng.randint(0, len(b) - 1)       # random byte in the packet
        bit_pos = rng.randint(0, 7)                 # random bit in range 0-7
        b[byte_pos] ^= 1 << bit_pos                 # flip the bit
        packet = bytes(b)                           # convert back to bytes

    if delay_ms == 0:
        sock.sendto(packet, addr)                   # Send right now with no delays
    else:                                           # Delay the packet by a random amount of time between 0 and delay_ms milliseconds
        delay = rng.uniform(0, delay_ms / 1000)     # Random delay in seconds
        threading.Timer(delay, sock.sendto, args=(packet, addr)).start() # Send later after the delay using a timer, Doesn't wait for the delay to finish, just schedules the sendto to happen after the delay

if __name__ == "__main__": # Testing
    class FakeSocket:
        def __init__(self):
            self.sent = []
        def sendto(self, packet, addr):
            self.sent.append(packet)                # just remember what was "sent"

    sock = FakeSocket()
    rng = random.Random(1)
    for i in range(10000):
        unreliable_send(sock, b"hello world", None, 0.2, 0, 0, rng)
    print(len(sock.sent))                           # should be close to 8000