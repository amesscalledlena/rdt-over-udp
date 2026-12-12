import random
from packet import make_packet, parse_packet, isCorrupted, DATA
from channel import unreliable_send


# Pack then parse must give the same fields back
p = make_packet(DATA, 42, b"some test data")
ptype, seq, length, payload = parse_packet(p)
assert (ptype, seq, length, payload) == (DATA, 42, 14, b"some test data")
print("(a) parsed:", ptype, seq, length, payload)


# Flipping any single bit is detected
count = 0
for byte_pos in range(len(p)):
    for bit_pos in range(8):
        b = bytearray(p)                              # New copy, so only ONE bit is flipped
        b[byte_pos] ^= (1 << bit_pos)                 # Flip that one bit
        assert isCorrupted(bytes(b))                  # The checksum has to catch it
        count += 1
print(f"(b) checked {count} single-bit flips, all detected")


# Loss=0.2, about 20% of packets are dropped
class FakeSocket:                                     # Just counts what is sent
    def __init__(self):
        self.sent = []
    def sendto(self, packet, addr):
        self.sent.append(packet)

sock = FakeSocket()
rng = random.Random(1)
for i in range(10000):
    unreliable_send(sock, p, None, 0.2, 0, 0, rng)    # Loss=0.2, no corruption, no delay
dropped = 10000 - len(sock.sent)                      # Whatever didn't reach the socket was dropped
assert 0.18 < dropped / 10000 < 0.22
print(f"(c) dropped {dropped} of 10000 ({dropped / 100:.1f}%)")