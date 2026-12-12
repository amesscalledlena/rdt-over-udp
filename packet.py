import struct

DATA = 0        # sender → receiver
ACK = 1         # receiver → sender
FIN = 2         # sender → receiver
FIN_ACK = 3     # receiver → sender
TYPE_NAMES = {DATA: "DATA", ACK: "ACK", FIN: "FIN", FIN_ACK: "FIN_ACK"} 

def checksum(data):
    total = 0
    
    if len(data) % 2 != 0: 
        data += b'\x00'                             # Add a zero byte to the endif the length is odd

    for i in range(0, len(data), 2):
        word = (data[i] << 8) + data[i+1]           # Shift the first byte to the left and put the second byte next to it
        total += word
        total = (total & 0xffff) + (total >> 16)   # Keep the lower 16 bits and add the carry to it
    
    flipped = ~total & 0xffff                  # Flip the bits and keep only the lower 16 bits

    return flipped

def make_packet(packet_type, seq_num, payload=b''):
    header = struct.pack('!BBHHHH', packet_type, 0, seq_num, len(payload), 0, 0) # Placeholder for checksum
    whole_packet = header + payload
    chksum = checksum(whole_packet) # Calculate the checksum of the whole packet
    header = struct.pack('!BBHHHH', packet_type, 0, seq_num, len(payload), chksum, 0)  # Update the checksum in the header
    final_packet = header + payload
    return final_packet

def parse_packet(packet):
    header = packet[:10] # Extract the header (first 10 bytes)
    payload = packet[10:] # Extract the payload (remaining bytes)
    packet_type, _, seq_num, payload_len, chksum, _ = struct.unpack('!BBHHHH', header) # Unpack the header
    return packet_type, seq_num, payload_len, payload

def isCorrupted(packet):
    if checksum(packet) != 0:
        return True
    return False

if __name__ == "__main__": # Test the functions
    p = make_packet(DATA, 5, b"hello")
    print(isCorrupted(p))          # False
    print(parse_packet(p))          # (0, 5, 5, b'hello')

    b = bytearray(p)
    b[12] ^= 1                      # Flip one bit in the payload
    bad = bytes(b)
    print(isCorrupted(bad))        # True