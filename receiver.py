import socket, time, select, argparse, random

from channel import unreliable_send
from common_log import Logger, receive_before
from packet import ACK, DATA, FIN, FIN_ACK, TYPE_NAMES, isCorrupted, make_packet, parse_packet 

def parse_args():
    p = argparse.ArgumentParser()
    p.add_argument("--proto", choices=["sw", "gbn", "sr"], required=True)
    p.add_argument("--port", type=int, required=True)
    p.add_argument("--out", required=True)
    p.add_argument("--window", type=int, default=8)
    p.add_argument("--seqbits", type=int, default=8)
    p.add_argument("--loss", type=float, default=0)
    p.add_argument("--corrupt", type=float, default=0)
    p.add_argument("--delay", type=int, default=0)
    p.add_argument("--seed", type=int, default=1)
    p.add_argument("--log", default="receiver.log")
    return p.parse_args()

def run_sw(sock, send_packet, logger, out):                     # Stop-and-Wait protocol
    expected = 0

    while True:
        packet, addr = receive_before(sock)                # Wait for a packet to arrive

        if isCorrupted(packet):                                 # Check if the packet is corrupted
            logger.log("RECV CORRUPT")
            continue

        ptype, seq, _, payload = parse_packet(packet)           # Parse the packet
        logger.log(f"RECV {TYPE_NAMES[ptype]} {seq}")

        if ptype == FIN:                                          # Sender is finished
            return seq, addr
        if ptype != DATA:                                       # Anything else will be ignored
            continue

        if seq == expected:                                     # If the sequence number is what we expect
            out.write(payload)                                  # Write the payload to the output file
            logger.log(f"DELIVER {seq}")
            expected = 1-expected                               # Flip the expected sequence number (0 → 1, 1 → 0)

        logger.log(f"SEND ACK {seq}")                           # Send an ACK for the received packet
        send_packet(make_packet(ACK, seq), addr)                        

def run_gbn(sock, send_packet, logger, out, seq_bits):         # Go-Back-N Receiver
    M = 2 ** seq_bits                                           # Number of existing seqs, default=256
    expected = 0                                                # Wanted seq num
    last_ack = M - 1                                            # The last packet in order

    while True:
        packet, addr = receive_before(sock)                     #Wait for a packet

        if isCorrupted(packet):                                 # Received corrupted packet
            logger.log(f"RECV CORRUPT")
            continue

        ptype, seq, _, payload = parse_packet(packet)
        logger.log(f"RECV {TYPE_NAMES[ptype]} {seq}")

        if ptype == FIN:                                        # Sender is finished
            return seq, addr
        if ptype != DATA:                                       # Ignore everything else
            continue

        if seq == expected:
            out.write(payload)                                  # Give it to the file
            logger.log(f"DELIVER {seq}")
            last_ack = seq                                      # It is now the last in order packet
            expected = (expected + 1) % M   

        logger.log(f"SEND ACK {last_ack}")                      #ACK the last in-order packet
        send_packet(make_packet(ACK, last_ack), addr)

def run_sr(sock, send_packet, logger, out, seq_bits, N):        # Selective Repeat receiver
    M = 2**seq_bits                                             # Existing seq numbers, default=256
    rcv_base = 0                                                # Seq of the next packet to be written
    buffer = {}                                                 # Waiting packets will go here

    while True:
        packet, addr = receive_before(sock)                     # Wait for the packet

        if isCorrupted(packet):
            logger.log(f"RECV CORRUPT")
            continue

        ptype, seq, _, payload = parse_packet(packet)
        logger.log(f"RECV {TYPE_NAMES[ptype]} {seq}")

        if ptype == FIN:                                        # Sender is finished
            return seq, addr
        if ptype != DATA:                                       # Ignore everything else
            continue

        offset = (seq - rcv_base) % M                           # How far past rcv_base the packet is
        
        if offset < N:                                          # Inside the window
            if seq not in buffer:                               # Not stored yet
                buffer[seq] = payload                           # Keep it
                if offset != 0:                                 # Not the one we need
                    logger.log(f"BUFFER {seq}")                 # It waits in the buffer
            while rcv_base in buffer:                           # Deliver everything in order and stop at a gap
                out.write(buffer.pop(rcv_base))                 # Take it out of the buffer into the file
                logger.log(f"DELIVER {rcv_base}")
                rcv_base = (rcv_base + 1) % M                   # Need the next one (255 goes to 0)
            logger.log(f"SEND ACK {seq}")
            send_packet(make_packet(ACK, seq), addr)            # Send ACK
        elif offset >= M-N:                                     # N packets before the window
            logger.log(f"SEND ACK {seq}")
            send_packet(make_packet(ACK, seq), addr)            # ACK again


def answer_fin(sock, send_packet, logger, fin_seq, addr):       # Send a FINACK to the senderr
    logger.log(f"SEND FINACK {fin_seq}")
    send_packet(make_packet(FIN_ACK, fin_seq), addr)            # "Got the FIN"
    deadline = time.monotonic() + 2                             # Stay alive for 2 more seconds

    while True:
        packet, addr = receive_before(sock, deadline)           # Wait for a packet to arrive
        
        if packet is None:                                         # Timeout
            return

        if isCorrupted(packet):                                 # Ignore if the packet is corrupted
            logger.log("RECV CORRUPT")
            continue

        ptype, seq, _, _ = parse_packet(packet)                 # Parse the packet
        logger.log(f"RECV {TYPE_NAMES[ptype]} {seq}")           
        if ptype == FIN:                                        # If we get the same FIN again, send another FIN_ACK
            logger.log(f"SEND FINACK {fin_seq}")
            send_packet(make_packet(FIN_ACK, fin_seq), addr)

def main():
    args = parse_args()
    logger = Logger(args.log)
    rng = random.Random(args.seed)

    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)      # Create a UDP socket
    sock.bind(("", args.port))                                   # Bind the socket to the specified port
    out = open(args.out, "wb")                                   # Open the output file for writing in binary mode, "wb" = write bytes

    def send_packet(packet, addr):                               # Receiver's sends go through the bad channel too
        unreliable_send(sock, packet, addr, args.loss, args.corrupt, args.delay, rng, logger.log)

    if args.proto == "sw":
        fin_seq, sender_addr = run_sw(sock, send_packet, logger, out)
    elif args.proto == "gbn":
        fin_seq, sender_addr = run_gbn(sock, send_packet, logger, out, args.seqbits)
    elif args.proto == "sr":
        fin_seq, sender_addr = run_sr(sock, send_packet, logger, out, args.seqbits, args.window)

    out.close()
    answer_fin(sock, send_packet, logger, fin_seq, sender_addr)
    logger.close()


if __name__ == "__main__":
    main()