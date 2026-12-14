import os
import socket, time, select, argparse, random

from channel import unreliable_send
from common_log import Logger, receive_before
from packet import ACK, DATA, FIN, FIN_ACK, TYPE_NAMES, isCorrupted, make_packet, parse_packet 

def parse_args():
    p = argparse.ArgumentParser()
    p.add_argument("--proto", choices=["sw", "gbn", "sr"], required=True)
    p.add_argument("--host", default="127.0.0.1")
    p.add_argument("--port", type=int, required=True)
    p.add_argument("--file", required=True)
    p.add_argument("--window", type=int, default=8)
    p.add_argument("--seqbits", type=int, default=8)
    p.add_argument("--timeout", type=float, default=0.2)  # seconds
    p.add_argument("--loss", type=float, default=0)
    p.add_argument("--corrupt", type=float, default=0)
    p.add_argument("--delay", type=int, default=0)        # milliseconds
    p.add_argument("--seed", type=int, default=1)
    p.add_argument("--log", default="sender.log")
    return p.parse_args()   

def read_chunks(filename):                              # Read the file in chunks of 1000 bytes and return a list of chunks
    chunks = []
    with open(filename, "rb") as f:
        while True:
            chunk = f.read(1000)                        # Read up to 1000 bytes
            if not chunk:
                break
            chunks.append(chunk)
    return chunks

def run_sw(sock, send_packet, logger, args, chunks):            # Stop-and-Wait protocol
    send = 0                                                    # All the sent DATA packets, including the resent ones
    resend = 0                                                  # The number of resent packets
    seq = 0                                                     # Sequence number

    for chunk in chunks:
        pkt = make_packet(DATA, seq, chunk)                     # Create a DATA packet with the current sequence number and chunk
        logger.log(f"SEND DATA {seq}")
        send_packet(pkt)                                        # Send the packet
        send += 1
        deadline = time.monotonic() + args.timeout              # Start the timer for the timeout

        while True:                                             # Waiting
            reply, _ = receive_before(sock, deadline)           # Wait for a reply until the deadline

            if reply is None:                                   # Timeout
                logger.log(f"TIMEOUT {seq}")
                logger.log(f"RESEND DATA {seq}")
                send_packet(pkt)                                # Resend the packet
                send += 1
                resend += 1
                deadline = time.monotonic() + args.timeout      # Restart the timer
                continue

            if isCorrupted(reply):                              # Corrupted packet
                logger.log("RECV CORRUPT")
                continue

            pty, ack, _, _ = parse_packet(reply)                # Parse the reply packet
            logger.log(f"RECV {TYPE_NAMES[pty]} {ack}")
            if pty == ACK and ack == seq:                       # Got the expected ACK
                break
        seq = 1 - seq                                           # Flip the sequence number for the next packet
    return send, resend, seq

def run_gbn(sock, send_packet, logger, args, chunks):             # Go-Back-N sender
    M = 2 ** args.seqbits                                         # Existing seq numbers, default=256
    N = args.window                                               # Window size
    total = len(chunks)

    base = 0                                                      # Index of the oldest not ACKed packet
    next_indx = 0                                                 # Index of the next new packet to send
    deadline = None                                               # The one timer
    sent = 0                                                      # All of the sent data packets
    resend = 0                                                    # Only the resends

    while base < total:                                           # Until every packet is ACKed
        # Send new packets till the window is filled:
        while next_indx < total and next_indx < base + N:
            seq = next_indx % M                                        # index → number on the wire
            logger.log(f"SEND DATA {seq}")
            send_packet(make_packet(DATA, seq, chunks[next_indx]))
            sent += 1
            if base == next_indx:                                      # first packet in flight →
                deadline = time.monotonic() + args.timeout             # start the timer
            next_indx += 1

        # Wait for an ACK or the timer:
        reply, _ = receive_before(sock, deadline)

        # Timer ran out:
        if reply is None:
            logger.log(f"TIMEOUT { base % M}")                    # Timer is for the oldest packey
            for i in range (base, next_indx):                     # Every packet that is still in flight
                logger.log(f"RESEND DATA {i % M}")
                send_packet(make_packet(DATA, i%M, chunks[i]))
                sent += 1
                resend += 1
            deadline = time.monotonic() + args.timeout            # Restart the timer
            continue

        if isCorrupted(reply):
            logger.log(f"RECV CORRUPT")
            continue

        ptype, ack, _, _ = parse_packet(reply)
        logger.log(f"RECV {TYPE_NAMES[ptype]} {ack}")
        if ptype != ACK:
            continue

        # Good ACK:
        offset = (ack - base) % M                                 # How far past base the ACK is
        if offset < next_indx - base:                             # If it's about a packet in flight
            base = base + offset + 1                              # Everything up to it is done
            if base < next_indx:                                   # Still packets in flight
                deadline = time.monotonic() + args.timeout        # Restart the timer for the new oldest
            else:                                                 # Nothing in flight
                deadline = None                                   # Stop the timer

    return sent, resend, total % M                                # next seq number, used for FIN

def run_sr(sock, send_packet, logger, args, chunks):              # Selective Repeat sender
    M = 2 ** args.seqbits                                         # Existing seqs, default=256
    N = args.window                                               # Window size
    total = len(chunks)

    base = 0                               # Index of the oldest not ACKed packet
    next_indx = 0                          # Index of the next new packet to send
    acked = [False] * total                # acked[i] is true once the packet i is ACKed
    deadlines = {}                         # One timer per packet in flight
    sent = 0                               # All the sent data packets
    resent = 0                             # Resends only

    while base < total:                    # Until every packet is ACKed 
        # Fılling the window:
        while next_indx < total and next_indx < base + N:
            seq = next_indx % M
            logger.log(f"SEND DATA {seq}")
            send_packet(make_packet(DATA, seq, chunks[next_indx]))
            sent += 1
            deadlines[next_indx] = time.monotonic() + args.timeout     # start the packet's timer
            next_indx += 1

        # Wait until a packet arrives or the first timer runs out:
        earliest = min(deadlines.values())
        reply, _ = receive_before(sock, earliest)

        # Timeout -> Resend the timeouted packets:
        if reply is None:
            now = time.monotonic()
            for i in list(deadlines):
                if deadlines[i] <= now:
                    logger.log(f"TIMEOUT {i % M}")
                    logger.log(f"RESEND DATA {i % M}")
                    send_packet(make_packet(DATA, i % M, chunks[i]))
                    sent += 1
                    resent += 1
                    deadlines[i] = now + args.timeout
            continue

        if isCorrupted(reply):
            logger.log(f"RECV CORRUPT")
            continue

        ptype, ack, _, _ = parse_packet(reply)
        logger.log(f"RECV {TYPE_NAMES[ptype]} {ack}")
        if ptype != ACK:
            continue

        # ACK for a packet in flight:
        offset = (ack - base) % M                                 # How far past the base is it
        if offset < next_indx - base:                             # It's about a packet in flight
            i = base + offset                                     # Its index
            if not acked[i]:                                      # First ACK for this packet
                acked[i] = True
                del deadlines[i]                                  # Stop the timer
            while base < next_indx and acked[base]:               # Slide base over ACKed packets in a row
                base += 1
    return sent, resent, total % M

def close_connection (sock, send_packet, logger, args, fin_seq):  # Close the connection by sending a FIN packet and waiting for a FINACK
    fin = make_packet(FIN, fin_seq)                               # Create a FIN packet with the current sequence number and no data

    for attempt in range (10) :                                   # First try = SEND, the others = RESEND
        if attempt == 0:
            event = "SEND"
        else:
            event = "RESEND"

        logger.log(f"{event} FIN {fin_seq}")
        send_packet(fin)                                           # Send the FIN packet
        deadline = time.monotonic() + args.timeout                 # Start the timer

        while True:
            reply, _ = receive_before(sock, deadline)              # Wait for a reply until the deadline
            
            if reply is None:                                      # Timeout
                logger.log(f"TIMEOUT {fin_seq}")
                break                                              # Go back to the outer loop to resend

            if isCorrupted(reply):                                 # Corrupted packet
                logger.log("RECV CORRUPT")
                continue

            ptype, num, _, _ = parse_packet(reply)                 # Parse the reply packet
            logger.log(f"RECV {TYPE_NAMES[ptype]} {num}")
            if ptype == FIN_ACK and num == fin_seq:               # Receiver got our FIN, done.
                return True
    return False                                                   # Gave up after 10 tries, return failure
        
def main():
    args = parse_args()
    logger = Logger(args.log)
    rng = random.Random(args.seed)

    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)      # Create a UDP socket
    sock.bind(("", 0))                                           # Bind the socket to any available port
    receiver_addr = (args.host, args.port)

    def send_packet(packet):
        unreliable_send(sock, packet, receiver_addr, args.loss, args.corrupt, args.delay, rng, logger.log)

    # --- smoke test: send ONE packet (the protocols replace this part) ---
    chunks = read_chunks(args.file)                    # cut the file into pieces
    start = time.monotonic()                           # start the stopwatch

    if args.proto == "sw":
        sent, retx, next_seq = run_sw(sock, send_packet, logger, args, chunks)
    elif args.proto == "gbn":
        sent, retx, next_seq = run_gbn(sock, send_packet, logger, args, chunks)
    elif args.proto == "sr":
        sent, retx, next_seq = run_sr(sock, send_packet, logger, args, chunks)

    elapsed = time.monotonic() - start                 # stop the stopwatch: all data is ACKed
    close_connection(sock, send_packet, logger, args, next_seq)   # say goodbye

    size = os.path.getsize(args.file)                  # file size in bytes
    kbps = size * 8 / 1000 / elapsed                   # bytes → bits → kilobits, per second
    print(f"SUMMARY bytes={size} time={elapsed:.3f} throughput_kbps={kbps:.2f} sent={sent} retx={retx}")

    logger.close()

if __name__ == "__main__":
    main()