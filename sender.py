import socket, time, select, argparse, random

from channel import unreliable_send
from common_log import Logger, receive_before
from packet import ACK, DATA, TYPE_NAMES, isCorrupted, make_packet, parse_packet 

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
        chunks = read_chunks(args.file)                       # cut the file into pieces

    if args.proto == "sw":
        sent, retx, next_seq = run_sw(sock, send_packet, logger, args, chunks)

    print("done", sent, retx)

    logger.close()

if __name__ == "__main__":
    main()