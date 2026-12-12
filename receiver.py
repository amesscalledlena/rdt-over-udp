import socket, time, select, argparse, random

from common_log import Logger
from packet import TYPE_NAMES, isCorrupted, parse_packet 

def parse_args():
    p = argparse.ArgumentParser()
    p.add_argument("--proto", choices=["sw", "gbn", "sr"], required=True)
    p.add_argument("--port", type=int, required=True)
    p.add_argument("--out", required=True)
    p.add_argument("--window", type=int, default=8)
    p.add_argument("--seqbits", type=int, default=8)
    p.add_argument("--loss", type=float, default=0)
    p.add_argument("--corrupt", type=float, default=0)
    p.add_argument("--delay", type=int, default=0)        # milliseconds
    p.add_argument("--seed", type=int, default=1)
    p.add_argument("--log", default="receiver.log")
    return p.parse_args()

def main():
    args = parse_args()
    logger = Logger(args.log)
    rng = random.Random(args.seed)

    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)      # Create a UDP socket
    sock.bind(("", args.port))                                   # Bind the socket to the specified port
    out = open(args.out, "wb")                                   # Open the output file for writing in binary mode, "wb" = write bytes

    # --- smoke test: receive ONE packet (the protocols replace this part) ---
    packet, sender_addr = sock.recvfrom(2048)                 # waits until a packet arrives
    if isCorrupted(packet):
        logger.log("RECV CORRUPT")
    else:
        ptype, seq, length, payload = parse_packet(packet)
        logger.log(f"RECV {TYPE_NAMES[ptype]} {seq}")
        print("got:", payload)

    out.close()
    logger.close()


if __name__ == "__main__":
    main()