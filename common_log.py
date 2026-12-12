import socket
import time

class Logger:
    def __init__(self, filename):
        self.start = time.monotonic()                           # When the program started
        self.file = open(filename, "w")                         # Open the log file for writing, start fresh each run

    def log(self, msg):
        since_start = time.monotonic() - self.start             # Seconds since the program started
        self.file.write(f"{since_start:.3f} {msg}\n")
        self.file.flush()                                       # Write to the disk

    def close(self):
        self.file.close()                                       # Close the file when done


def receive_before(sock, deadline=None):
    while True:
        if deadline is None:
            sock.settimeout(1.0)                            # No limit but wake up every sec
        else:
            remaining = deadline - time.monotonic()         # How much time is left until the deadline
            if remaining <= 0:
                return None, None                           # Timer expired
            sock.settimeout(remaining)                      # Wait only until the deadline

        try:
            return sock.recvfrom(2048)                      # A packet arrived in time, return it and the sender's address
        except socket.timeout:
            if deadline is None:
                continue                                    # No deadline keep waiting
            return None, None
        except ConnectionResetError:
            continue                                        # Deadline expired, return nothing
        except Exception as e:
            print("Error receiving packet:", e)
            return None, None

if __name__ == "__main__":
    s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    s.bind(("", 9100))
    t = time.monotonic()
    print(receive_before(s, time.monotonic() + 0.3))            # (None, None)
    print(f"waited {time.monotonic() - t:.2f} s")               # Should be about 0.30, not 1.00