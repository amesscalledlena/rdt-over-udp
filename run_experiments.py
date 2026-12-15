import csv, hashlib, os, re, subprocess, sys, time
from concurrent.futures import ThreadPoolExecutor, as_completed

FILE = "input2mb.bin"                                     # 2 MB of random bytes (Part 5)
SEEDS = [1, 2, 3]                                         # Every configuration with 3 seeds
LOSSES = [0, 0.01, 0.05, 0.1, 0.2]                        # Plot 1: throughput vs loss
WINDOWS = [1, 2, 4, 8, 16, 32, 64]                        # Plot 2: throughput vs window size
PARALLEL = 10                                             # Number of runS at the same time
PACKETS = 2000                                            # 2,000,000 bytes / 1000 bytes per packet

def file_hash(path):                                      # Same check as Get-FileHash
    with open(path, "rb") as f:
        return hashlib.sha256(f.read()).hexdigest()

def make_jobs():                                          # List every protocol, loss, window and seed that part 5 needs
    jobs = set()
    for seed in SEEDS:
        for loss in LOSSES:                               # Plot 1, alll three protocols
            for protocol in ["sw", "gbn", "sr"]:
                jobs.add((protocol, loss, 16, seed))
        for w in WINDOWS:                                 # Plot 2, only gbn and sr
            for protocol in ["gbn", "sr"]:
                jobs.add((protocol, 0.05, w, seed))

    order = {"gbn": 0, "sw": 1, "sr":2}                   # Slowest first
    return sorted(jobs, key=lambda j: (order[j[0]], -j[1], -j[2]))

def run_one(job_id, protocol, l, w, seed):                # Run one transfer and return its result as a dictionary
    port = 1000 + job_id                                  # Unique id for each run
    name = f"{protocol}_p{l}_n{w}_s{seed}"
    out = os.path.join("results", f"{name}.bin")
    options = ["--proto", protocol, "--port", str(port), "--window", str(w), "--loss", str(l), "--delay", "20", "--seed", str(seed)]

    # Start the receiver with no waiting:
    receiver = subprocess.Popen([sys.executable, "receiver.py", *options, "--out", out, "--log", os.path.join("results", f"{name}_receiver.log")])
    time.sleep(0.5)

    # Run the server, with waiting:
    sender = subprocess.run([sys.executable, "sender.py", *options, "--file", FILE, "--timeout", "0.2", "--log", os.path.join("results", f"{name}_sender.log")], capture_output=True, text=True)

    # Wait for the receiver to finish:
    try:
        receiver.wait(timeout=30)
    except subprocess.TimeoutExpired:
        receiver.kill()

    # Pull the numbers out:
    m = re.search(r"time=([\d.]+) throughput_kbps=([\d.]+) sent=(\d+) retx=(\d+)", sender.stdout)
    correct = os.path.exists(out) and file_hash(out) == file_hash(FILE)
    if os.path.exists(out):
        os.remove(out)                                    # Delete the copy


    row = {"proto": protocol, "loss": l, "window": w, "seed": seed, "correct": correct}
    if m:
        row["time"] = float(m.group(1))
        row["throughput_kbps"] = float(m.group(2))
        row["sent"] = int(m.group(3))
        row["resent"] = int(m.group(4))
        row["resent_per_packet"] = int(m.group(4)) / PACKETS    # Part 5 point 3
    return row

def main():
    os.makedirs("results", exist_ok=True)                 # Creating a folder for logs
    jobs = make_jobs()
    print(f"{len(jobs)} runs, {PARALLEL} at a time")

    columns = ["protocol", "loss", "window", "seed", "time", "throughput_kbps", "sent", "resent", "resent_per_packet", "correct"]

    with open("results.csv", "w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=columns)
        writer.writeheader()

        with ThreadPoolExecutor(max_workers=PARALLEL) as pool:
            futures = [pool.submit(run_one, i, *job) for i, job in enumerate(jobs)]
            done = 0
            for fut in as_completed(futures):             # As each run finishes
                row = fut.result()
                writer.writerow(row)                      # Save its row immediately
                f.flush()
                done += 1
                print(f"[{done}/{len(jobs)}] {row['proto']} p={row['loss']} N={row['window']} "
                      f"seed={row['seed']} kbps={row.get('throughput_kbps')} correct={row['correct']}")


if __name__ == "__main__":
    main()

    