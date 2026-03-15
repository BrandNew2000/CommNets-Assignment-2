import socket
import struct
import time
import threading
import matplotlib.pyplot as plt
from collections import deque

SERVER_IP = "127.0.0.1"
SERVER_PORT = 12345

TOTAL_PACKETS = 200

INITIAL_WINDOW = 2
GROWTH_CAP = 10

QUEUE_DELAY_THRESHOLD = 0.01

BIN_SIZE = 0.1
THROUGHPUT_WINDOW = 1.0

alpha = 0.125
beta = 0.25

client_socket = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
client_socket.settimeout(0.1)

base = 0
next_seq = 0
timer_start = None

cwnd = INITIAL_WINDOW
send_interval = 0.01

lock = threading.Lock()

start_time = time.time()

sent_times = deque()
ack_times = deque()
retrans_times = deque()

sent_tp = []
ack_tp = []
retrans_tp = []
time_axis = []
cwnd_log = []

send_timestamps = {}

srtt = None
rttvar = None
rto = 0.3
base_rtt = None
latest_rtt = None


def now():
    return time.time()


def current_time():
    return now() - start_time


def record_event(queue):

    t = now()
    queue.append(t)

    while queue and t - queue[0] > THROUGHPUT_WINDOW:
        queue.popleft()


def update_rtt(sample):

    global srtt, rttvar, rto, base_rtt

    if base_rtt is None:
        base_rtt = sample
    else:
        base_rtt = min(base_rtt, sample)

    if srtt is None:

        srtt = sample
        rttvar = sample / 2

    else:

        rttvar = (1 - beta) * rttvar + beta * abs(srtt - sample)
        srtt = (1 - alpha) * srtt + alpha * sample

    rto = srtt + 4 * rttvar


def send_packet(seq, retrans=False):

    packet = struct.pack("!I", seq)
    client_socket.sendto(packet, (SERVER_IP, SERVER_PORT))

    send_timestamps[seq] = now()

    if retrans:
        record_event(retrans_times)
    else:
        record_event(sent_times)


def sender():

    global next_seq, timer_start

    while base < TOTAL_PACKETS:

        with lock:

            while next_seq < base + cwnd and next_seq < TOTAL_PACKETS:

                send_packet(next_seq)

                if base == next_seq:
                    timer_start = now()

                next_seq += 1

        time.sleep(send_interval)


def receiver():

    global base, timer_start, latest_rtt

    while base < TOTAL_PACKETS:

        try:

            packet, _ = client_socket.recvfrom(1024)
            ack = struct.unpack("!I", packet)[0]

            with lock:

                if ack >= base:

                    if ack in send_timestamps:

                        sample = now() - send_timestamps[ack]
                        latest_rtt = sample
                        update_rtt(sample)

                    base = ack + 1
                    timer_start = now()

                    record_event(ack_times)

        except socket.timeout:
            pass


def timeout_handler():

    global timer_start

    while base < TOTAL_PACKETS:

        time.sleep(0.01)

        with lock:

            if timer_start is None:
                continue

            if now() - timer_start > rto:

                timer_start = now()

                for seq in range(base, next_seq):
                    send_packet(seq, retrans=True)


def window_controller():

    global cwnd, send_interval

    while base < TOTAL_PACKETS:

        time.sleep(0.1)

        congestion = False

        if base_rtt and latest_rtt:

            queue_delay = latest_rtt - base_rtt

            if cwnd > 8 and queue_delay > QUEUE_DELAY_THRESHOLD:
                congestion = True

        if congestion:

            cwnd = max(2, cwnd - 1)

        else:

            cwnd = min(cwnd * 2, cwnd + GROWTH_CAP)

        if srtt:
            send_interval = srtt / cwnd
        else:
            send_interval = 0.01

        cwnd_log.append((current_time(), cwnd))

        if latest_rtt and base_rtt:

            queue_delay = latest_rtt - base_rtt

            print(
                f"cwnd={cwnd} srtt={srtt:.3f} base={base_rtt:.3f} qdelay={queue_delay:.3f}"
            )


def throughput_monitor():

    while base < TOTAL_PACKETS:

        time.sleep(BIN_SIZE)

        sent_tp.append(len(sent_times))
        ack_tp.append(len(ack_times))
        retrans_tp.append(len(retrans_times))
        time_axis.append(current_time())


def plot_results():

    plt.figure()

    plt.plot(time_axis, sent_tp, label="Sent/sec")
    plt.plot(time_axis, ack_tp, label="ACK/sec")
    plt.plot(time_axis, retrans_tp, label="Retrans/sec")

    plt.xlabel("Time (s)")
    plt.ylabel("Packets/sec")
    plt.title("Transmission Performance")

    plt.legend()
    plt.grid()

    plt.figure()

    t = [x[0] for x in cwnd_log]
    w = [x[1] for x in cwnd_log]

    plt.plot(t, w)

    plt.xlabel("Time (s)")
    plt.ylabel("Congestion Window")
    plt.title("Congestion Window Evolution")

    plt.grid()

    plt.show()


threads = [

    threading.Thread(target=sender),
    threading.Thread(target=receiver),
    threading.Thread(target=timeout_handler),
    threading.Thread(target=throughput_monitor),
    threading.Thread(target=window_controller)

]

for t in threads:
    t.start()

threads[0].join()

while base < TOTAL_PACKETS:
    time.sleep(0.1)

end_time = time.time()

print("All packets delivered")

# ---- Final Throughput Calculation ----

total_time = end_time - start_time
throughput = TOTAL_PACKETS / total_time

print("\n===== Final Statistics =====")
print(f"Total packets delivered : {TOTAL_PACKETS}")
print(f"Total time              : {total_time:.3f} s")
print(f"Throughput              : {throughput:.2f} packets/sec")

plot_results()