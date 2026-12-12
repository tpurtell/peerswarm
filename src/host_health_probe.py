# PeerSwarm host health probe (#677). `peerswarm serve` runs it on a host over SSH:
#   python3 -I -c <this file> [--bench | --bench-check]
# and reads the one JSON object it prints. It only reads: nvidia-smi, CUDA init through libcuda, dmesg and /proc.
# With --bench it also runs a ~1 s copy and sync benchmark on CUDA device 0, only if nvidia-smi shows that same GPU
# (matched by UUID) idle; the caller holds the host's GPU lock for it. --bench-check only counts benchmark processes
# still alive (the caller keeps the lock until that is 0).
#
# Each step has its own time limit. A child that does not finish in time is killed and left behind (a process stuck
# in the kernel cannot be waited for), and the step is reported as timed out. Children carry PEERSWARM_HOST_HEALTH=1
# in their environment; if a child of an earlier probe is still alive after a minute, no new GPU call is made (so
# stuck probes never pile up) and that is reported instead.
# The benchmark child also carries PEERSWARM_HOST_HEALTH_BENCH=1, so its end can be confirmed.
# PEERSWARM_HOST_HEALTH_LIBCUDA names another libcuda, for tests.
import json
import os
import re
import subprocess
import sys
import time

MARK = b"PEERSWARM_HOST_HEALTH=1"
BENCH_MARK = b"PEERSWARM_HOST_HEALTH_BENCH=1"
NVSMI_TIMEOUT = 20
CUINIT_TIMEOUT = 20
BENCH_TIMEOUT = 30
DMESG_TIMEOUT = 10
DMESG_WINDOW_S = 3900
DMESG_MAX_LINES = 200
HUNG_AGE_S = 10
STUCK_AGE_S = 60
BENCH_MAX_UTIL_PCT = 10
BENCH_MAX_MEM_MIB = 4096
# Lines a healthy WSL host prints all the time (dxgkio_escape: 593 lines in its first 44 minutes on 2026-12-12) or at
# boot. They are counted, never returned.
NOISE = ("dxgkio_escape: Ioctl failed: -22", "dxgkio_query_adapter_info: Ioctl failed: -2")
KEEP = re.compile(r"dxg|wait_for_completion|blocked for more than|lockup|\bstalls?\b|\bxid\b|\bhung\b|timed out|timeout", re.I)

CUINIT = r"""
import ctypes, json, os, time
t0 = time.monotonic()
lib = ctypes.CDLL(os.environ.get("PEERSWARM_HOST_HEALTH_LIBCUDA", "libcuda.so.1"))
rc = lib.cuInit(0)
n = ctypes.c_int(0)
if rc == 0:
    rc = lib.cuDeviceGetCount(ctypes.byref(n))
ms = (time.monotonic() - t0) * 1e3
uuid = None
if rc == 0 and n.value > 0:
    dev, raw = ctypes.c_int(0), (ctypes.c_ubyte * 16)()
    if lib.cuDeviceGet(ctypes.byref(dev), 0) == 0:
        get = getattr(lib, "cuDeviceGetUuid_v2", None) or lib.cuDeviceGetUuid
        if get(raw, dev) == 0:
            h = bytes(raw).hex()
            uuid = "GPU-%s-%s-%s-%s-%s" % (h[:8], h[8:12], h[12:16], h[16:20], h[20:])
print(json.dumps({"rc": rc, "devices": n.value, "ms": ms, "uuid": uuid}))
"""

BENCH = r"""
import ctypes, json, os, sys, time
c = ctypes.CDLL(os.environ.get("PEERSWARM_HOST_HEALTH_LIBCUDA", "libcuda.so.1"))
U64, SZ, VP, I = ctypes.c_uint64, ctypes.c_size_t, ctypes.c_void_p, ctypes.c_int
for name, args in (("cuMemAlloc_v2", [ctypes.POINTER(U64), SZ]), ("cuMemAllocHost_v2", [ctypes.POINTER(VP), SZ]),
                   ("cuMemsetD32_v2", [U64, ctypes.c_uint, SZ]), ("cuMemcpyDtoD_v2", [U64, U64, SZ]),
                   ("cuMemcpyHtoD_v2", [U64, VP, SZ]), ("cuMemFree_v2", [U64]), ("cuMemFreeHost", [VP]),
                   ("cuDevicePrimaryCtxRetain", [ctypes.POINTER(VP), I]), ("cuCtxSetCurrent", [VP]),
                   ("cuDevicePrimaryCtxRelease_v2", [I]), ("cuDeviceGet", [ctypes.POINTER(I), I])):
    getattr(c, name).argtypes = args
def ck(rc, what):
    if rc != 0:
        print(json.dumps({"error": "%s returned %d" % (what, rc)}))
        sys.exit(0)
t0 = time.monotonic()
ck(c.cuInit(0), "cuInit")
dev, ctx = I(0), VP()
ck(c.cuDeviceGet(ctypes.byref(dev), 0), "cuDeviceGet")
# Benchmark only the GPU whose idle state was checked.
raw = (ctypes.c_ubyte * 16)()
ck((getattr(c, "cuDeviceGetUuid_v2", None) or c.cuDeviceGetUuid)(raw, dev), "cuDeviceGetUuid")
h = bytes(raw).hex()
uuid = "GPU-%s-%s-%s-%s-%s" % (h[:8], h[8:12], h[12:16], h[16:20], h[20:])
if uuid != sys.argv[1]:
    print(json.dumps({"error": "CUDA device 0 is %s, not the GPU checked idle (%s)" % (uuid, sys.argv[1])}))
    sys.exit(0)
ck(c.cuDevicePrimaryCtxRetain(ctypes.byref(ctx), dev), "cuDevicePrimaryCtxRetain")
ck(c.cuCtxSetCurrent(ctx), "cuCtxSetCurrent")
ctx_ms = (time.monotonic() - t0) * 1e3
D, H = 256 << 20, 64 << 20
a, b, h = U64(), U64(), VP()
ck(c.cuMemAlloc_v2(ctypes.byref(a), D), "cuMemAlloc")
ck(c.cuMemAlloc_v2(ctypes.byref(b), D), "cuMemAlloc")
ck(c.cuMemAllocHost_v2(ctypes.byref(h), H), "cuMemAllocHost")
for _ in range(20):
    ck(c.cuMemsetD32_v2(a, 0, 1), "cuMemsetD32")
    ck(c.cuCtxSynchronize(), "cuCtxSynchronize")
lat = []
for _ in range(300):
    s = time.perf_counter()
    r1 = c.cuMemsetD32_v2(a, 1, 1)
    r2 = c.cuCtxSynchronize()
    lat.append(time.perf_counter() - s)
    ck(r1, "cuMemsetD32")
    ck(r2, "cuCtxSynchronize")
lat.sort()
ck(c.cuMemcpyDtoD_v2(b, a, D), "cuMemcpyDtoD")
ck(c.cuCtxSynchronize(), "cuCtxSynchronize")
s = time.perf_counter()
for _ in range(10):
    ck(c.cuMemcpyDtoD_v2(b, a, D), "cuMemcpyDtoD")
ck(c.cuCtxSynchronize(), "cuCtxSynchronize")
dtod = 10 * D / (time.perf_counter() - s) / 1e9
ck(c.cuMemcpyHtoD_v2(a, h, H), "cuMemcpyHtoD")
s = time.perf_counter()
for _ in range(8):
    ck(c.cuMemcpyHtoD_v2(a, h, H), "cuMemcpyHtoD")
ck(c.cuCtxSynchronize(), "cuCtxSynchronize")
htod = 8 * H / (time.perf_counter() - s) / 1e9
c.cuMemFree_v2(a)
c.cuMemFree_v2(b)
c.cuMemFreeHost(h)
c.cuDevicePrimaryCtxRelease_v2(dev)
print(json.dumps({"ctx_ms": ctx_ms, "sync_us": lat[len(lat) // 2] * 1e6, "dtod_gbps": dtod, "htod_gbps": htod,
                  "ms": (time.monotonic() - t0) * 1e3}))
"""


def uptime():
    with open("/proc/uptime") as f:
        return float(f.read().split()[0])


def read(path):
    try:
        with open(path) as f:
            return f.read().strip()
    except OSError:
        return None


def ms_since(t0):
    return round((time.monotonic() - t0) * 1e3, 1)


def run(argv, timeout, bench=False):
    """Run a child with a time limit. On time out, kill its group and do not wait for it."""
    env = dict(os.environ)
    env["PEERSWARM_HOST_HEALTH"] = "1"
    if bench:
        env["PEERSWARM_HOST_HEALTH_BENCH"] = "1"
    t0 = time.monotonic()
    try:
        p = subprocess.Popen(argv, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                             start_new_session=True, env=env)
    except OSError as e:
        return {"ok": False, "ms": ms_since(t0), "error": "could not start %s: %s" % (argv[0], e)}, ""
    try:
        out, err = p.communicate(timeout=timeout)
    except subprocess.TimeoutExpired:
        try:
            os.killpg(p.pid, 9)
        except OSError:
            pass
        return {"ok": False, "ms": ms_since(t0), "timed_out": True, "error": "no answer in %d s" % timeout}, ""
    res = {"ok": p.returncode == 0, "ms": ms_since(t0)}
    if p.returncode != 0:
        tail = err.decode("utf-8", "replace").strip()[-300:]
        res["error"] = tail or "exit status %d" % p.returncode
    return res, out.decode("utf-8", "replace")


def environ_has(pid, mark):
    try:
        with open("/proc/%s/environ" % pid, "rb") as f:
            return mark in f.read().split(b"\0")
    except OSError:
        return False


def bench_alive():
    """Benchmark children still alive (zombies are gone for the GPU and do not count)."""
    n = 0
    for pid in os.listdir("/proc"):
        if not pid.isdigit() or int(pid) == os.getpid():
            continue
        try:
            with open("/proc/%s/stat" % pid) as f:
                st = f.read()
        except OSError:
            continue
        if st[st.rfind(")") + 2:].split()[:1] != ["Z"] and environ_has(pid, BENCH_MARK):
            n += 1
    return n


def scan_procs(now_up):
    """Ages of nvidia-smi processes stuck in D state, and live children of earlier probes."""
    hz = os.sysconf("SC_CLK_TCK")
    hung, stuck = [], 0
    me = os.getpid()
    for pid in os.listdir("/proc"):
        if not pid.isdigit() or int(pid) == me:
            continue
        try:
            with open("/proc/%s/stat" % pid) as f:
                st = f.read()
        except OSError:
            continue
        r = st.rfind(")")
        comm = st[st.find("(") + 1:r]
        fields = st[r + 2:].split()
        try:
            age = now_up - int(fields[19]) / hz
        except (IndexError, ValueError):
            continue
        if comm == "nvidia-smi" and fields[0] == "D" and age >= HUNG_AGE_S:
            hung.append(round(age, 1))
        if age >= STUCK_AGE_S and environ_has(pid, MARK):
            stuck += 1
    return sorted(hung, reverse=True), stuck


def num(x):
    """A number, or None for what nvidia-smi prints when it has none ([N/A], [Not Supported])."""
    try:
        return float(x)
    except ValueError:
        return None


def nvidia_smi():
    res, out = run(["nvidia-smi", "--query-gpu=uuid,utilization.gpu,memory.used,memory.total",
                    "--format=csv,noheader,nounits"], NVSMI_TIMEOUT)
    if res["ok"]:
        try:
            gpus = []
            for row in out.strip().splitlines():
                uuid, util, used, total = [x.strip() for x in row.split(",")[:4]]
                if not uuid.startswith("GPU-"):
                    raise ValueError("no UUID")
                gpus.append({"uuid": uuid, "util_pct": num(util), "mem_used_mib": num(used), "mem_total_mib": num(total)})
            if not gpus:
                raise ValueError("no GPU")
            res["gpus"] = gpus
        except ValueError:
            res.update({"ok": False, "error": "unreadable output: %r" % out[:120]})
    return res


def child_json(code, timeout, args=(), bench=False):
    res, out = run([sys.executable, "-I", "-c", code] + list(args), timeout, bench)
    if res["ok"]:
        try:
            got = json.loads(out.strip().splitlines()[-1])
        except (IndexError, ValueError):
            got = {"error": "unreadable output: %r" % out[:120]}
        if got.get("error"):
            res.update({"ok": False, "error": got["error"]})
        elif got.get("rc", 0) != 0:
            res.update({"ok": False, "error": "cuInit or cuDeviceGetCount returned %s" % got["rc"]})
        else:
            for k, v in got.items():
                if k != "ms":
                    res[k] = v
            if "ms" in got:
                res["inner_ms"] = round(got["ms"], 1)
    return res


def dmesg(now_up):
    res, out = run(["dmesg"], DMESG_TIMEOUT)
    if not res["ok"]:
        return res
    lines, noise, seen = [], 0, 0
    for line in out.splitlines():
        m = re.match(r"^\[\s*(\d+(?:\.\d+)?)\]", line)
        if not m or float(m.group(1)) < now_up - DMESG_WINDOW_S:
            continue
        seen += 1
        if any(n in line for n in NOISE):
            noise += 1
        elif KEEP.search(line):
            lines.append(line[:300])
    res.update({"lines": lines[-DMESG_MAX_LINES:], "noise": noise, "window_lines": seen, "window_s": DMESG_WINDOW_S})
    return res


def bench_gate(nv, cu):
    """Why the benchmark must not run, or None. Only a GPU known to be idle is used: the nvidia-smi row of CUDA
    device 0 (by UUID) with a known use of at most 10% and a known memory use of at most 4 GiB."""
    if not (nv.get("ok") and cu.get("ok")):
        return "an earlier step failed"
    gpu = [g for g in nv.get("gpus", []) if cu.get("uuid") and g["uuid"] == cu["uuid"]]
    if not gpu:
        return "CUDA device 0 (%s) is not a GPU nvidia-smi lists" % cu.get("uuid")
    util, mem = gpu[0]["util_pct"], gpu[0]["mem_used_mib"]
    if util is None or mem is None:
        return "nvidia-smi gives no %s for %s, so it is not known to be idle" % ("GPU use" if util is None else "memory use", cu["uuid"])
    if util > BENCH_MAX_UTIL_PCT or mem > BENCH_MAX_MEM_MIB:
        return "GPU busy (%s%% used, %s MiB)" % (util, mem)
    return None


def main():
    bench = "--bench" in sys.argv[1:]
    up = uptime()
    out = {"v": 1, "uptime_s": round(up, 1), "boot_id": read("/proc/sys/kernel/random/boot_id"),
           "kernel": read("/proc/sys/kernel/osrelease")}
    if "--bench-check" in sys.argv[1:]:
        out["bench_alive"] = bench_alive()
        sys.stdout.write(json.dumps(out) + "\n")
        return
    hung, stuck = scan_procs(up)
    out["hung_nvidia_smi"] = hung
    out["stuck_probe_procs"] = stuck
    if stuck:
        why = "%d process(es) from earlier probes are still stuck" % stuck
        out["nvidia_smi"] = {"ok": False, "skipped": why}
        out["cuda_init"] = {"ok": False, "skipped": why}
    else:
        out["nvidia_smi"] = nvidia_smi()
        out["cuda_init"] = child_json(CUINIT, CUINIT_TIMEOUT)
    out["dmesg"] = dmesg(up)
    if bench:
        why = bench_gate(out["nvidia_smi"], out["cuda_init"])
        if why:
            out["bench"] = {"ok": False, "skipped": why}
        else:
            cu = out["cuda_init"]
            out["bench"] = child_json(BENCH, BENCH_TIMEOUT, [cu["uuid"]], bench=True)
            out["bench"]["uuid"] = cu["uuid"]
        # The caller releases the GPU lock only when no benchmark process is left.
        out["bench_alive"] = bench_alive()
    sys.stdout.write(json.dumps(out) + "\n")
    sys.stdout.flush()


# Tests load the functions without running the probe.
if os.environ.get("PEERSWARM_HOST_HEALTH_NO_MAIN") != "1":
    main()
