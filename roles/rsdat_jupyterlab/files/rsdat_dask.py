"""Dask on Slurm for the RS-DAT workspace (installed by src-component-rsdat).

RSDATSLURMCluster is dask_jobqueue.SLURMCluster for a workspace that shares no filesystem or
private network with the cluster, in a JupyterHub where every user has their own Unix account:

- The scheduler runs in the user's JupyterLab (one cluster at a time per user: the scheduler
  listens on the user's own port, ``jobqueue.slurm.scheduler-options.port``). Workers reach it
  at ``rsdat.scheduler-contact-host``.
- For the other direction, a small gateway job on the cluster runs a SOCKS proxy on a Unix
  socket on its node and forwards it with ``ssh -R <socket here>:<socket there>`` into this
  workspace, as the user, to a socket in their own directory (``rsdat.gateway.socket-dir``,
  mode 700): only they (and root) can use it. This process connects to addresses in
  ``rsdat.gateway.network`` (the workers) through it; other connections go directly. The
  proxy only connects to that network. The SSH server for these tunnels (``rsdat.tunnel``)
  allows nothing but remote forwards to Unix sockets.

TLS is on when the dask config requires encryption (``distributed.comm.require-encryption``),
with the user's own CA and certificate (``distributed.comm.tls.*``, set per user by the
component). dask-jobqueue itself only passes certificate *file paths* to the jobs, which assumes
a shared filesystem; here the job script writes the certificates (and the tunnel key) to the
node's local scratch when the job starts (mode 600, removed when the job ends).

    from rsdat_dask import RSDATSLURMCluster
    from distributed import Client
    cluster = RSDATSLURMCluster()
    cluster.scale(jobs=2)
    client = Client(cluster)       # or Client("tls://...") - TLS settings come from the config
"""
import asyncio
import atexit
import ipaddress
import json
import logging
import os
import secrets
import select
import shlex
import socket
import struct
import subprocess
import threading
import time
from urllib.parse import urlsplit

import dask
from dask_jobqueue import SLURMCluster
from dask_jobqueue.slurm import SLURMJob
from distributed.comm import tcp as _tcp
from distributed.security import Security
from tornado.ioloop import PeriodicCallback
from tornado.iostream import IOStream, StreamClosedError
from tornado.tcpclient import TCPClient

__all__ = ["RSDATSLURMCluster", "RSDATSLURMJob", "RSDATGatewayJob", "worker_scheduler_address"]

logger = logging.getLogger(__name__)

# Directory on the node where the job writes the TLS files (expanded by the job's shell)
REMOTE_TLS_DIR = "$RSDAT_TLS_DIR"
_PEM_DELIMITER = "RSDAT_PEM_END"


def worker_scheduler_address(scheduler_address, contact_host=None):
    """The scheduler address to give the workers: same protocol and port, other host."""
    if contact_host is None:
        contact_host = dask.config.get("rsdat.scheduler-contact-host", default=None)
    if not contact_host or not scheduler_address:
        return scheduler_address
    parts = urlsplit(scheduler_address)
    if not parts.port:
        return scheduler_address
    host = f"[{contact_host}]" if ":" in contact_host else contact_host
    return f"{parts.scheme}://{host}:{parts.port}"


def _pem(value):
    """PEM text of a Security field: in-memory PEM, or the contents of a local file."""
    if "-----BEGIN" in value:
        return value
    with open(value) as f:
        return f.read()


def _private_dir_lines():
    """Job-script lines that create the job's private directory on the node's local scratch,
    removed when the job ends."""
    return [
        'RSDAT_TLS_DIR=$(mktemp -d "${TMPDIR:-/tmp}/rsdat-tls.XXXXXX")',
        "trap 'rm -rf \"$RSDAT_TLS_DIR\"' EXIT",
    ]


def _file_lines(path, text):
    """Job-script lines that write text to path (mode 600)."""
    text = text.strip("\n")
    if _PEM_DELIMITER in text:
        raise ValueError("unexpected heredoc delimiter in file data")
    return [f"(umask 077; cat > \"{path}\") <<'{_PEM_DELIMITER}'", *text.splitlines(), _PEM_DELIMITER]


def ship_worker_security(security, private_dir=True):
    """Job-script lines that write the worker's TLS files on the node, and a Security object
    pointing at those files. (security, []) without TLS files."""
    if security is None:
        return None, []
    worker = security.get_tls_config_for_role("worker")
    if not any(worker.get(k) for k in ("ca_file", "cert", "key")):
        return security, []

    lines = _private_dir_lines() if private_dir else []
    remote = {}
    for key, fname, attr in (("ca_file", "ca.pem", "tls_ca_file"),
                             ("cert", "worker.pem", "tls_worker_cert"),
                             ("key", "worker.key", "tls_worker_key")):
        value = worker.get(key)
        if not value:
            continue
        path = f"{REMOTE_TLS_DIR}/{fname}"
        lines += _file_lines(path, _pem(value))
        remote[attr] = path
    remote_security = Security(
        require_encryption=security.require_encryption,
        tls_ciphers=security.tls_ciphers,
        **remote,
    )
    return remote_security, lines


class RSDATSLURMJob(SLURMJob):
    async def start(self):
        try:
            await super().start()
        except RuntimeError as e:
            message = _refused_hint(self, e)
            # scaling runs in the background: also log it where a notebook shows it ("distributed"
            # logs to the kernel's stderr); the Dask sidebar only shows the worker count
            logging.getLogger("distributed.deploy").error("%s", message)
            raise RuntimeError(message) from None

    def __init__(self, scheduler=None, name=None, security=None, job_script_prologue=None, **kwargs):
        if job_script_prologue is None:
            job_script_prologue = dask.config.get(
                f"jobqueue.{self.config_name}.job-script-prologue", default=None
            ) or []
        remote_security, tls_lines = ship_worker_security(security)
        super().__init__(
            scheduler=worker_scheduler_address(scheduler),
            name=name,
            security=remote_security,
            job_script_prologue=list(job_script_prologue) + tls_lines,
            **kwargs,
        )


def _read(value):
    with open(os.path.expanduser(value)) as f:
        return f.read()


def _tunnel_user(tunnel):
    """The tunnel logs in as this user on the workspace (default: whoever runs this process)."""
    import pwd
    return tunnel.get("user") or pwd.getpwuid(os.getuid()).pw_name


def _tunnel_files(tunnel):
    """Job-script lines that write the tunnel key and the workspace's host key (known_hosts)."""
    host = tunnel["host"]
    port = int(tunnel.get("port", 22))
    name = host if port == 22 else f"[{host}]:{port}"
    known = [f"{name} {line.split()[0]} {line.split()[1]}"
             for line in _read(tunnel["host-key-file"]).splitlines() if line.strip()]
    return (_file_lines(f"{REMOTE_TLS_DIR}/tunnel.key", _read(tunnel["key-file"]))
            + _file_lines(f"{REMOTE_TLS_DIR}/known_hosts", "\n".join(known)))


def _ssh(tunnel, *options):
    """ssh command (one shell line) for the tunnel to the workspace; forwards in "${fwd[@]}"."""
    dest = f"{_tunnel_user(tunnel)}@{tunnel['host']}"
    return " ".join(["ssh", "-N", "-p", str(int(tunnel.get("port", 22))),
                     '-i "$RSDAT_TLS_DIR/tunnel.key"', "-o BatchMode=yes", "-o IdentitiesOnly=yes",
                     '-o UserKnownHostsFile="$RSDAT_TLS_DIR/known_hosts"',
                     "-o StrictHostKeyChecking=yes", "-o ExitOnForwardFailure=yes",
                     "-o ServerAliveInterval=15", "-o ServerAliveCountMax=4", *options,
                     '"${fwd[@]}"', shlex.quote(dest)]), dest


async def _job_state(job):
    """State of a Slurm job from squeue (ENDED when it's no longer listed)."""
    try:
        out = await job._call(["squeue", "--json"])
        jobs = json.loads(out).get("jobs", [])
    except Exception:                     # squeue through the REST API failed: keep waiting
        return "UNKNOWN"
    for j in jobs:
        if str(j.get("job_id")) == str(job.job_id):
            state = j.get("job_state")
            return (state[0] if isinstance(state, list) and state else state) or "UNKNOWN"
    return "ENDED"


_ALIVE = ("PENDING", "CONFIGURING", "RUNNING", "UNKNOWN")


async def _job_times(job):
    """(start, end) of a running job as epoch seconds from squeue, or (None, None)."""
    def num(v):
        if isinstance(v, dict):
            v = v.get("number") if v.get("set", True) and not v.get("infinite") else None
        try:
            return int(v) or None
        except (TypeError, ValueError):
            return None
    try:
        jobs = json.loads(await job._call(["squeue", "--json"])).get("jobs", [])
    except Exception:
        return None, None
    for j in jobs:
        if str(j.get("job_id")) == str(job.job_id):
            return num(j.get("start_time")), num(j.get("end_time"))
    return None, None

# Slurm commands go through the REST API: without a timeout a wrong or unreachable API URL
# leaves a new cluster waiting silently
SLURM_CALL_TIMEOUT = 120
SLURM_UNKNOWN_LIMIT = 120          # seconds of failing squeue while waiting for a job


def _slurm_api_url():
    """The REST API URL the Slurm commands use (PROXY_SLURM_API_URL in their settings)."""
    url = None
    for path in ("/etc/rsdat/slurm.env", os.path.expanduser("~/.config/rsdat/slurm.env")):
        try:
            with open(path) as f:
                for line in f:
                    if line.startswith("PROXY_SLURM_API_URL="):
                        url = line.split("=", 1)[1].strip().strip('"')
        except OSError:
            pass
    return url or os.environ.get("PROXY_SLURM_API_URL") or "(not set)"


def _command_output(error):
    """What a failed Slurm command printed, from dask-jobqueue's error message."""
    text = str(error)
    # dask-jobqueue's message for a failed command: keep what the command itself printed
    for marker in ("stderr:\n", "stdout:\n"):
        if marker in text and text.split(marker, 1)[1].strip():
            text = text.split(marker, 1)[1].split("stderr:\n")[0]
            break
    return " ".join(l.strip() for l in text.splitlines() if l.strip())[:500]


def _slurm_hint(error):
    return (f"The Slurm REST API at {_slurm_api_url()} didn't work: {_command_output(error)}\n"
            "Check the token (rsdat-slurm-token --status) and the API URL (rsdat_slurm_api_url).")


def _refused_hint(job, error):
    return (f"Slurm refused the {job.job_name or 'Dask'} job: {_command_output(error)}\n"
            "Check the job settings: partition and account (rsdat_dask_queue, rsdat_dask_account, "
            "or queue=/account= for this cluster), cores, memory and walltime.")


async def _slurm_preflight():
    """Fail fast and clearly when the Slurm REST API can't be used (wrong URL, no or expired
    token), instead of waiting for a job that was never submitted."""
    try:
        await asyncio.wait_for(SLURMJob._call(["sinfo"]), SLURM_CALL_TIMEOUT)
    except asyncio.TimeoutError:
        raise RuntimeError(_slurm_hint(f"no answer within {SLURM_CALL_TIMEOUT} s")) from None
    except (RuntimeError, OSError) as e:
        raise RuntimeError(_slurm_hint(e)) from None


async def _submit(job):
    """job.start() (sbatch through the REST API) with a time limit and a clear error."""
    try:
        await asyncio.wait_for(job.start(), SLURM_CALL_TIMEOUT)
    except asyncio.TimeoutError:
        raise RuntimeError(_slurm_hint(f"sbatch didn't answer within {SLURM_CALL_TIMEOUT} s")) from None
    except RuntimeError as e:
        # the API answered (the cluster checked it first), so Slurm refused the job itself
        raise RuntimeError(_refused_hint(job, e)) from None


# Runs in the gateway job (with the workers' Python): a SOCKS5 proxy (no authentication) on a
# Unix socket in the job's private directory on the node, which the job's ssh forwards into the
# workspace. It only connects to addresses in the worker network. A CONNECT to the name
# "rsdat-lease" is the lease instead: held open by the workspace process that submitted the job.
# When that process ends in any way (also a crash or kill -9), its lease closes; after <idle>
# seconds without one, the proxy exits and the job ends.
_GATEWAY_PROXY = r"""
import asyncio, ipaddress, os, socket, struct, sys, time
path, idle, net = sys.argv[1], float(sys.argv[2]), ipaddress.ip_network(sys.argv[3], strict=False)
state = {"leases": 0, "last": time.monotonic()}

async def pipe(reader, writer):
    try:
        while True:
            data = await reader.read(65536)
            if not data:
                break
            writer.write(data)
            await writer.drain()
    except OSError:
        pass
    finally:
        writer.close()

async def handle(reader, writer):
    def reply(code):
        writer.write(b"\x05" + bytes([code]) + b"\x00\x01\x00\x00\x00\x00\x00\x00")
    try:
        ver, n = await reader.readexactly(2)
        await reader.readexactly(n)
        if ver != 5:
            return
        writer.write(b"\x05\x00")
        ver, cmd, _, atyp = await reader.readexactly(4)
        if atyp == 1:
            host = socket.inet_ntoa(await reader.readexactly(4))
        elif atyp == 3:
            host = (await reader.readexactly((await reader.readexactly(1))[0])).decode()
        else:
            reply(8)
            return
        port = struct.unpack(">H", await reader.readexactly(2))[0]
        if cmd != 1:
            reply(7)
            return
        if host == "rsdat-lease":
            reply(0)
            await writer.drain()
            state["leases"] += 1
            try:
                while await reader.read(64):
                    pass
            finally:
                state["leases"] -= 1
                state["last"] = time.monotonic()
            return
        try:
            allowed = ipaddress.ip_address(host) in net
        except ValueError:
            allowed = False
        if not allowed:
            reply(2)                        # not allowed: only the worker network
            return
        try:
            up_reader, up_writer = await asyncio.wait_for(asyncio.open_connection(host, port), 15)
        except (OSError, asyncio.TimeoutError):
            reply(5)
            return
        reply(0)
        await writer.drain()
        await asyncio.gather(pipe(reader, up_writer), pipe(up_reader, writer))
    except (asyncio.IncompleteReadError, OSError):
        pass
    finally:
        writer.close()

async def main():
    old = os.umask(0o177)
    await asyncio.start_unix_server(handle, path)
    os.umask(old)
    while True:
        await asyncio.sleep(5)
        if state["leases"] == 0 and time.monotonic() - state["last"] > idle:
            print(f"rsdat: no lease from the workspace for {idle:.0f}s, stopping", flush=True)
            return

asyncio.run(main())
"""


class RSDATGatewayJob(SLURMJob):
    """Gateway job: a SOCKS proxy on the job's node (on a Unix socket), forwarded by ssh to the
    Unix socket ``socket_path`` on this workspace. Connections from this process to the worker
    network go through it. The tunnel is restarted when it drops; the job stops after
    rsdat.gateway.tunnel-give-up seconds without a tunnel, and after rsdat.gateway.idle-timeout
    seconds without a lease from this workspace (a connection through the proxy)."""

    def __init__(self, socket_path, network, worker_scheduler=None, security=None,
                 worker_name="rsdat-gateway", **kwargs):
        cfg = dask.config.get("rsdat.gateway", default={}) or {}
        tunnel = dask.config.get("rsdat.tunnel", default={}) or {}
        prologue = list(dask.config.get(f"jobqueue.{self.config_name}.job-script-prologue",
                                        default=None) or [])
        super().__init__(
            scheduler="tcp://gateway-placeholder:0",
            name="dask-gateway",
            job_name="dask-gateway",
            cores=cfg.get("cores", 1),
            processes=1,
            memory=cfg.get("memory", "1GiB"),
            walltime=cfg.get("walltime"),
            job_extra_directives=list(cfg.get("job-extra-directives") or []),
            job_script_prologue=prologue,
            **kwargs,
        )
        python = dask.config.get(f"jobqueue.{self.config_name}.python")
        self._job_script_prologue = (list(self._job_script_prologue) + _private_dir_lines()
                                     + _tunnel_files(tunnel)
                                     + _file_lines(f"{REMOTE_TLS_DIR}/proxy.py", _GATEWAY_PROXY))
        # Optionally a Dask worker in the same job, on the job's cores and memory (on clusters
        # that charge whole node shares anyway): the worker command of a normal worker job, for
        # the cluster's scheduler on the workspace
        worker = []
        if worker_scheduler:
            remote_security, tls_lines = ship_worker_security(security, private_dir=False)
            self._job_script_prologue += tls_lines
            # the worker gets less than the job, so it can't slow down the tunnel (ssh)
            helper = SLURMJob(scheduler=worker_scheduler_address(worker_scheduler),
                              name=worker_name, processes=1,
                              cores=cfg.get("worker-cores") or cfg.get("cores", 1),
                              memory=cfg.get("worker-memory") or cfg.get("memory", "1GiB"),
                              security=remote_security)
            worker = [helper._command_template + " &", "RSDAT_WORKER_PID=$!"]
        ssh, dest = _ssh(tunnel)
        give_up = int(cfg.get("tunnel-give-up", 600))
        idle = int(cfg.get("idle-timeout", 300))
        q = shlex.quote
        self._command_template = "\n".join([
            # the proxy (and lease); the job ends when it does
            f'{python} "$RSDAT_TLS_DIR/proxy.py" "$RSDAT_TLS_DIR/proxy.sock" {idle} {q(str(network))} &',
            "RSDAT_PROXY_PID=$!",
            "RSDAT_SSH_PID=",
            "RSDAT_WORKER_PID=",
            *worker,
            'trap \'kill $RSDAT_SSH_PID $RSDAT_PROXY_PID $RSDAT_WORKER_PID 2>/dev/null; rm -rf "$RSDAT_TLS_DIR"\' EXIT',
            "for _ in $(seq 60); do",
            '    [ -S "$RSDAT_TLS_DIR/proxy.sock" ] && break',
            '    kill -0 $RSDAT_PROXY_PID 2>/dev/null || { echo "rsdat: the gateway proxy stopped" >&2; exit 1; }',
            "    sleep 1",
            "done",
            # Unix socket on the workspace (in the user's private directory) -> the proxy here
            f'fwd=(-R {q(socket_path)}:"$RSDAT_TLS_DIR/proxy.sock")',
            f'echo "rsdat: gateway into {network} for {dest}, at {socket_path} there"',
            "RSDAT_TUNNEL_OK=$(date +%s)",
            "while kill -0 $RSDAT_PROXY_PID 2>/dev/null; do",
            "    RSDAT_SSH_START=$(date +%s)",
            "    " + ssh + " &",
            "    RSDAT_SSH_PID=$!",
            "    wait -n $RSDAT_PROXY_PID $RSDAT_SSH_PID",
            "    kill -0 $RSDAT_PROXY_PID 2>/dev/null || break",
            "    now=$(date +%s)",
            "    [ $((now - RSDAT_SSH_START)) -ge 60 ] && RSDAT_TUNNEL_OK=$now",
            f"    if [ $((now - RSDAT_TUNNEL_OK)) -ge {give_up} ]; then",
            f'        echo "rsdat: no tunnel to {dest} for {give_up}s, stopping" >&2',
            "        exit 1",
            "    fi",
            '    echo "rsdat: tunnel closed, reconnecting" >&2',
            "    sleep 10",
            "done",
        ])


# --- connections from this process to the workers, through the gateway's proxy ---

_ROUTES = {}            # ipaddress network -> path of the gateway's Unix socket


_LOCAL_IPS = None


def _local_ips():
    """This host's own addresses: connections to them (e.g. the client to the scheduler in this
    JupyterLab) never go through the gateway, also when they lie in the worker network, so they
    don't break when a gateway job is replaced."""
    global _LOCAL_IPS
    if _LOCAL_IPS is None:
        import psutil
        ips = set()
        for addrs in psutil.net_if_addrs().values():
            for a in addrs:
                try:
                    ips.add(ipaddress.ip_address(a.address.split("%")[0]))
                except ValueError:
                    pass
        _LOCAL_IPS = ips
    return _LOCAL_IPS


def _socks_path_for(host):
    try:
        ip = ipaddress.ip_address(host)
    except ValueError:
        return None
    if ip.is_loopback or ip in _local_ips():
        return None
    for net, path in _ROUTES.items():
        if ip in net:
            return path
    return None


def _socks5_request(host, port):
    try:
        address = b"\x01" + socket.inet_aton(host)
    except OSError:
        name = host.encode()
        address = b"\x03" + bytes([len(name)]) + name
    return b"\x05\x01\x00" + address + struct.pack(">H", port)


async def _socks5_connect(stream, host, port):
    """SOCKS5 CONNECT (no authentication) to host:port over an open stream to the proxy."""
    await stream.write(b"\x05\x01\x00")
    if await stream.read_bytes(2) != b"\x05\x00":
        raise StreamClosedError(real_error=OSError("SOCKS proxy refused the greeting"))
    await stream.write(_socks5_request(host, port))
    ver, rep, _, atyp = await stream.read_bytes(4)
    if rep != 0:
        raise StreamClosedError(real_error=ConnectionRefusedError(
            f"gateway could not connect to {host}:{port} (SOCKS reply {rep})"))
    if atyp == 1:
        await stream.read_bytes(4 + 2)
    elif atyp == 4:
        await stream.read_bytes(16 + 2)
    else:
        (n,) = await stream.read_bytes(1)
        await stream.read_bytes(n + 2)


async def _unix_stream(path, max_buffer_size=None):
    sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    stream = IOStream(sock, max_buffer_size=max_buffer_size)
    try:
        await stream.connect(path)
    except BaseException:
        stream.close()
        raise
    return stream


class _GatewayTCPClient(TCPClient):
    """tornado TCPClient for distributed's tcp:// and tls:// connectors: addresses in a routed
    network go through the gateway's proxy on its Unix socket (TLS on top, end to end), the rest
    directly."""

    async def connect(self, host, port, af=socket.AF_UNSPEC, ssl_options=None,
                      max_buffer_size=None, source_ip=None, source_port=None, timeout=None):
        path = _socks_path_for(host)
        if path is None:
            return await super().connect(host, port, af=af, ssl_options=ssl_options,
                                         max_buffer_size=max_buffer_size, source_ip=source_ip,
                                         source_port=source_port, timeout=timeout)
        stream = await _unix_stream(path, max_buffer_size=max_buffer_size)
        try:
            await _socks5_connect(stream, host, int(port))
        except BaseException:
            stream.close()
            raise
        if ssl_options is not None:
            stream = await stream.start_tls(False, ssl_options=ssl_options)
        return stream


def _is_unix(comm):
    sock = getattr(comm, "socket", None)
    return sock is not None and sock.family == socket.AF_UNIX


_orig_set_tcp_timeout = _tcp.set_tcp_timeout
_orig_get_stream_address = _tcp.get_stream_address


def _set_tcp_timeout(comm):
    # TCP keepalive doesn't apply to the Unix socket (ssh has its own keepalive)
    if not _is_unix(comm):
        _orig_set_tcp_timeout(comm)


def _get_stream_address(comm):
    if not comm.closed() and _is_unix(comm):
        return "127.0.0.1:0"            # through the gateway: no local TCP address
    return _orig_get_stream_address(comm)


def _install_gateway_client():
    if not isinstance(_tcp.BaseTCPConnector.client, _GatewayTCPClient):
        _tcp.BaseTCPConnector.client = _GatewayTCPClient(resolver=_tcp._DefaultLoopResolver())
        _tcp.set_tcp_timeout = _set_tcp_timeout
        _tcp.get_stream_address = _get_stream_address


async def _socks_ok(path, timeout=5):
    """Is the gateway's proxy answering on its Unix socket?"""
    try:
        reader, writer = await asyncio.wait_for(asyncio.open_unix_connection(path), timeout)
    except (OSError, asyncio.TimeoutError):
        return False
    try:
        writer.write(b"\x05\x01\x00")
        await writer.drain()
        return await asyncio.wait_for(reader.readexactly(2), timeout) == b"\x05\x00"
    except (OSError, asyncio.TimeoutError, asyncio.IncompleteReadError):
        return False
    finally:
        writer.close()


def _open_lease(path, timeout=10):
    """Blocking: open the lease to the gateway job (a CONNECT to "rsdat-lease" through its
    proxy). None if it can't be opened (yet)."""
    sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    sock.settimeout(timeout)
    try:
        sock.connect(path)
        sock.sendall(b"\x05\x01\x00")
        if sock.recv(2) != b"\x05\x00":
            raise OSError("SOCKS greeting refused")
        sock.sendall(_socks5_request("rsdat-lease", 0))
        reply = sock.recv(10)
        if len(reply) < 2 or reply[1] != 0:
            raise OSError("lease refused")
        sock.setblocking(False)
        return sock
    except OSError:
        sock.close()
        return None


def _lease_alive(sock):
    if sock is None:
        return False
    try:
        ready, _, _ = select.select([sock], [], [], 0)
        if ready and sock.recv(1, socket.MSG_PEEK) == b"":
            return False
    except OSError:
        return False
    return True


def _socket_dir():
    """The user's private directory for the gateways' sockets (created with mode 700)."""
    path = os.path.expanduser(dask.config.get("rsdat.gateway.socket-dir",
                                              default="~/.cache/rsdat/gateway"))
    os.makedirs(path, mode=0o700, exist_ok=True)
    os.chmod(path, 0o700)
    return path


def _new_socket_path():
    return os.path.join(_socket_dir(), f"gw-{os.getpid()}-{secrets.token_hex(4)}.sock")


def _remove_socket(path):
    if path:
        try:
            os.unlink(path)
        except OSError:
            pass


class _Gateway:
    """The gateway job of this process, shared by its clusters: submitted with the first
    cluster, resubmitted when it ends while clusters use it, cancelled with the last one."""

    def __init__(self):
        self._mutex = threading.Lock()
        self.users = 0
        self.job = None
        self.path = None
        self.network = None
        self._starting = False
        self._checking = False
        self._lease = None
        self._retirers = []           # per cluster: retire a worker by name (before a renewal)
        atexit.register(self._cancel_at_exit)

    async def acquire(self, network, worker_scheduler=None, security=None, retire=None):
        with self._mutex:
            self.users += 1
            if retire is not None:
                self._retirers.append(retire)
            first = self.job is None and not self._starting
            if first:
                self._starting = True
        try:
            if first:
                self._worker = (worker_scheduler, security)
                try:
                    await self._start(network)
                finally:
                    self._starting = False
            else:
                while self._starting:
                    await asyncio.sleep(0.5)
                if self.job is None:
                    raise RuntimeError("the Dask gateway job failed to start")
        except BaseException:
            with self._mutex:
                self.users -= 1
                if retire in self._retirers:
                    self._retirers.remove(retire)
            raise

    async def _start(self, network):
        _install_gateway_client()
        self.network = ipaddress.ip_network(network, strict=False)
        path = _new_socket_path()
        job, deadline = await self._launch(network, path)
        _remove_socket(self.path)
        self.job, self.path = job, path
        _ROUTES[self.network] = path
        await self._renew_lease(deadline)
        logger.info("Gateway job %s: connections to %s go through %s", job.job_id, self.network, path)

    async def _launch(self, network, path):
        """Submit a gateway job and wait until its proxy answers on the Unix socket path."""
        cfg = dask.config.get("rsdat.gateway", default={}) or {}
        worker_scheduler, security = getattr(self, "_worker", (None, None))
        self._generation = getattr(self, "_generation", 0) + 1
        # each gateway's worker needs its own name: during a renewal two are connected
        job = RSDATGatewayJob(path, network, worker_scheduler=worker_scheduler,
                              security=security, worker_name=f"rsdat-gateway-{self._generation}")
        job.rsdat_worker_name = f"rsdat-gateway-{self._generation}" if worker_scheduler else None
        await _submit(job)
        timeout = float(cfg.get("start-timeout", 900))
        deadline = time.monotonic() + timeout
        logger.info("Waiting for gateway job %s (at %s)", job.job_id, path)
        unknown_since = None
        while not await _socks_ok(path):
            state = await _job_state(job)
            unknown_since = (unknown_since or time.monotonic()) if state == "UNKNOWN" else None
            if unknown_since and time.monotonic() - unknown_since > SLURM_UNKNOWN_LIMIT:
                await job.close()
                _remove_socket(path)
                raise RuntimeError(_slurm_hint(
                    f"squeue failed for {SLURM_UNKNOWN_LIMIT} s while waiting for gateway job {job.job_id}"))
            if state not in _ALIVE:
                _remove_socket(path)
                raise RuntimeError(
                    f"Dask gateway job {job.job_id} ended ({state}) before its tunnel opened; "
                    "see dask-gateway-<job id>.log in the worker log directory on the cluster")
            if time.monotonic() > deadline:
                await job.close()
                _remove_socket(path)
                raise RuntimeError(f"Dask gateway job {job.job_id} not reachable after "
                                   f"{timeout:.0f}s (state {state}); job cancelled")
            await asyncio.sleep(3)
        return job, deadline

    async def _renew_before_walltime(self):
        """Replace the gateway job before its walltime, without a gap: start a new one on a new
        socket, switch the connections to the workers over once its tunnel works, retire the old
        gateway's worker (its data moves to other workers) and cancel the old job."""
        cfg = dask.config.get("rsdat.gateway", default={}) or {}
        start, end = await _job_times(self.job)
        if not start or not end:
            return
        # 30 minutes before the walltime by default; at most a quarter of the job's walltime,
        # so a short walltime doesn't mean renewing all the time
        before = min(float(cfg.get("renew-before", 1800)), (end - start) / 4)
        if time.time() < end - before:
            return
        old_job, old_lease, old_path = self.job, self._lease, self.path
        logger.info("Gateway job %s ends at %s: starting its replacement", old_job.job_id,
                    time.strftime("%H:%M", time.localtime(end)))
        path = _new_socket_path()
        try:
            job, deadline = await self._launch(str(self.network), path)
        except Exception:
            logger.exception("Could not start a replacement for gateway job %s; trying again "
                             "at the next check", old_job.job_id)
            return
        # new connections to the workers go through the new tunnel; open ones stay on the old
        # tunnel until it closes, then distributed reconnects through the new one
        self.job, self.path, self._lease = job, path, None
        _ROUTES[self.network] = path
        await self._renew_lease(deadline)
        logger.info("Gateway job %s replaced by %s (at %s)", old_job.job_id, job.job_id, path)
        name = getattr(old_job, "rsdat_worker_name", None)
        # retire the old gateway's worker: Dask moves its data to other workers first. If that
        # can't be done (e.g. no other worker has room), try again until shortly before the
        # walltime; what's left on it then is recomputed where possible
        while name and self._retirers:
            try:
                if await asyncio.wait_for(self._retirers[0](name), 300):
                    break
            except Exception as e:
                logger.warning("Retiring %s: %s", name, e)
            if time.time() >= end - 120:
                logger.warning("Could not retire %s before its job's walltime", name)
                break
            await asyncio.sleep(30)
        if old_lease is not None:
            old_lease.close()
        await old_job.close()
        _remove_socket(old_path)

    async def _renew_lease(self, deadline=None):
        """(Re)open the lease; the job ends without one (rsdat.gateway.idle-timeout)."""
        if _lease_alive(self._lease):
            return
        if self._lease is not None:
            self._lease.close()
        self._lease = None
        deadline = deadline or time.monotonic() + 60
        while self._lease is None and time.monotonic() < deadline:
            self._lease = await asyncio.get_running_loop().run_in_executor(
                None, _open_lease, self.path)
            if self._lease is None:
                await asyncio.sleep(2)
        if self._lease is None:
            logger.warning("Could not open the lease to gateway job %s; it will stop after its "
                           "idle timeout unless the next check succeeds", self.job.job_id)

    def _cancel_at_exit(self):
        """At interpreter exit (JupyterLab or a kernel stopping without closing its clusters):
        cancel the gateway job now rather than after its idle timeout."""
        job = self.job
        _remove_socket(self.path)
        if job is None or not job.job_id:
            return
        try:
            subprocess.run(["scancel", str(job.job_id)], timeout=20, capture_output=True)
        except Exception:
            pass                              # the lease timeout ends it anyway

    async def check(self):
        """Resubmit the gateway job if it ended while clusters still use it (e.g. walltime)."""
        with self._mutex:
            if self._checking or self._starting or self.job is None or self.users == 0:
                return
            self._checking = True
        try:
            if await _socks_ok(self.path):
                await self._renew_lease()
                await self._renew_before_walltime()
                return
            state = await _job_state(self.job)
            if state in _ALIVE:
                return
            logger.warning("Gateway job %s ended (%s); submitting a new one", self.job.job_id, state)
            old, self.job = self.job, None
            self._starting = True
            try:
                await self._start(str(self.network))
            except Exception:
                self.job = old          # try again at the next check
                logger.exception("Could not restart the Dask gateway job")
            finally:
                self._starting = False
        finally:
            self._checking = False

    async def release(self, retire=None):
        with self._mutex:
            self.users -= 1
            if retire in self._retirers:
                self._retirers.remove(retire)
            last = self.users == 0
            job = self.job if last else None
            path = self.path if last else None
            if last:
                self.job = None
                self.path = None
                _ROUTES.pop(self.network, None)
                if self._lease is not None:
                    self._lease.close()
                    self._lease = None
        if job is not None:
            await job.close()
        _remove_socket(path)


_GATEWAY = _Gateway()


class RSDATSLURMCluster(SLURMCluster):
    job_cls = RSDATSLURMJob

    def __init__(self, *args, security=None, **kwargs):
        if security is None and dask.config.get("distributed.comm.require-encryption", default=False):
            # the workspace's certificates from the dask config (distributed.comm.tls.*)
            security = Security()
        self._gateway_network = dask.config.get("rsdat.gateway.network", default=None)
        if not self._gateway_network:
            raise ValueError("rsdat.gateway.network (the workers' network) is not set")
        self._gateway_acquired = False
        super().__init__(*args, security=security, **kwargs)

    async def _start(self):
        # jobs are submitted through the Slurm REST API: check it first
        await _slurm_preflight()
        if not self._gateway_acquired:
            # the scheduler (in this process) reaches the workers through the gateway job
            worker_scheduler = None
            if dask.config.get("rsdat.gateway.worker", default=False):
                # the scheduler isn't up yet, but its address is fixed: workers get the contact
                # host with the configured protocol and port
                port = dask.config.get(f"jobqueue.{self.job_cls.config_name}.scheduler-options.port",
                                       default=8786)
                proto = "tls" if self.security is not None and self.security.require_encryption else "tcp"
                worker_scheduler = f"{proto}://0.0.0.0:{int(port)}"
            await _GATEWAY.acquire(self._gateway_network, worker_scheduler, self.security,
                                   retire=self._retire_worker)
            self._gateway_acquired = True
            self.periodic_callbacks["rsdat-gateway"] = PeriodicCallback(_GATEWAY.check, 30_000)
        try:
            await super()._start()
        except BaseException:
            await self._release_gateway()
            raise

    async def _close(self):
        try:
            await super()._close()
        finally:
            await self._release_gateway()

    async def _release_gateway(self):
        if self._gateway_acquired:
            self._gateway_acquired = False
            await _GATEWAY.release(self._retire_worker)

    async def _retire_worker(self, name):
        """Retire a worker by name: the scheduler moves its data to other workers first. Empty
        when it couldn't (the worker keeps running)."""
        return await self.scheduler_comm.retire_workers(names=[name], close_workers=True)

    def _get_worker_security(self, security):
        # dask-jobqueue would dump in-memory credentials to a shared directory and pass paths;
        # RSDATSLURMJob ships the certificates in the job script instead.
        return security
