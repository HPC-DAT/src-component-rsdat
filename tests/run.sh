#!/bin/bash
# End-to-end test: a workspace container (Ubuntu + systemd) gets the mock SRC-Nginx and
# rsdat.yml; Dask workers run on a single-node Slurm test cluster (SLURM-CLI-API-Proxy-client's
# testing/slurm-container image) and are submitted through the Slurm REST API. Two users log in
# to JupyterHub: testuser (also the Slurm user) and otheruser, who must not reach testuser's
# Dask cluster or gateway.
#
#   tests/run.sh                 # build images if needed, run playbook, run checks
#   KEEP=1 tests/run.sh          # leave the containers running afterwards
#
# Env:
#   SLURM_IMAGE     Slurm test image (default slurm-cli-proxy-test; build it with
#                   testing/slurm-container in the SLURM-CLI-API-Proxy-client repo). The test
#                   adds an SSH client, iptables and bokeh to it (tests/Dockerfile.slurm).
# The workspace can't connect to the Slurm container except to slurmrestd, as on Snellius.
#   NETWORK_MODE    'bridge' (default: own docker network, works with Docker Desktop) or
#                   'host' (workspace on the host network, for hosts that need a proxy)
#   EXTRA_ENV       extra -e options for the ansible run (e.g. proxy settings)
#   SHARED=1        shared cluster mode: one workspace Slurm token for everyone
#                   (rsdat_shared_cluster); default: testuser stores their own token
set -euo pipefail
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO="$(cd "$HERE/.." && pwd)"
SLURM_IMAGE="${SLURM_IMAGE:-slurm-cli-proxy-test}"
WS_IMAGE="${WS_IMAGE:-rsdat-test-workspace}"
NETWORK_MODE="${NETWORK_MODE:-bridge}"
BLOCKED=1
NET=rsdat-test
WS=rsdat-ws
SLURM=rsdat-slurm

cleanup() { if [ "${KEEP:-0}" != 1 ]; then docker rm -f "$WS" "$SLURM" >/dev/null 2>&1 || true; docker network rm "$NET" >/dev/null 2>&1 || true; fi; }
trap cleanup EXIT

docker image inspect "$SLURM_IMAGE" >/dev/null 2>&1 || { echo "Slurm test image $SLURM_IMAGE not found (see header)"; exit 1; }
# rebuilt when the worker requirements or the Dockerfile change
SLURM_SUM="$(cat "$REPO/worker-image/requirements.txt" "$HERE/Dockerfile.slurm" | sha256sum | cut -c1-12)"
SLURM_TEST_IMAGE="${SLURM_TEST_IMAGE:-$SLURM_IMAGE-rsdat:$SLURM_SUM}"
if ! docker image inspect "$SLURM_TEST_IMAGE" >/dev/null 2>&1; then
    ctx="$(mktemp -d)"
    cp "$HERE/Dockerfile.slurm" "$REPO/worker-image/requirements.txt" "$ctx/"
    docker build ${BUILD_OPTS:-} -t "$SLURM_TEST_IMAGE" --build-arg BASE="$SLURM_IMAGE" -f "$ctx/Dockerfile.slurm" "$ctx"
    rm -rf "$ctx"
fi
docker image inspect "$WS_IMAGE" >/dev/null 2>&1 || docker build ${BUILD_OPTS:-} -t "$WS_IMAGE" -f "$HERE/Dockerfile.workspace" "$HERE"

docker rm -f "$WS" "$SLURM" >/dev/null 2>&1 || true
docker network create "$NET" >/dev/null 2>&1 || true
docker run -d --name "$SLURM" --hostname localhost --network "$NET" -p 6822:6820 --cap-add NET_ADMIN "$SLURM_TEST_IMAGE" >/dev/null

SYSTEMD_OPTS=(--privileged --cgroupns=host -v /sys/fs/cgroup:/sys/fs/cgroup:rw --tmpfs /run --tmpfs /run/lock)
if [ "$NETWORK_MODE" = host ]; then
    docker run -d --name "$WS" --network host "${SYSTEMD_OPTS[@]}" "$WS_IMAGE" >/dev/null
    SLURM_URL="http://localhost:6822"
    # workers in the Slurm container reach the scheduler on the host via the docker network gateway
    CONTACT_HOST="$(docker network inspect -f '{{(index .IPAM.Config 0).Gateway}}' "$NET")"
else
    docker run -d --name "$WS" --hostname "$WS" --network "$NET" "${SYSTEMD_OPTS[@]}" "$WS_IMAGE" >/dev/null
    SLURM_URL="http://$SLURM:6820"
    CONTACT_HOST="$WS"
fi

# the Dask workers (in the Slurm container) must listen on this network
WORKER_NET="$(docker network inspect -f '{{(index .IPAM.Config 0).Subnet}}' "$NET")"
if [ "$BLOCKED" = 1 ]; then
    # like Snellius: the workspace may only reach slurmrestd; everything else must be opened
    # from the cluster side (the scheduler's SSH tunnel)
    if [ "$NETWORK_MODE" = host ]; then
        WS_IP="$CONTACT_HOST"     # the workspace's connections come from the docker gateway
    else
        WS_IP="$(docker inspect -f '{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}' "$WS")"
    fi
    docker exec "$SLURM" iptables -A INPUT -p tcp --syn -s "$WS_IP" ! --dport 6820 -j REJECT --reject-with tcp-reset
    echo "Blocked connections from the workspace to the Slurm container (except port 6820)"
fi

echo -n "Waiting for Slurm"
for _ in $(seq 60); do docker exec "$SLURM" scontrol ping 2>/dev/null | grep -q UP && break; echo -n .; sleep 2; done; echo
TOKEN="$(docker exec "$SLURM" scontrol token username=testuser lifespan=7200 | cut -d= -f2)"

# the CO members' accounts, as SRC creates them on a workspace
# (home directories mode 750, testuser a CO admin)
docker exec "$WS" bash -c 'getent group src_co_admin >/dev/null || groupadd src_co_admin
    id testuser >/dev/null 2>&1 || useradd -m -K HOME_MODE=0750 -u 1001 -s /bin/bash -G src_co_admin testuser
    id otheruser >/dev/null 2>&1 || useradd -m -K HOME_MODE=0750 -u 1002 -s /bin/bash otheruser'

echo "Copying component into the workspace..."
docker exec "$WS" mkdir -p /opt/src-component-rsdat
tar -C "$REPO" --exclude=.git -cf - . | docker exec -i "$WS" tar -C /opt/src-component-rsdat -xf -

run_playbook() {
    # shellcheck disable=SC2086
    # with SRC's strict umask: everything the services and users need must get explicit modes
    docker exec ${EXTRA_ENV:-} -w /opt/src-component-rsdat "$WS" \
        sh -c 'umask 077; exec ansible-playbook "$@"' sh "$@"
}
# As on SRC workspaces: root's "python3" is a uv-managed Python in /root/.local (which rsdat
# can't use); the environment must still be made from Ubuntu's /usr/bin/python3
echo "== root's python3: a uv-managed Python in /root/.local"
docker exec "$WS" bash -c 'set -e; [ -x /usr/local/bin/python3 ] && exit 0
    /usr/bin/python3 -m venv /tmp/uv-bootstrap && /tmp/uv-bootstrap/bin/pip install -q uv
    UV_SYSTEM_CERTS=1 /tmp/uv-bootstrap/bin/uv python install -q 3.12
    ln -s "$(ls -d /root/.local/share/uv/python/cpython-3.12*/bin/python3.12 | head -1)" /usr/local/bin/python3
    echo "python3 is now $(readlink -f "$(command -v python3)")"'
echo "== mock SRC-Nginx"
run_playbook tests/mock_src_nginx.yml
echo "== rsdat.yml"
cat > /tmp/rsdat-test-vars.$$.yml <<VARS
rsdat_fqdn: localhost
rsdat_nginx_auth: sram
rsdat_slurm_api_url: "$SLURM_URL"
$( [ "${SHARED:-0}" = 1 ] && printf 'rsdat_shared_cluster: true\nrsdat_slurm_jwt: "%s"' "$TOKEN" )
rsdat_dask_worker_python: /opt/venv/bin/python
rsdat_dask_queue: debug
rsdat_dask_memory: 500MiB
rsdat_dask_walltime: "00:15:00"
rsdat_dask_job_directory: /tmp
rsdat_dask_worker_network: "$WORKER_NET"
rsdat_dask_gateway_cores: 1
rsdat_dask_gateway_worker_cores: 1
rsdat_dask_gateway_worker_memory: 800MiB
rsdat_dask_gateway_memory: 1GiB
rsdat_dask_gateway_walltime: "00:15:00"
rsdat_dask_gateway_idle_timeout: 30
rsdat_dask_tunnel_host: "$CONTACT_HOST"
rsdat_dask_contact_host: "$CONTACT_HOST"
# the Dask workers (Prefect tasks) reach the Prefect API through the mock nginx (no TLS)
rsdat_prefect_api_url: "http://$CONTACT_HOST/prefect/machine-api"
VARS
docker cp /tmp/rsdat-test-vars.$$.yml "$WS":/opt/src-component-rsdat/tests/test-vars.yml
rm -f /tmp/rsdat-test-vars.$$.yml
run_playbook rsdat.yml -e @tests/test-vars.yml
echo "== idempotence (second run)"
run_playbook rsdat.yml -e @tests/test-vars.yml | tee /tmp/rsdat-second-run.log | tail -3
grep -q "changed=0" /tmp/rsdat-second-run.log && echo "PASS idempotent" || { echo "FAIL second run changed something"; exit 1; }

echo "== checks"
docker exec -e RSDAT_EXPECT_WORKER_NET="$WORKER_NET" -e RSDAT_EXPECT_CONTACT_HOST="$CONTACT_HOST" \
    -e RSDAT_GATEWAY_IDLE=30 -e RSDAT_SHARED="${SHARED:-0}" -e RSDAT_TEST_TOKEN="$TOKEN" \
    "$WS" bash /opt/src-component-rsdat/tests/check_workspace.sh
if docker exec "$SLURM" sh -c 'grep -l "Start worker at" /home/testuser/.rsdat/dask-logs/*.log' >/dev/null 2>&1; then
    echo "PASS worker job logs in ~/.rsdat/dask-logs on the cluster (created by the job)"
else
    echo "FAIL no worker job logs in ~/.rsdat/dask-logs on the cluster"; exit 1
fi
if docker exec "$SLURM" sh -c 'grep -l "rsdat: gateway into" /home/testuser/.rsdat/dask-logs/dask-gateway-*.log' >/dev/null 2>&1; then
    echo "PASS gateway job log on the cluster"
else
    echo "FAIL no gateway job log on the cluster"; exit 1
fi
# The tunnel SSH server (port 2222) with testuser's tunnel key, from the cluster: only remote
# forwards to Unix sockets that testuser may create; nothing else, and not on port 22
docker exec "$WS" cat /home/testuser/.config/rsdat/dask-tunnel/id_ed25519 | docker exec -i "$SLURM" sh -c 'umask 077; cat > /tmp/tunnel-key'
# a socket of testuser's on the workspace that answers "x" (for the -L test)
docker exec -d "$WS" runuser -u testuser -- python3 -c 'import os, socket; p = "/tmp/rsdat-l-test.sock"; os.path.exists(p) and os.unlink(p); s = socket.socket(socket.AF_UNIX); s.bind(p); s.listen()
while True: s.accept()[0].sendall(b"x")'
O="-p 2222 -i /tmp/tunnel-key -o BatchMode=yes -o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null -o ConnectTimeout=5 -o LogLevel=ERROR"
# a forward to a socket testuser may create: kept open while the workspace side is checked
docker exec -d "$SLURM" timeout 40 ssh $O -N -o ExitOnForwardFailure=yes -R /tmp/rsdat-tunnel-test.sock:/tmp/x.sock testuser@"$CONTACT_HOST"
if docker exec -e O="$O" -e WS_HOST="$CONTACT_HOST" "$SLURM" bash -c '
    ws=$WS_HOST
    out=$(timeout 15 ssh $O testuser@$ws echo shell-works 2>/dev/null); [ "$out" != shell-works ] || { echo "shell allowed"; exit 1; }
    timeout 10 ssh $O -N -o ExitOnForwardFailure=yes -R 127.0.0.1:45678:127.0.0.1:22 testuser@$ws 2>/dev/null; [ $? != 124 ] || { echo "-R to a TCP port allowed"; exit 1; }
    timeout 10 ssh $O -N -o ExitOnForwardFailure=yes -R 45679 testuser@$ws 2>/dev/null; [ $? != 124 ] || { echo "-R SOCKS on a TCP port allowed"; exit 1; }
    timeout 10 ssh $O -N -o ExitOnForwardFailure=yes -R /home/otheruser/rsdat-x.sock:/tmp/x.sock testuser@$ws 2>/dev/null; [ $? != 124 ] || { echo "-R into another user'"'"'s home allowed"; exit 1; }
    timeout 10 ssh $O -N -L 45677:127.0.0.1:8888 testuser@$ws 2>/dev/null & sleep 3
    if /opt/venv/bin/python -c "import urllib.request; urllib.request.urlopen(\"http://127.0.0.1:45677/jupyter/hub/api\", timeout=5)" 2>/dev/null; then echo "-L allowed"; exit 1; fi
    timeout 10 ssh $O -N -L /tmp/l.sock:/tmp/rsdat-l-test.sock testuser@$ws 2>/dev/null & sleep 3
    if /opt/venv/bin/python -c "import socket; s = socket.socket(socket.AF_UNIX); s.settimeout(3); s.connect(\"/tmp/l.sock\"); assert s.recv(1) == b\"x\"" 2>/dev/null; then echo "-L to a Unix socket allowed"; exit 1; fi
    rm -f /tmp/l.sock
    timeout 10 ssh $O -N otheruser@$ws 2>/dev/null; [ $? = 255 ] || { echo "testuser'"'"'s key works for otheruser"; exit 1; }
    out=$(timeout 15 ssh -p 22 ${O#-p 2222 } testuser@$ws echo shell-works 2>/dev/null); [ "$out" != shell-works ] || { echo "tunnel key works on port 22"; exit 1; }
    exit 0'; then
    echo "PASS tunnel key: only remote forwards to Unix sockets the user may create; no shell, no TCP forwards, not on port 22"
else
    echo "FAIL tunnel key allows more than remote forwards to Unix sockets"; exit 1
fi
if docker exec "$WS" bash -c 'test -S /tmp/rsdat-tunnel-test.sock && [ "$(stat -c "%U %a" /tmp/rsdat-tunnel-test.sock)" = "testuser 600" ]'; then
    echo "PASS forwarded socket belongs to the user, mode 600"
else
    echo "FAIL forwarded socket: $(docker exec "$WS" stat -c "%U %a" /tmp/rsdat-tunnel-test.sock 2>&1)"; exit 1
fi
docker exec "$SLURM" rm -f /tmp/tunnel-key
if true; then
    if docker exec "$SLURM" sh -c 'ls -d ${TMPDIR:-/tmp}/rsdat-tls.* 2>/dev/null' | grep -q .; then
        echo "FAIL certificates/tunnel key left on the node"; exit 1
    else
        echo "PASS no certificates or tunnel key left on the node"
    fi
fi
