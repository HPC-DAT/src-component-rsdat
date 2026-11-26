# src-component-rsdat

SURF Research Cloud component (Ansible) for **RS-DAT** on an Ubuntu workspace:

- **JupyterHub**: every member of the CO gets their own **JupyterLab**, running as their own Unix account, with the **Dask** extension (`dask-labextension`) and the **git** extension (`jupyterlab-git`)
- **Dask on Slurm**: each user's Dask scheduler runs on the workspace (in their JupyterLab), the workers run as jobs on a remote Slurm cluster, under the user's own Slurm token. The workspace never has to connect to the compute nodes: a small gateway job opens an SSH tunnel back to the workspace, to a Unix socket only that user can use, through which the scheduler reaches the workers (see [Networking](#networking)). Jobs are submitted and cancelled through the cluster's **Slurm REST API**, using the [SLURM-CLI-API-Proxy client](https://github.com/SLURM-CLI-API-Proxy/SLURM-CLI-API-Proxy-client) (`sbatch`, `squeue`, `scancel`, … over REST). The workspace needs no Slurm installation, no munge and no SSH access to the cluster.
- **Prefect server** (UI and API) for workflows

JupyterHub and Prefect are published through **SRC-Nginx** with SRAM login, at `https://<workspace>/jupyter/` and `https://<workspace>/prefect/`.

```
 browser ──SRAM──▶ SRC-Nginx ──▶ JupyterHub ──▶ alice's JupyterLab + Dask scheduler ──sbatch (REST)──▶ slurmrestd
                       │                  (as alice)  │  ▲ :8786-8835 (TLS, alice's CA)             │
                       └──▶ Prefect                   │  └──────────── alice's Dask workers (Slurm jobs) ◀─┘
                                                      │ SOCKS on ~alice/.cache/rsdat/gateway/*.sock  ▲ internal network
                              tunnel sshd :2222 ◀── SSH tunnel (-R socket:socket, as alice) ── alice's gateway job
```

Status: prototype (RS-DAT catalogue item for HPC-DAT). Tested on Ubuntu 24.04 in a container, against a single-node Slurm 25.05 test cluster (see [Testing](#testing)). It has not yet been tested on a real Research Cloud workspace or a production cluster.

## Use as a Research Cloud component

1. Create an Ansible component in the Research Cloud portal pointing to this repository, playbook `rsdat.yml`.
2. In the catalogue item, put the **SRC-Nginx** component (and SRC-External/SRAM as usual) **before** this one.
3. Set the component parameters (below). The required ones are `rsdat_slurm_api_url`, `rsdat_dask_worker_network` (on Snellius `172.18.0.0/16`, the internal network) and the worker environment: `rsdat_dask_worker_image` or `rsdat_dask_worker_python`.
4. In the workspace's security group, allow from the compute nodes' egress addresses: TCP **2222** (the tunnel SSH server) and TCP **8786–8835** (the users' Dask schedulers, `rsdat_dask_scheduler_ports`).

Users log in with SRAM and must have an account on the workspace: SRC-CO creates them for the CO's members (UID ≥ 1000, home directories mode 750), with Unix groups for their CO and SRAM roles (e.g. `rsc_co_<id>`, `src_co_admin`). This component doesn't create accounts; it sets up each user's certificate, tunnel key and scheduler port at their first login, so members who join later need no new deployment.

Locally, on an Ubuntu machine with SRC-Nginx:

```bash
sudo ansible-playbook rsdat.yml \
  -e rsdat_slurm_api_url=https://slurm.example.org \
  -e rsdat_dask_worker_image=oras://ghcr.io/hpc-dat/src-component-rsdat-worker:2026.8.0 \
  -e rsdat_dask_worker_network=172.18.0.0/16 \
  -e rsdat_dask_queue=rome -e rsdat_dask_account=my-budget
```

## Parameters

| Parameter | Default | Meaning |
|---|---|---|
| `rsdat_slurm_api_url` | — (required) | Slurm REST API of the cluster, e.g. `https://slurm.snellius.surf.nl` |
| `rsdat_slurm_api_check` | `true` | Check at deployment that `rsdat_slurm_api_url` answers; a new Dask cluster also checks the API first and fails within seconds with a clear message |
| `rsdat_shared_cluster` | `false` | Shared cluster mode: everyone on the workspace uses one Slurm token, `rsdat_slurm_jwt`, so they all act on the cluster as that one Slurm user (e.g. a training on a shared test cluster). Off: every user sets their own token, and `rsdat_slurm_jwt` isn't accepted |
| `rsdat_slurm_jwt` | `""` | Shared cluster mode only (required there): the Slurm token (`scontrol token lifespan=…`) for everyone; the Slurm user is read from the token. **Secret** |
| `rsdat_dask_worker_image` | the image built from this checkout's `worker-image/` | Worker image (see [Worker environment](#worker-environment)). Default: `<rsdat_dask_worker_image_repo>:req-<hash of worker-image/>`, the image with exactly the workspace's packages. Or a fixed tag, or a `.sif` file on the cluster |
| `rsdat_dask_worker_image_repo` | `oras://ghcr.io/hpc-dat/src-component-rsdat-worker` | Where the workflow pushes the worker image |
| `rsdat_dask_worker_python` | `""` | Instead of an image: a Python **on the cluster** with exactly the versions in `worker-image/requirements.txt` |
| `rsdat_dask_worker_apptainer_args` | `[]` | Extra `apptainer exec` options, e.g. `["--nv"]` for GPUs |
| `rsdat_dask_local_directory` | `${TMPDIR:-/tmp}` | Where workers spill data: the job's node-local scratch (expanded on the node), not the home filesystem |
| `rsdat_dask_job_script_prologue` | `[]` | Shell lines run in each worker job before the worker starts, e.g. `["module load 2025", "source ~/venvs/dask/bin/activate"]` |
| `rsdat_dask_queue`, `rsdat_dask_account` | `""` | Slurm partition and account (budget) |
| `rsdat_dask_cores`, `rsdat_dask_processes`, `rsdat_dask_memory`, `rsdat_dask_walltime` | `1`, `1`, `4GiB`, `01:00:00` | Resources per worker job |
| `rsdat_dask_job_extra_directives` | `[]` | Extra `#SBATCH` options, e.g. `["--constraint=a100"]` |
| `rsdat_dask_log_directory` | `$HOME/.rsdat/dask-logs` | Directory on the cluster for worker logs, one file per job. The job creates it, so nothing needs to be set up on the cluster |
| `rsdat_dask_job_directory` | `""` (Slurm user's home) | Working directory of the worker jobs on the cluster, created by the job if missing |
| `rsdat_dask_gateway_cores`, `rsdat_dask_gateway_memory`, `rsdat_dask_gateway_walltime` | `16`, `28GiB`, `12:00:00` | Gateway job; partition and account as the workers. Resubmitted when it ends while clusters use it |
| `rsdat_dask_gateway_job_extra_directives` | `[]` | Extra `#SBATCH` options for the gateway job |
| `rsdat_dask_gateway_renew_before` | `1800` | Seconds before the gateway job's walltime that its replacement starts (at most a quarter of the walltime) |
| `rsdat_dask_gateway_worker_cores`, `rsdat_dask_gateway_worker_memory` | `14`, `24GiB` | Threads and memory limit of the gateway's worker: less than the job's, so it can't slow down the tunnel or push it out of memory |
| `rsdat_dask_gateway_worker` | `true` | Also run a Dask worker in the gateway job, on its cores and memory. The defaults (16 cores, 28 GiB) are the share Snellius charges for a job on a shared node anyway; elsewhere set them lower. It joins on top of `scale(jobs=N)` and stays until the gateway job ends |
| `rsdat_dask_gateway_idle_timeout` | `300` | Seconds after which a gateway job ends when the process that uses it is gone without closing its clusters |
| `rsdat_dask_worker_network` | — (required) | Network (CIDR) the workers listen on and advertise, e.g. `172.18.0.0/16` on Snellius. Each job picks its node's address in this network when it starts; the gateway only connects to this network |
| `rsdat_dask_gateway_start_timeout` | `900` | Seconds a new cluster waits for the gateway job to start and its tunnel to open |
| `rsdat_dask_tunnel_host`, `rsdat_dask_tunnel_port` | `rsdat_fqdn`, `2222` | The tunnel SSH server on the workspace (a separate one; port 22 isn't changed). Open the port to the compute nodes |
| `rsdat_dask_tunnel_allow_groups` | `[]` | Only members of these Unix groups may open tunnels (`[]` = every user) |
| `rsdat_dask_tunnel_give_up` | `600` | The gateway job stops after this many seconds without a tunnel |
| `rsdat_dask_worker_port`, `rsdat_dask_nanny_port` | `40000:40099`, `40100:40199` | Fixed port ranges for workers and nannies, so a firewall can allow them (`""` = random) |
| `rsdat_dask_scheduler_ports` | `8786:8835` | Each user's scheduler gets their own port from this range (first:last), assigned at their first login. Open the range to the compute nodes |
| `rsdat_dask_scheduler_host` | `0.0.0.0` | Address the schedulers listen on |
| `rsdat_dask_contact_host` | `rsdat_fqdn` | Host the workers use to reach the scheduler (`""` = the scheduler's own address) |
| `rsdat_dask_tls` | `true` | TLS between scheduler, workers and clients, with each user's own CA (see [Security notes](#security-notes)) |
| `rsdat_jupyterhub_admin_groups`, `rsdat_jupyterhub_admin_users` | `[src_co_admin]`, `[]` | JupyterHub admins (can see and stop other users' servers): members of these Unix groups (on SRC, `src_co_admin` are the CO's admins, from SRAM) and these users |
| `rsdat_jupyterhub_allowed_groups` | `[]` | If set, only members of these Unix groups may log in, e.g. the CO's group `rsc_co_<id>` |
| `rsdat_jupyterhub_blocked_users`, `rsdat_jupyterhub_min_uid` | `[ubuntu]`, `1000` | Accounts that may not log in (besides `root` and `rsdat_user`), lowest UID that may |
| `rsdat_jupyterhub_mem_limit`, `rsdat_jupyterhub_cpu_limit` | `""` | Limits per user's JupyterLab (systemd), e.g. `8G` and `2` |
| `rsdat_jupyterhub_disable_user_sudo` | `false` | No sudo in the users' JupyterLab terminals (systemd's NoNewPrivileges), also for CO admins |
| `rsdat_fqdn` | `workspace_fqdn`, else the VM's FQDN | Workspace host name. Research Cloud passes `workspace_fqdn` (e.g. `daskprefectsrv.advisorssrcdemo.src.surf-hosted.nl`). Set `rsdat_fqdn` to override |
| `rsdat_dask_python_version` | `3.12` | Python minor version of workspace and workers; the playbook stops if the workspace's differs |
| `rsdat_slurm_proxy_pip_spec` | fork branch with the fixes | pip spec of the SLURM-CLI-API-Proxy client; pin to a tag or commit once merged upstream |
| `rsdat_extra_pip_packages` | `[]` | Extra Python packages for the notebooks only. Packages the workers need too go in `worker-image/requirements.txt` |
| `rsdat_nginx_enabled` | `true` | Publish JupyterHub and Prefect through SRC-Nginx. Required: the login is SRC-Nginx's SRAM login |
| `rsdat_prefect_enabled` | `true` | Install and run the Prefect server |
| `rsdat_prefect_api_auth` | `true` | Protect the Prefect API with a generated password (`/etc/rsdat/prefect-api-password`) instead of SRAM, so Dask workers can report Prefect task states |
| `rsdat_prefect_api_url` | `https://<rsdat_fqdn>/prefect/machine-api` | Prefect API for notebooks and Dask workers (password, no SRAM login); without nginx `http://<rsdat_fqdn>:4200/api` |
| `rsdat_fqdn_resolve_locally` | `true` | Resolve `rsdat_fqdn` to `127.0.0.1` on the workspace (`/etc/hosts`) |
| `rsdat_nginx_root_redirect` | `false` | Redirect `/` to JupyterLab (only if no other component serves `/`) |
| `rsdat_user` | `rsdat` | Service account that runs Prefect; the users' JupyterLab get its group, to read the workspace's Slurm settings |

Dask, distributed and the serialization libraries are pinned in `worker-image/requirements.txt`, which the workspace and the worker image both install. Other versions and settings are in `group_vars/all.yml` and `roles/*/defaults/main.yml`.

## Using it

**Logging in.** `https://<workspace>/jupyter/` logs you in with SRAM and starts your own JupyterLab, as your own account on the workspace, in your home directory. Other users can't see your files (as far as the home directories' permissions allow), your Dask cluster or your Slurm token. JupyterHub's control panel (`/jupyter/hub/home`) stops and starts your server.

**Start here.** Your JupyterLab opens `RS-DAT-start-here.ipynb`: how the workspace works, a cell to store your Slurm token, a check against the cluster, a first Dask cluster, Prefect, and what to do when something fails. It's your own copy, put in your home at your first login and never overwritten (the original is in `/opt/rsdat/share`). New terminals show whether a Slurm token is set and when it expires. `rsdat_jupyterlab_open_start_here: false` keeps JupyterLab's own start page.

**Slurm token.** The Slurm REST API needs a token. Each user sets their own (in shared cluster mode, `rsdat_shared_cluster`, everyone uses the workspace's token instead, and a personal one overrides it): open a terminal in JupyterLab and run:

```bash
rsdat-slurm-token        # paste the output of 'scontrol token lifespan=86400' run on the cluster
```

The token is stored in `~/.config/rsdat/slurm.env` and read on every Slurm command, so nothing needs a restart. `rsdat-slurm-token --status` shows for whom it is and when it expires; when it has, run `rsdat-slurm-token` again.

**Dask.** In JupyterLab, open the Dask sidebar and click **New** to create a cluster, then **Scale** it. In a notebook:

```python
from rsdat_dask import RSDATSLURMCluster
from distributed import Client

cluster = RSDATSLURMCluster()   # defaults from the component parameters (/etc/dask/rsdat.yaml)
cluster.scale(jobs=4)           # or cluster.adapt(maximum_jobs=10)
client = Client(cluster)
```

`RSDATSLURMCluster` is dask-jobqueue's `SLURMCluster`, adapted to a workspace that shares no network or filesystem with the cluster. The Dask sidebar uses it too. The scheduler runs in your JupyterLab, on your own port, and the first cluster also submits your gateway job, and waits until its tunnel is open (as long as the job waits in the queue). `cluster.close()` cancels the worker jobs, and the gateway job when no other cluster in the same process uses it. Plain `SLURMCluster()` doesn't work here: it doesn't send the certificates to the jobs and can't reach the workers.

Any setting can be overridden per cluster, e.g. `RSDATSLURMCluster(cores=16, memory="32GiB", queue="genoa")`. `sbatch`, `squeue` and `scancel` also work in the JupyterLab terminal.

**When a cluster doesn't start.** Creating a cluster first checks the Slurm REST API, then submits the gateway job: a wrong API URL or token, or a partition, account or resources that Slurm refuses, fail the creation with Slurm's reason, in the notebook and as the Dask sidebar's error. Worker jobs that Slurm refuses later, when scaling, don't fail the cluster: the reason is in the notebook's output (cluster made in a notebook) or in your JupyterLab's log, `journalctl -u rsdat-jupyter-<user>` (made in the sidebar; as root), and the cluster just doesn't grow.

**Prefect.** The UI is at `https://<workspace>/prefect/`. Flows run from notebooks report to this server (`PREFECT_API_URL` is set in JupyterLab).

Prefect tasks can run on the Dask workers with `prefect_dask.DaskTaskRunner` (installed on the workspace and in the worker image):

```python
from prefect import flow, task
from prefect_dask import DaskTaskRunner

@task
def work(x):
    return x * 2

@flow(task_runner=DaskTaskRunner(address=cluster.scheduler_address))   # cluster = RSDATSLURMCluster()
def my_flow():
    return [f.result() for f in work.map(range(10))]
```

Prefect has two entrances behind SRC-Nginx:

| Path | For | Login |
|---|---|---|
| `/prefect/` (UI) and `/prefect/api/` | People, in the browser | SRAM, like JupyterLab; nginx then adds Prefect's password, so the UI doesn't ask for it |
| `/prefect/machine-api/` (`rsdat_prefect_api_url`) | Notebooks and the Dask workers | Prefect's own password (`rsdat_prefect_api_auth`), no SRAM: the workers can't do a browser login |

The tasks report their state from the workers, so the machine API is reachable from the cluster. Notebooks get its URL and the password in their environment (`PREFECT_API_URL`, `PREFECT_API_AUTH_STRING`), and Prefect passes them to the tasks with the flow's settings, inside the TLS-encrypted Dask traffic. The workspace resolves its own public name to `127.0.0.1` (`/etc/hosts`, `rsdat_fqdn_resolve_locally`), so notebooks reach the API at the same URL as the workers.

Without SRC-Nginx (testing), the Prefect server listens on all interfaces and the URL is `http://<workspace>:4200/api`: that port must be open to the compute nodes, and the password travels unencrypted.

## Worker environment

Scheduler (workspace) and workers exchange functions and data with cloudpickle and msgpack. Python's minor version and the versions of dask, distributed, cloudpickle, msgpack, tornado, toolz and numpy must therefore be identical on both sides. A mismatch breaks in confusing ways.

- `worker-image/requirements.txt` pins them. The playbook installs it on the workspace, and the worker image installs the same file.
- `worker-image/worker.def` builds the worker image: an Apptainer image on Python 3.12, the same as Ubuntu 24.04.
- `.github/workflows/worker-image.yml` builds it on pushes to `main` that change `worker-image/` and on release tags (`v*`), checks the versions and the Python version, and pushes it to `oras://ghcr.io/<owner>/<repo>-worker` with these tags:
  - `req-<hash>`: the first 12 characters of the SHA-256 of `requirements.txt` + `worker.def`. The playbook computes the same hash and uses this tag by default, so a workspace always gets the image with exactly its own packages, and nothing needs updating when the image is rebuilt. The image must have been built for that version of `worker-image/` (pushed to `main` or tagged); on a branch with changed requirements it doesn't exist yet.
  - `<commit>` (7 characters): fixed, for pinning by hand.
  - `<dask version>` and `latest`: moved by every build. It's based on [RS-DAT/JDS_development_template](https://github.com/RS-DAT/JDS_development_template). Unlike the template it uses pip with this repo's exact pins instead of conda, so the image matches the workspace's pip environment.

With `rsdat_dask_worker_image` set, workers run in the image with the host's directories bound, as in the template. If compute nodes can't reach ghcr.io, pull the image on a login node first and point the parameter at the file:

```bash
apptainer pull ~/rsdat-worker.sif oras://ghcr.io/hpc-dat/src-component-rsdat-worker:2026.8.0
```

To add libraries that tasks use (e.g. xarray), add them with exact versions to `worker-image/requirements.txt`. That updates both sides. In a notebook, `client.get_versions(check=True)` raises if the scheduler, workers and client differ.

## Networking

Dask needs connections in **both** directions between the scheduler and its workers, and between workers. If the scheduler can't reach the workers, tasks still run, but no result reaches the notebook (`future.result()` and `gather()` time out), and `client.run` and `client.restart` fail. This was tested with workers that can only connect out.

Each worker job runs two processes, each with its own port: the **nanny**, a small supervisor that starts the worker process and restarts it when it crashes or exceeds its memory limit, and the **worker** itself. The scheduler connects to both: to the worker for data and `client.run`, and to the nanny to restart or stop the worker.

Every user's scheduler runs in their own JupyterLab, so it doesn't wait in the queue, isn't limited by a walltime and uses no budget; only the workers are jobs. The workspace only uses the Slurm REST API: it never logs in to the cluster with SSH. The jobs connect to the workspace.

| Connection | From → to | Port | Security group of the workspace |
|---|---|---|---|
| Workers → scheduler | compute nodes → workspace | the user's port from `rsdat_dask_scheduler_ports` (8786–8835), TLS | allow from the compute nodes' egress addresses |
| Gateway tunnel | compute node → workspace | 2222 (`rsdat_dask_tunnel_port`), SSH | allow from the compute nodes' egress addresses |
| Scheduler → workers, workers ↔ workers | inside the cluster, through the tunnel | `rsdat_dask_worker_port`, `rsdat_dask_nanny_port` | nothing |
| Prefect tasks → Prefect API | compute nodes → workspace | 443 | as for the users |

- **Workers → scheduler:** directly, to `rsdat_dask_contact_host:<the user's port>` (TLS). The hub gives every user their own port from `rsdat_dask_scheduler_ports` at their first login (kept in `/var/lib/rsdat/jupyterhub/scheduler-ports.json`), and their JupyterLab writes it into `~/.config/dask/rsdat-user.yaml`. So the range limits how many users can have a cluster; each user has one at a time.
- **Scheduler → workers:** the workers listen on the cluster's internal network (`rsdat_dask_worker_network`, `172.18.0.0/16` on Snellius), where they also reach each other. The workspace can't reach that network, so:
  1. With its first cluster, a JupyterLab process submits a **gateway job**. The job runs a small SOCKS proxy on a Unix socket in its private directory on the node and forwards it to the workspace with `ssh -R <socket on the workspace>:<socket on the node>`, logged in as the user. On the workspace the socket is in `~/.cache/rsdat/gateway/` (mode 700; the socket itself 600): only that user (and root) can use it. The proxy only connects to the worker network.
  With `rsdat_dask_gateway_worker` the gateway job also runs a Dask worker for the cluster, on the job's cores and memory: the scheduler's address on the workspace is fixed (`tls://<rsdat_dask_contact_host>:<the user's port>`), so the job knows it before the scheduler starts.
  2. In that process, Dask's connections to addresses in the worker network go through the socket; everything else connects directly. TLS runs end to end through it. No root, iptables or extra software on the workspace.
  3. The gateway is shared by the process's clusters and cancelled with the last cluster. Before its walltime (`rsdat_dask_gateway_walltime`) it is replaced without a gap: `rsdat_dask_gateway_renew_before` seconds earlier (30 minutes; at most a quarter of the walltime) a new gateway job starts on a new socket; once its tunnel works, new connections to the workers go through it, the old gateway's worker is retired (Dask moves its data to other workers first) and the old job is cancelled. On Snellius that means two gateway jobs for up to 30 minutes every 12 hours. If a gateway job ends anyway (cancelled, node failure), a new one is submitted within 30 seconds. If the process ends without closing its clusters, it cancels the gateway at exit; after a crash or `kill -9`, the job ends by itself `rsdat_dask_gateway_idle_timeout` seconds later (default 300): the process holds a lease through the proxy, and the job stops when no lease has been open for that long. While it's being resubmitted, the scheduler can't reach the workers: results and restarts wait, but the workers stay registered (they connect to the scheduler themselves).
- **The tunnel SSH server** (`rsdat-tunnel-sshd`, port 2222) is a second SSH server, only for these tunnels; the workspace's own SSH server on port 22 isn't changed. It accepts only the users' tunnel keys (`~/.config/rsdat/dask-tunnel/authorized_keys`, written when their JupyterLab starts; not `~/.ssh/authorized_keys`), and only remote forwards to Unix sockets: no shell or command, no TCP forwarding in either direction, no connections into the workspace. A socket is created as the user, so only where they may write.
- Notebooks that connect with `Client("tls://…")` from another kernel talk to the scheduler only, so they need no gateway. `client.run` and `gather` go through the scheduler too.
- Traffic between the scheduler and the workers (task results, data the notebook gathers) goes through one SSH connection on the gateway's node.

A direct route (the scheduler connecting to the workers itself, without a gateway) was removed with the multi-user setup; it can come back where the cluster's firewall lets the workspace reach the workers, or when the workspace runs next to the cluster. It's in the history before this change (`rsdat_dask_worker_route: direct`).

### Common

- The worker network is picked by network, not interface name, because names differ per node type. Each job uses the node's address in `rsdat_dask_worker_network`, and stops with an error if the node has none.
- On Snellius the public VLAN (145.136.56.0/21) only reaches the outside, not other compute nodes; use the internal network `172.18.0.0/16`. InfiniBand (172.22.0.0/16) should work as well but wasn't tested. Checked on Snellius: rome nodes reach each other by hostname (internal Ethernet) and reach a Research Cloud workspace on port 22, and workers reach a scheduler on the workspace on 8786. (Port 2222 and the rest of the scheduler range still need checking there.)
- If the workspace has a private IP behind a floating/NAT address, `rsdat_dask_contact_host` must be its public name or IP (default: `rsdat_fqdn`). dask-jobqueue always gives workers the scheduler's listening address, and distributed's `contact_address` option for the scheduler has no effect (checked with distributed 2026.8.0), hence `RSDATSLURMCluster`.

## Security notes

- **Login.** SRC-Nginx does the SRAM login and passes the user name to JupyterHub (`REMOTE_USER`), with a secret header (`/etc/rsdat/jupyterhub/proxy-secret`, root only; in nginx's configuration, root and `www-data`). The hub's proxy listens on `127.0.0.1`, which every user on the workspace can reach, so anyone with a shell there could send any `REMOTE_USER`: without the secret nobody is logged in. nginx sends the secret only with requests for the hub's own pages (`/jupyter/hub/`), not with those for the users' JupyterLab, which the proxy passes on with all their headers: otherwise a user could read it in their own server. Root on the workspace (on SRC: CO members with sudo) can read the secret, and so log in as anyone, as they could become anyone anyway. The name must be an account on the workspace with a UID of at least 1000, not `root` or `rsdat_user`. The hub checks the name again every minute and before every start, and every user's JupyterLab refuses requests that nginx sent for another SRAM user (e.g. after someone else logged in to SRAM in the same browser).
- **Every user's JupyterLab runs as their own account** (SystemdSpawner: a systemd unit per user, with a private `/tmp`). The hub runs as root to start them. Users share the workspace's network: services that listen on `127.0.0.1` are reachable for everyone on it. JupyterLab and kernels protect themselves (tokens); the Dask dashboards (random ports on `127.0.0.1`) don't, so users can see each other's dashboards (not run anything there).
- **Dask uses TLS** (`rsdat_dask_tls: true`), with **every user's own CA**. Anyone who can open a connection to a Dask scheduler or worker can run code there: as the user on the workspace, and as their Slurm user on the compute nodes. The schedulers' ports are reachable from the internet (as far as the security group allows), the workers' ports from the cluster network, which every cluster user shares.
  - Each user's JupyterLab creates a private CA and one certificate in `~/.config/rsdat/dask-tls` when it first starts (mode 600; the CA key is deleted afterwards). Their scheduler, workers and clients accept only certificates of that CA, so other users (with their own certificates) are refused as well.
  - The Dask config requires TLS for every connection, so a connection without the certificate is refused.
  - `RSDATSLURMCluster` writes the certificate into the job script, because the workspace and the cluster share no filesystem. On the node, the job stores it in `$TMPDIR` (mode 600) and removes it when the job ends. Only the user and the cluster admins can read the job script.
  - `Client("tls://…")` in notebooks, including the Dask sidebar's snippet, picks up the certificate from the Dask config (`~/.config/dask/rsdat-user.yaml`). Plain `SLURMCluster()` doesn't send the certificate to the workers, so use `RSDATSLURMCluster`.
  - To create a new certificate, delete the directory and restart your JupyterLab (and running clusters).

- **Tunnel key** (one per user, `~/.config/rsdat/dask-tunnel`, created when their JupyterLab first starts). It works only on the tunnel SSH server (port 2222), which allows nothing but remote forwards to Unix sockets: no shell, no TCP forwarding, no connections into the workspace; the playbook checks with `sshd -T` that the server applies this. The gateway job gets the key, and the workspace's host key for `known_hosts`, in its job script, like the certificates. Someone with the key could create sockets as the user where they may write and wait for connections; Dask only talks to them with the user's TLS certificate, which is in the same job script.

- **Gateway proxy.** Each user's gateway proxy is a Unix socket in their own directory (mode 700, socket 600): other users on the workspace can't use it. It has no authentication of its own and connects only to the worker network, as network traffic from the gateway's node (not as the user's Slurm user). On the node, the proxy's socket is in the job's private directory (mode 700). Dask itself stays protected by TLS.

- **Slurm tokens** are per user (`~/.config/rsdat/slurm.env`, mode 600). Only in shared cluster mode (`rsdat_shared_cluster`) is there a workspace token, `rsdat_slurm_jwt`, in `/etc/rsdat/slurm.env`, readable by root and the `rsdat` group, which every user's JupyterLab then gets: everyone acts on the cluster as that one Slurm user, and can cancel each other's jobs.
- **Prefect** is one server for the workspace: every user sees every flow run. The machine API at `/prefect/machine-api/` is behind Prefect's password instead of the SRAM login, so the Dask workers can reach it; the UI and `/prefect/api/` stay behind SRAM. Anyone with the password can read and change flow runs. Every user's JupyterLab gets it (`PREFECT_API_AUTH_STRING`). It's stored in `/etc/rsdat/prefect-api-password` (root) and in `/etc/rsdat/prefect-*.env` (root and the `rsdat` group).

## Testing

`tests/run.sh` runs the playbook in an Ubuntu 24.04 container with systemd, with a mock SRC-Nginx that does what the SRAM check does. Dask runs on a single-node Slurm 25.05 container: the `testing/slurm-container` image from the SLURM-CLI-API-Proxy client repo, branch `fix/install-scancel-dask`, plus an SSH client, iptables and bokeh (`tests/Dockerfile.slurm`, built by the test).

```bash
# once: build the Slurm test image (in a clone of the proxy client repo)
docker build -t slurm-cli-proxy-test testing/slurm-container

tests/run.sh                       # KEEP=1 to keep the containers
```

The test blocks every connection from the workspace to the Slurm container except to slurmrestd, as the Snellius firewall does. The workspace has two accounts, as Research Cloud creates them for the CO: `testuser` (also the Slurm user) and `otheruser`; the mock SRAM login logs in whoever a request names.

The checks:
- A second playbook run changes nothing.
- The services run (JupyterHub, the tunnel SSH server, Prefect, nginx).
- Login: both users get their own JupyterLab through nginx, as their own account, with their own scheduler port, CA and tunnel key. Logging in without nginx's secret, as an SRAM user without an account, as `root` or as `rsdat` is refused, and a user's server refuses requests nginx sent for the other user.
- The Dask and git extensions are installed.
- The Prefect UI, its assets and the API work under `/prefect/`, the API refuses requests without the password, and a flow runs against the server.
- A Prefect flow with `DaskTaskRunner` runs its tasks on the Slurm workers, and their states reach the Prefect server.
- `sbatch`, `squeue` and `scancel` work through the REST API, as the user.
- `RSDATSLURMCluster()` with the defaults starts two workers on Slurm, over TLS, with the certificates shipped in the job script, listening in the worker network on the fixed port ranges; the workers connect to the user's own port on the contact host, and the scheduler reaches them through the gateway job's socket (mode 600, in a directory of mode 700).
- The workers compute a result, `client.restart()` works (the scheduler reaches the nannies), the dashboard link goes through the user's JupyterLab, and all jobs, including the gateway, are cancelled on close.
- A client that only knows the scheduler address connects with TLS from the config, and a plain `tcp://` client is refused.
- The other user can't connect to the first user's gateway socket, nor to their scheduler (with their own certificate).
- The gateway job is replaced before its walltime without a gap, and ends when its process exits, or is killed with `-9`, without closing its cluster.
- The Dask extension creates a cluster and scales it to one worker, in the user's JupyterLab through nginx.
- The users' servers keep running when JupyterHub restarts, and a server starts again after it stopped.
- The jobs write their logs to `~/.rsdat/dask-logs` on the cluster and leave no certificates or keys on the node.
- The tunnel key, from the cluster: no shell; no TCP forwards (`-R` or `-L`), no `-L` to Unix sockets; `-R` to a Unix socket only where the user may write (the socket is theirs, mode 600); not for another user, and not on port 22.

Not covered: the worker image (the test cluster has no Apptainer; the workflow builds and checks the image), and real networks, accounts (SSSD/LDAP) and SSH server settings of a Research Cloud workspace.
