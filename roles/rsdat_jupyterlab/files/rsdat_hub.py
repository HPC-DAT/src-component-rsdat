"""JupyterHub pieces for the RS-DAT workspace (installed by src-component-rsdat).

- RSDATRemoteUserAuthenticator: SRC-Nginx does the SRAM login and passes the user name in the
  REMOTE_USER header, together with a secret header that only nginx and the hub know. Without
  the secret (e.g. a local user talking to the proxy's port on 127.0.0.1 directly) nobody is
  logged in. The name must be an existing Unix account (SRC creates them for the CO's members).
- scheduler_port_hook: gives every user their own Dask scheduler port from a range (the
  workers on the cluster connect to it), kept in a file so it stays the same.
- A Jupyter server extension for the users' servers: refuses requests that nginx sent for
  another SRAM user (e.g. after a different person logged in to SRAM in the same browser).
"""
import fcntl
import grp
import hmac
import json
import os
import pwd

# --- hub ---------------------------------------------------------------------------------

try:
    from jupyterhub.auth import Authenticator
    from jupyterhub.handlers import BaseHandler
    from tornado import web
    from traitlets import Integer, List, Unicode
except ImportError:          # the users' servers only need the extension below
    Authenticator = None


if Authenticator is not None:

    class RSDATLoginHandler(BaseHandler):
        async def get(self):
            user = await self.login_user()
            if user is None:
                raise web.HTTPError(403, "Not logged in through the workspace's SRAM login, or "
                                         "no account on this workspace")
            self.redirect(self.get_next_url(user))

    class RSDATRemoteUserAuthenticator(Authenticator):
        header = Unicode("REMOTE_USER", config=True, help="Header with the SRAM user name")
        secret_header = Unicode("X-RSDAT-Proxy-Secret", config=True)
        secret_file = Unicode(config=True, help="File with the secret nginx sends")
        min_uid = Integer(1000, config=True, help="Lowest UID that may log in")
        blocked_names = List(Unicode(), config=True, help="Accounts that may never log in")
        allowed_groups = List(Unicode(), config=True,
                              help="If set, only members of these Unix groups may log in")
        admin_groups = List(Unicode(), config=True,
                            help="Members of these Unix groups are JupyterHub admins")

        def _secret(self):
            with open(self.secret_file) as f:
                return f.read().strip()

        def _has_secret(self, handler):
            given = handler.request.headers.get(self.secret_header, "")
            return bool(given) and hmac.compare_digest(given, self._secret())

        def _name_from(self, handler):
            if not self._has_secret(handler):
                self.log.warning("Login without the proxy secret from %s", handler.request.remote_ip)
                return None
            return (handler.request.headers.get(self.header) or "").strip() or None

        def _groups(self, name):
            entry = pwd.getpwnam(name)
            return {g.gr_name for g in grp.getgrall() if name in g.gr_mem} | {grp.getgrgid(entry.pw_gid).gr_name}

        def _account_ok(self, name):
            if name in self.blocked_names:
                return False
            try:
                entry = pwd.getpwnam(name)
            except KeyError:
                self.log.warning("SRAM user %s has no account on this workspace", name)
                return False
            if entry.pw_uid < self.min_uid:
                return False
            if self.allowed_groups and not set(self.allowed_groups) & self._groups(name):
                self.log.warning("%s is in none of the groups %s", name, self.allowed_groups)
                return False
            return True

        async def authenticate(self, handler, data=None):
            name = self._name_from(handler)
            if name is None:
                return None
            name = self.normalize_username(name)
            if not self._account_ok(name):
                return None
            # admin from the groups at every login (None: leave it to admin_users)
            admin = bool(set(self.admin_groups) & self._groups(name)) or None
            return {"name": name, "admin": admin}

        async def refresh_user(self, user, handler=None):
            # the hub's cookie belongs to whoever logged in first: log in again when nginx
            # now sends someone else (another SRAM login in the same browser)
            # (only requests from nginx to the hub's own pages carry the secret; others, e.g.
            # the users' servers calling the hub's API with their token, are left alone)
            if handler is None or not self._has_secret(handler):
                return True
            name = (handler.request.headers.get(self.header) or "").strip()
            return bool(name) and self.normalize_username(name) == user.name

        def get_handlers(self, app):
            return [(r"/login", RSDATLoginHandler)]


def scheduler_port_hook(first, last, registry):
    """A pre_spawn_hook that sets RSDAT_DASK_SCHEDULER_PORT: the user's own port in
    first..last, assigned once and kept in the JSON file registry."""
    def hook(spawner):
        name = spawner.user.name
        os.makedirs(os.path.dirname(registry), mode=0o700, exist_ok=True)
        with open(registry + ".lock", "w") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX)
            try:
                with open(registry) as f:
                    ports = json.load(f)
            except (OSError, ValueError):
                ports = {}
            if name not in ports:
                used = set(ports.values())
                free = [p for p in range(first, last + 1) if p not in used]
                if not free:
                    raise RuntimeError(f"No free Dask scheduler port in {first}-{last} for {name}: "
                                       "make rsdat_dask_scheduler_ports larger")
                ports[name] = free[0]
                tmp = registry + ".tmp"
                with open(tmp, "w") as f:
                    json.dump(ports, f, indent=1, sort_keys=True)
                os.replace(tmp, registry)
        spawner.environment["RSDAT_DASK_SCHEDULER_PORT"] = str(ports[name])
    return hook


# --- the users' servers ------------------------------------------------------------------

def _load_jupyter_server_extension(serverapp):
    """Refuse requests for this server that nginx sent for another SRAM user. (Requests without
    the header, e.g. from the hub itself, use Jupyter's own login as usual.)"""
    from tornado import web as _web

    owner = os.environ.get("JUPYTERHUB_USER")
    if not owner:
        return
    app = serverapp.web_app
    original = app.find_handler

    def find_handler(request, **kwargs):
        name = (request.headers.get("REMOTE_USER") or "").strip().lower()
        if name and name != owner:
            return app.get_handler_delegate(request, _web.ErrorHandler, {"status_code": 403})
        return original(request, **kwargs)

    app.find_handler = find_handler
    serverapp.log.info("rsdat_hub: requests for SRAM users other than %s are refused", owner)


def _jupyter_server_extension_points():
    return [{"module": "rsdat_hub"}]
