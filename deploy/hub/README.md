# The hub in a container

`taskq-hub` runs `taskq hub run` as its main process: the hub's jobs (transfers, fetches, backups, env builds), its clock (the
timed commands `taskq site setup` gives it, with `@reboot` once per start of the container) and the file server on the machine
table's `transfer` bind (the hub API, the web console, agents' mailboxes, transfers).

The image holds the system and the start script only. On first start the hub clones the scheduler into `~/.taskq/core` in the
home volume and installs its local links. A restart uses the existing checkout without contacting Git.
The Hub checks candidate updates in the background once it is running. The default command is `taskq --no-project hub run`. It uses the site settings, can schedule workspaces without
a project and reads `~/.taskq/runtime/settings.json` when present. It updates only taskq and restarts in place when it changes.

## Verify an upgrade

Check the image's entry script against `deploy/hub/entry.sh` separately from the Python checkout. The image owns
the bootstrap script. An existing installation must start offline without running the installer. Confirm the home
and configuration mounts, selected project or standalone mode, and database path before switching. Record the
working image and revisions. Avoid scheduling the same queue from a second process during a rehearsal.

Use `taskq hub run --check` for liveness and inspect the last valid schedule and any blocker. Check `taskq hub poke --wait`,
a job completion, an active progress refresh and the next daily upkeep. A configured external heartbeat monitors
loss of the whole process. Container health alone only measures supervisor liveness.

If publication is interrupted, preserve the journal. Restore access to the recorded clean checkouts and database
and let the Hub verify them. Before a container rebuild, hold new work and check that transfers, fetches, backups
and builds can be resumed. An in-place restart leaves detached processes running. Replacing the container can
interrupt them. For rollback, restore the verified image and compatible revisions and point automatic updates at
a known-good main before starting again.

## Install

    cp -r deploy/hub /data/apps/taskq-hub && cd /data/apps/taskq-hub
    cp .env.example .env && chmod 600 .env    # then fill it in
    mkdir -p home/.taskq
    sudo chown <HUB_UID>:<HUB_GID> home home/.taskq    # Docker would create both as root
    docker compose up -d --build

When upgrading, keep the existing `.env` and home volume. Before rebuilding, run `taskq self layout` inside the
existing container. Review and apply the links with `taskq self layout --apply`. If the scheduler still lives
only in `~/.local/share/taskq`, set `TASKQ_HOME` to its absolute path in the service environment. For a project
under `~/auto/<repo name>`, link it into `~/.taskq/projects/` or set `HUB_PROJECT` to its absolute path.
Startup stops if an old checkout has no corresponding link or explicit selection.

An existing deployment without `HUB_CONFIG_TARGET` keeps its original mount at `~/.config/taskq`.
The machine table, notification files, `live.json` and publication journal share one site directory.
If both site paths contain settings, resolve the conflict before starting. Links to the same directory work.

To keep running a project, keep its `HUB_PROJECT` or `HUB_PROJECT_ORIGIN` setting. The latter alone clones
`me/myproject.git` into `~/.taskq/projects/myproject`, for example. A project directory with `.taskq.toml` also works without
Git. To run independently after migrating runtime settings and state into the home volume, unset both project settings.
The hub leaves the old checkout in place and replaces its clock entries on startup.

In the rebuilt image, `docker exec taskq-hub taskq path db` uses the same project selection as the service and health check, including the path inferred from `HUB_PROJECT_ORIGIN`. Use the `taskq` command on `PATH`, not an absolute path to a separate checkout.

Before switching modes, compare `taskq --project <dir> path db` with `taskq --no-project path db` inside the container.
The hub reuses an existing database and locks under `~/.local/state/taskq`. If the project set a custom state directory,
keep that whole directory available to the container and set `TASKQ_STATE` to its absolute path in the service's
`environment` in `docker-compose.override.yml`. Both commands should resolve to the same database before restarting.
Use the updated `entry.sh` and `docker-compose.yml` and rebuild the image with `docker compose up -d --build`.

## Settings in `.env`

| name | what |
|---|---|
| `HUB_USER`, `HUB_UID`, `HUB_GID` | the account inside, the owner of the hub's files on the host |
| `HUB_HOME` | its home inside, where the home volume (`home` here) is mounted (default `/home/<HUB_USER>`); set it to that volume's own path on the host, so the host's home dirs can be mounted too and every path names the same dir inside and out (rebuild the image after changing it) |
| `HUB_TZ` | time zone of the clock's times |
| `HUB_HOSTNAME` | the container's host name, which the hub's `hostname` in the machine table matches |
| `HUB_PROJECT` | optional absolute path of the project clone inside the container, overriding the path inferred from `HUB_PROJECT_ORIGIN` |
| `HUB_PROJECT_ORIGIN` | optional project Git URL, used for the initial clone |
| `HUB_TASKQ_ORIGIN` | where to clone the scheduler code from (default the GitHub repo) |
| `HUB_SSH_DIR` | the host's `~/.ssh`, mounted read-only: keys, config and known hosts for ssh to executors and git |
| `HUB_CONFIG_DIR` | absolute path to site settings on the host, usually `~/.taskq/config`. The hub reads the machine table, `specs/` and `notes/` here and writes `live.json` here. |
| `HUB_CONFIG_TARGET` | config mount point relative to the container's home. Use `.taskq/config` for new deployments. |
| `HUB_DATA` | a host directory mounted at the same path: the hub's root and data, and the roots of executors on this host |
| `HUB_PUSH_URL` | the push server (ntfy; default https://ntfy.sh); the channel name is in `HUB_CONFIG_DIR/ntfy_topic`, an access token in `HUB_CONFIG_DIR/ntfy_token` |
| `HUB_PUSH_DETAIL` | `0`: pushes say only how many items need attention, never task names, paths or error text |
| `HUB_HEARTBEAT` | URL `taskq hub run` fetches every so often while its passes succeed, so an outside service (a dead-man's switch) alerts when they stop |
| `HUB_IDLE` | `1`: start the container without `taskq hub run`, for maintenance (below) |

More host dirs go in `docker-compose.override.yml` beside these files (compose reads it with the main one), each mounted at its own
path (`- /work:/work`): `taskq submit` takes a workspace anywhere the container sees at the same path as the host, and refuses any other.

The hub's machine table entry: `hostname` matching `HUB_HOSTNAME`, `ssh=None`, no `agent`, `roles=("hub", "store")`,
`transfer=(<public https address>, <listen address:port>)`. Only project mode needs a matching `repo` if one is given.
The container uses the host's network, so the
bind and ssh jump hosts on the host's loopback work as they did on the host.

Another machine-table machine on the same host (`ssh=None`, such as the host as an executor) needs `agent=True`: the hub shares its
files but not its processes. Its root must lie inside `HUB_DATA`, where both see the same paths, so transfers between them stay
local copies.

`taskq env lock` runs where it is typed and writes beside the spec in `<config>/specs/`. Verify that
`taskq path envs` on the host and `docker exec taskq-hub taskq path envs` see the same files.
Existing links from `~/.taskq/envs` to that directory can stay. If it was a separate directory,
make the specs and locks available at `HUB_CONFIG_DIR/specs` before starting. On the host,
set `TASKQ_STATE` to the absolute path of the hub's state dir in the volume (normally `home/.taskq/hub/state`,
previously `home/.local/state/taskq`) so the files it fetches land in the hub's wheelhouse.

## Running it

- log: `docker logs taskq-hub` (each step that did something, setup's output, failures)
- health: `docker exec taskq-hub taskq-hub check` (also the image's health check: the last step within `HUB_LATE`, see the timings in `queue/README.md`)
- commands: with the hub's `container` set in the machine table, `taskq <command>` on the host runs the hub's commands in the
  container by itself (queue/README.md "Commands on the hub"); any other: `docker exec -it taskq-hub taskq <command>`; a shell:
  `docker exec -it taskq-hub bash`
- stop: `docker compose stop taskq-hub` ends the hub's running jobs and stops the file server; after the next start the passes run
  the lost jobs again
- image: rebuild (`docker compose up -d --build`) only when this directory's files change
- maintenance (moving a dir tree, queue/README.md "Moving a dir tree"): `HUB_IDLE=1 docker compose up -d` starts the container
  without `taskq hub run` (no passes, jobs, clock or file server; the health check fails), so commands run in it by hand;
  `docker compose up -d` starts the loop again

ssh multiplexing masters kept by the host are not visible inside when their `ControlPath` contains `%C` or `%l` (both include the
local host name), and none can be opened there (`~/.ssh` is read-only): machines with `ssh_master` are then not started again
over ssh from the hub until their `ControlPath` names no host name.
