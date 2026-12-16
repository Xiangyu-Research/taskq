# The hub in a container

`taskq-hub` runs `taskq hub run` as its main process: the hub's jobs (transfers, fetches, archives, env builds), its clock (the
timed commands `taskq site setup` gives it, with `@reboot` once per start of the container) and the file server on the machine
table's `transfer` bind (the hub API, the web console, agents' mailboxes, transfers).

The image holds the system and the start script only. The scheduler code is cloned into the home volume at the first start
(`HUB_TASKQ_ORIGIN`) and kept current by `taskq self update`; `taskq hub run` starts itself again in place when it changes. The project
clone is made there too when missing (`HUB_PROJECT_ORIGIN`).

## Install

    cp -r deploy/hub /data/apps/taskq-hub && cd /data/apps/taskq-hub
    cp .env.example .env && chmod 600 .env    # then fill it in
    mkdir -p home && sudo chown <HUB_UID>:<HUB_GID> home    # the hub's home, owned by the account inside (Docker would make it as root)
    docker compose up -d --build

`.env`:

| name | what |
|---|---|
| `HUB_USER`, `HUB_UID`, `HUB_GID` | the account inside, the owner of the hub's files on the host |
| `HUB_HOME` | its home inside, where the home volume (`home` here) is mounted (default `/home/<HUB_USER>`); set it to that volume's own path on the host, so the host's home dirs can be mounted too and every path names the same dir inside and out (rebuild the image after changing it) |
| `HUB_TZ` | time zone of the clock's times |
| `HUB_HOSTNAME` | the container's host name, which the hub's `hostname` in the machine table matches |
| `HUB_PROJECT` | the project clone inside (`~` not expanded): the hub's `repo` in the machine table, the same path |
| `HUB_PROJECT_ORIGIN` | where to clone it from when missing |
| `HUB_TASKQ_ORIGIN` | where to clone the scheduler code from (default the GitHub repo) |
| `HUB_SSH_DIR` | the host's `~/.ssh`, mounted read-only: keys, config and known hosts for ssh to executors and git |
| `HUB_CONFIG_DIR` | the host's `~/.config/taskq`, the site settings dir, mounted read-write at the hub's own `~/.config/taskq`: the hub reads the machine table, `specs/` and `notes/` there with no `TASKQ_CONFIG`, and writes its own state files there (`live.json`, `ntfy_topic`, its clock) |
| `HUB_DATA` | a host directory mounted at the same path: the hub's root and data, and the roots of executors on this host |
| `HUB_PUSH_URL` | the push server (ntfy; default https://ntfy.sh); the channel name is in `HUB_CONFIG_DIR/ntfy_topic`, an access token in `HUB_CONFIG_DIR/ntfy_token` |
| `HUB_PUSH_DETAIL` | `0`: pushes say only how many items need attention, never task names, paths or error text |
| `HUB_HEARTBEAT` | URL `taskq hub run` fetches every so often while its passes succeed, so an outside service (a dead-man's switch) alerts when they stop |
| `HUB_IDLE` | `1`: start the container without `taskq hub run`, for maintenance (below) |

More host dirs go in `docker-compose.override.yml` beside these files (compose reads it with the main one), each mounted at its own
path (`- /work:/work`): `taskq submit` takes a workspace anywhere the container sees at the same path as the host, and refuses any other.

The hub's machine table entry: `hostname` matching `HUB_HOSTNAME`, `ssh=None`, no `agent`, `roles=("hub", "store")`,
`repo=HUB_PROJECT`, `transfer=(<public https address>, <listen address:port>)`. The container uses the host's network, so the
bind and ssh jump hosts on the host's loopback work as they did on the host.

Another machine-table machine on the same host (`ssh=None`, such as the host as an executor) needs `agent=True`: the hub shares its
files but not its processes. Its root must lie inside `HUB_DATA`, where both see the same paths, so transfers between them stay
local copies.

`taskq env lock` runs where it is typed, not in the container (it writes the lock next to the env spec in the config dir), and needs only Python
and network access: on the host, set `TASKQ_STATE` to the volume's `home/.local/state/taskq` so the files it fetches land in the hub's
wheelhouse.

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
