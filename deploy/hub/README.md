# The hub in a container

`taskq-hub` runs `taskq hub run` as its main process: the hub's pueue daemon (its own tasks: transfers, fetches, archives), its
clock (the timed commands `taskq site setup` gives it, with `@reboot` once per start of the daemon) and the file server on the
machine table's `transfer` bind (the hub API, the web console, agents' mailboxes, transfers). `taskq-quick` (profile `quick`) is the
standing temporary tunnel to that file server, for executors with `quick_tunnel`.

The image holds the system, pueue and the start script only. The scheduler code is cloned into the home volume at the first start
(`HUB_TASKQ_ORIGIN`) and kept current by `taskq self update`; `taskq hub run` starts itself again in place when it changes. The project
clone is made there too when missing (`HUB_PROJECT_ORIGIN`).

## Install

    cp -r deploy/hub /data/apps/taskq-hub && cd /data/apps/taskq-hub
    cp .env.example .env && chmod 600 .env    # then fill it in
    docker compose up -d --build

`.env`:

| name | what |
|---|---|
| `HUB_USER`, `HUB_UID`, `HUB_GID` | the account inside, the owner of the hub's files on the host (home `/home/<HUB_USER>`) |
| `HUB_TZ` | time zone of the clock's times |
| `HUB_HOSTNAME` | the container's host name, which the hub's `hostname` in the machine table matches |
| `HUB_PROJECT` | the project clone inside (`~` not expanded): the hub's `repo` in the machine table, the same path |
| `HUB_PROJECT_ORIGIN` | where to clone it from when missing |
| `HUB_TASKQ_ORIGIN` | where to clone the scheduler code from (default the GitHub repo) |
| `HUB_SSH_DIR` | the host's `~/.ssh`, mounted read-only: keys, config and known hosts for ssh to executors and git |
| `HUB_DATA` | a host directory mounted at the same path: the hub's root and data, and the roots of executors on this host |
| `COMPOSE_PROFILES` | `quick` to run the temporary tunnel, empty for none |
| `HUB_SERVE`, `HUB_QUICK_METRICS` | the tunnel's target and metrics address: the hub's `transfer` bind and its `quick` without `http://` |

The hub's machine table entry: `hostname` matching `HUB_HOSTNAME`, `ssh=None`, no `agent`, `roles=("hub", "store")`,
`repo=HUB_PROJECT`, `pueue="/usr/local/bin/pueue"`, `transfer=(<public https address>, HUB_SERVE)`, `quick="http://" + HUB_QUICK_METRICS`
with the quick profile. The container uses the host's network, so the bind and ssh jump hosts on the host's loopback work as
they did on the host.

Another machine-table machine on the same host (`ssh=None`, such as the host as an executor) needs `agent=True`: the hub shares its
files but not its processes. Its root must lie inside `HUB_DATA`, where both see the same paths, so transfers between them stay
local copies.

## Moving a hub that ran on the host

1. Stop the host's hub: its clock (`echo '[]' | python3 "$(taskq path core)/sync/agent.py" clock <machine>`) and its file server
   (the PID in `~/.local/state/taskq/tunnel_srv/serve.pid`); a hub pueue task still running finishes first.
2. Move the hub's state out of the way on the host and copy it into the home volume: `~/.local/state/taskq` and
   `~/.config/taskq` without the host agent's `agent-<machine>.*` files, which stay. Nothing of the hub's may stay behind on the
   host: a hub database left there is still read by commands typed on the host with `--here`.
3. `docker compose up -d --build`, then in the container `taskq site setup <machine>` for the host as an executor (its agent's
   clock now runs only its own timed commands).
4. Sign the host in like any other machine: `taskq device add <machine> --scope <scope>` in the container, `taskq login <url>` on
   the host.

`taskq env lock` needs conda, which the image does not have: run it on the host with `TASKQ_STATE` set to the volume's
`home/.local/state/taskq`, so the packages it fetches land in the hub's wheelhouse.

## Running it

- log: `docker logs taskq-hub` (each step that did something, setup's output, failures)
- health: `docker exec taskq-hub taskq-hub check` (also the image's health check: the last step within three minutes and the pueue
  daemon up)
- commands: `docker exec -it taskq-hub taskq <command>`; a shell: `docker exec -it taskq-hub bash`
- stop: `docker compose stop taskq-hub` shuts the pueue daemon down (its running tasks end) and stops the file server; the next
  start puts back what was interrupted (its `@reboot` step)
- image: rebuild (`docker compose up -d --build`) only when this directory's files change

ssh multiplexing masters kept by the host are not visible inside when their `ControlPath` contains `%C` or `%l` (both include the
local host name), and none can be opened there (`~/.ssh` is read-only): machines with `ssh_master` are then not started again
over ssh from the hub until their `ControlPath` names no host name.
