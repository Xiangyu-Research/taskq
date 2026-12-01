"""Test machine table: same shape and fields as a real one (fields in queue/schema.py, taskq machines fields), one entry per
physical machine:
  hub          hub queue and store (home of results) (whichever machine runs the tests is this one); its root holds the bundle
               used to run store operations
  site-res     resident executor: GPU 1, GPU 0 (60 minutes of quiet after someone else used it), plus
               one CPU worker
  site-slurm   Slurm executor, also the archive backup
  site-slurm2  another Slurm account (GPU jobs only; same hostname as site-slurm, told apart by TASKQ_MACHINE)
ssh names (fake-...), env names, dirs and job options are made up. Envs are hand-made venvs under testdata/venv (fake
bin/activate: only records the venv name in DEMO_ACTIVE_VENV).
"""
import os
import re
import socket

FAKE = os.path.dirname(os.path.dirname(os.path.abspath(__file__))) if "__file__" in globals() else "/nonexistent"
WS_TASK_VARS = {"DEMO_FAST": "1", "DEMO_FAST_LOADER": "1"}
LOCAL = re.escape(socket.gethostname().split(".")[0])
WS1_ROOT = "/mnt/disk1/datasets/ee09fdd2"


def venv(name):
    return ("venv", FAKE + "/venv/" + name)


SLURM_ENVS = {"base": venv("base0"), "alt": venv("alt"), "alt2": venv("alt2"), "x3": venv("x3"), "x1": venv("x1"), "stats": venv("stats0")}

MACHINES = {
    "hub": dict(label="hub", hostname=r"hub-host|" + LOCAL, ssh=None, roles=("hub", "store"), repo="~/auto/demo",
                root="~/demo_root", data="/data/others/DEMO_DATA", worker_env="base",
                envs={"base": venv("base0"), "alt": venv("alt"), "alt2": venv("alt2"), "stats": venv("stats0"), "x1": venv("x1"),
                      "x2": venv("x2")},
                disk=("/data/others/DEMO_DATA", 100, None),
                transfer=("https://transfer.example.org", "172.18.0.1:18090")),
    "site-res": dict(label="res", hostname=r"gpu-host", ssh="fake-res-host", scheduler="resident", root=WS1_ROOT,
                       worker_env="base", envs={"base": venv("w0"), "alt": venv("alt"), "alt2": venv("alt2"), "stats": venv("stats0")},
                       workers=[dict(gpu="1"),
                                dict(gpu="0"),
                                dict(cpus=8)],
                       disk=("/mnt/disk1", 40, 15), gpu_log=True, budget=(100, 50),
                       task_vars=WS_TASK_VARS, ready=2),
    "site-slurm": dict(label="Slurm", hostname=r"(login|gpu|cpu)\d+", ssh="fake-slurm-login", scheduler="slurm", root="~/q",
                       budget=(15, 30), worker_env="base", envs=SLURM_ENVS,
                       roles=("backup",), backup="~/st/DEMO_DATA",
                       jobs=dict(gpu=dict(partition="gpu-a", gres="gpu:a:1", qos={"long": ("3-00:00:00", 4)})),
                       ssh_master=True, ready=2,
                       env_job="-p cpu-part --qos=normal -c 8 --mem=16G -t 120"),
    "site-slurm2": dict(label="Slurm2", hostname=r"(login|gpu|cpu)\d+", ssh="fake-site-slurm2", scheduler="slurm", root="~/q",
                        budget=(15, 30), worker_env="base", envs={"base": venv("pt")},
                        jobs=dict(gpu=dict(partition="gpu-a", gres="gpu:a:1", cpus=30, mem="60G", qos={"long": ("3-00:00:00", 1)})),
                        ssh_master=True, ready=2,
                        env_job="-p cpu-part --qos=normal -c 4 --mem=4G"),
}
