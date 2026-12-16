# Copyright 2026 Cloudbase Solutions Srl
# All Rights Reserved.

"""
SSH helpers for test providers which need to run commands inside test VMs.
"""

import collections
import time

import paramiko
from oslo_log import log as logging

from coriolis import utils

LOG = logging.getLogger(__name__)

# Default guest login, matching the well-known Cirros test image. Can be overridden
# through ``source.guest_ssh`` in providers.yaml.
DEFAULT_GUEST_SSH = {"username": "cirros", "password": "gocubsgo"}

ExecResult = collections.namedtuple("ExecResult", ["returncode", "stdout", "stderr"])


def get_guest_ssh_config(source_config: dict) -> dict:
    """Return the guest SSH login: the defaults, updated by ``guest_ssh``.

    Recognized keys are ``username``, ``password``, ``pkey_path``, ``port``
    and ``port_timeout``.
    """
    return {**DEFAULT_GUEST_SSH, **source_config.get("guest_ssh", {})}


def exec_ssh_command(ip: str, command: str, guest_ssh: dict) -> ExecResult:
    """Run *command* on *ip* over SSH, waiting for the guest's SSH port to open.

    *guest_ssh* is a dict as returned by ``get_guest_ssh_config``.
    """
    port = guest_ssh.get("port", 22)
    # RHEL guests relabel their filesystem on first boot and may reboot,
    # which can take well over the previous five-minute default on slower
    # storage. Allow 30 minutes unless the fixture overrides it.
    max_wait = guest_ssh.get("port_timeout", 1800)
    deadline = time.monotonic() + max_wait
    utils.wait_for_port_connectivity(ip, port, max_wait=max_wait)

    ssh = paramiko.SSHClient()
    ssh.set_missing_host_key_policy(paramiko.AutoAddPolicy())
    try:
        while True:
            try:
                ssh.connect(
                    hostname=ip,
                    port=port,
                    username=guest_ssh["username"],
                    password=guest_ssh.get("password"),
                    key_filename=guest_ssh.get("pkey_path"),
                    timeout=10,
                )
                break
            except (paramiko.SSHException, OSError):
                # The port may briefly accept connections while the guest
                # is still booting or restarting sshd, then reset the
                # banner. Keep trying until the overall deadline.
                if time.monotonic() >= deadline:
                    raise
                LOG.debug("SSH is not ready yet on %s:%s, retrying", ip, port)
                time.sleep(5)
        _, stdout, stderr = ssh.exec_command(command)
        returncode = stdout.channel.recv_exit_status()
        return ExecResult(returncode, stdout.read().decode(), stderr.read().decode())
    finally:
        ssh.close()
