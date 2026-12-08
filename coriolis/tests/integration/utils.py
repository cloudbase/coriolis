# Copyright 2026 Cloudbase Solutions Srl
# All Rights Reserved.

"""
Integration test utils.
"""

import json
import os
import socket
import subprocess
import tempfile
import time
import uuid

import paramiko
from oslo_log import log as logging

from coriolis import utils as coriolis_utils

LOG = logging.getLogger(__name__)

DATA_MINION_IMAGE = "coriolis-data-minion:test"

# Unique per test-process prefix for loop device backing files, so that
# destroy_leaked_loop_devices() only ever touches devices created by this session.
_LOOPDEV_BACKING_PREFIX = "coriolis-loopdev-%s-" % uuid.uuid4().hex[:8]

# device_path: backing_sparse_file, for devices created by create_loop_device().
_loop_backing_files: dict[str, str] = {}


def get_host_disk_devices() -> set:
    """Return /dev paths of disk / loop block devices visible on the host."""
    result = _run(["lsblk", "-Jb", "-o", "NAME,TYPE"], check=False)
    if result.returncode != 0:
        return set()

    data = json.loads(result.stdout)
    return {
        "/dev/%s" % d["name"]
        for d in data.get("blockdevices", [])
        if d["type"] in ("disk", "loop")
    }


def create_loop_device(size_bytes) -> str:
    """Create a *size_bytes* sparse file and attach it as a loop device.

    :returns: the /dev/loopN path.
    """
    fd, backing_file = tempfile.mkstemp(prefix=_LOOPDEV_BACKING_PREFIX)
    os.close(fd)
    _run(["truncate", "-s", str(size_bytes), backing_file])

    result = _run(["losetup", "--find", "--show", backing_file])
    device_path = result.stdout.decode().strip()
    _loop_backing_files[device_path] = backing_file
    LOG.info("loop device created: %s (%d bytes)", device_path, size_bytes)

    return device_path


def remove_loop_device(device_path):
    """Detach *device_path* and remove its backing file."""
    _run(["losetup", "-d", device_path], check=False)

    backing_file = _loop_backing_files.pop(device_path, None)
    if backing_file:
        try:
            os.unlink(backing_file)
        except OSError:
            pass


def destroy_leaked_loop_devices():
    """Detach and remove any loop devices left over from this session.

    First cleans up everything still tracked in-process, then scans losetup for devices
    this session created (matched via _LOOPDEV_BACKING_PREFIX on the backing file) but
    lost track of..
    """
    for device_path in list(_loop_backing_files):
        remove_loop_device(device_path)

    result = _run(["losetup", "-J"], check=False)
    if result.returncode != 0:
        return

    for entry in json.loads(result.stdout).get("loopdevices", []):
        back_file = entry.get("back-file") or ""
        if not os.path.basename(back_file).startswith(_LOOPDEV_BACKING_PREFIX):
            continue

        device_path = entry["name"]
        LOG.warning("Destroying leaked loop device: %s", device_path)
        _run(["losetup", "-d", device_path], check=False)
        try:
            os.unlink(back_file)
        except OSError:
            pass


def write_test_pattern(device_path, chunk_size=4096):
    """Fill *device_path* with a repeating 4-byte test pattern.

    Returns the pattern bytes so callers can verify the destination later.
    The write is done with ``dd`` so it works on raw block devices.
    """
    pattern = b"\xde\xad\xbe\xef"
    # Write the pattern to a temp file, then dd it onto the device.
    with tempfile.NamedTemporaryFile(delete=False) as tmp:
        tmp_path = tmp.name
        tmp.write(pattern * (chunk_size // len(pattern)))

    try:
        _run(
            [
                "dd",
                "if=%s" % tmp_path,
                "of=%s" % device_path,
                "bs=%d" % chunk_size,
                "conv=notrunc",
            ],
        )
        _run(["sync"])
    finally:
        os.unlink(tmp_path)

    return pattern


def write_bytes_at_offset(device_path, offset, data):
    """Write *data* at *offset* bytes into *device_path*."""
    with open(device_path, "r+b") as fh:
        fh.seek(offset)
        fh.write(data)


def devices_match(path_a, path_b):
    """Return True if the contents of two block devices are identical."""
    result = _run(["cmp", "--silent", path_a, path_b], check=False)
    return result.returncode == 0


def _run(cmd, check=True):
    LOG.debug("Running: %s", " ".join(str(c) for c in cmd))
    try:
        return subprocess.run(
            cmd,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            check=check,
        )
    except subprocess.CalledProcessError as ex:
        LOG.error(
            "Command failed: %s, return code: %s, stderr: %s",
            " ".join(str(c) for c in cmd),
            ex.returncode,
            ex.stderr,
        )
        raise


def wait_for_ssh(host, port, username, pkey_path, timeout=30):
    """Block until SSH on *host*:*port* accepts connections.

    :param host: hostname or IP
    :param port: SSH port
    :param username: SSH username
    :param pkey_path: path to the private key file
    :param timeout: seconds before raising AssertionError
    """
    pkey = paramiko.RSAKey.from_private_key_file(pkey_path)
    deadline = time.monotonic() + timeout
    last_exc = None
    while time.monotonic() < deadline:
        try:
            client = coriolis_utils.connect_ssh(
                host, port, username, pkey=pkey, connect_timeout=5
            )
            client.close()
            return
        except (paramiko.SSHException, socket.error, OSError) as exc:
            last_exc = exc
            time.sleep(1)
    raise AssertionError(
        "SSH %s@%s:%d not ready after %ds: %s"
        % (username, host, port, timeout, last_exc)
    )


# Docker utils


def list_containers(prefixes) -> set:
    result = subprocess.run(
        ["docker", "ps", "-a", "--format", "{{.Names}}"],
        capture_output=True,
        text=True,
    )

    return {
        name
        for name in result.stdout.splitlines()
        if any(name.startswith(p) for p in prefixes)
    }


def container_image_exists(image_name):
    result = subprocess.run(
        ["docker", "image", "inspect", image_name],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )

    return result.returncode == 0


def start_container(container_id):
    """Start a stopped Docker container."""
    _run(["docker", "start", container_id], check=False)


def _run_container(image, name, extra_args=None):
    cmd = ["docker", "run", "--detach", "--name", name]
    if extra_args:
        cmd.extend(extra_args)
    cmd.append(image)
    result = _run(cmd)
    return result.stdout.decode().strip()


def run_container(
    image,
    name,
    is_systemd=False,
    ssh_key=None,
    volumes=None,
    devices=None,
    device_cgroup_rules=None,
    extra_args=None,
):
    """Start a detached Docker container and return its container ID.

    :param image: Docker image name / tag to run.
    :param name: Name to assign to the container.
    :param is_systemd: If the container is running systemd. If true, the
      necessary volumes, security opts, and caps are added for it to run.
    :param ssh_key: SSH key to add as a volume to the authorized_keys.
    :param volumes: List of volumes to attach to the container.
    :param devices: List of devices to attach to the container.
    :param device_cgroup_rules: List of device cgroup rules (e.g.
      ``["b *:* rwm"]``). This is needed for device hotplug after container
      creation.
    :param extra_args: Optional list of extra ``docker run`` arguments.
    :returns: container ID string (stripped).
    """
    volumes = volumes or []
    devices = devices or []
    device_cgroup_rules = device_cgroup_rules or []
    extra_args = extra_args or []
    sec_opts = []
    caps = []

    if is_systemd:
        volumes += ["/sys/fs/cgroup:/sys/fs/cgroup:rw"]
        sec_opts = ["apparmor=unconfined"]
        caps = ["SYS_ADMIN"]
        extra_args += ["--cgroupns=host"]

    if ssh_key:
        volumes = [f"{ssh_key}:/root/.ssh/authorized_keys:ro"] + volumes

    for volume in volumes:
        extra_args += ["--volume", volume]

    for device in devices:
        extra_args += ["--device", f"{device}:{device}"]

    for rule in device_cgroup_rules:
        extra_args += ["--device-cgroup-rule", rule]

    for cap in caps:
        extra_args += ["--cap-add", cap]

    for sec_opt in sec_opts:
        extra_args += ["--security-opt", sec_opt]

    return _run_container(image, name, extra_args)


def stop_container(container_id):
    """Stop a Docker container."""
    _run(["docker", "stop", "--time", "5", container_id], check=False)


def remove_container(container_id):
    """Stop and remove a Docker container, ignoring errors.

    :param container_id: container ID or name to stop / remove.
    """
    stop_container(container_id)
    _run(["docker", "rm", "--force", container_id], check=False)


def get_container_ip(container_id):
    """Return the first bridge-network IP address of *container_id*.

    :param container_id: container ID or name
    :returns: IP address string
    """
    try:
        result = _run(
            [
                "docker",
                "inspect",
                "--format",
                "{{range.NetworkSettings.Networks}}{{.IPAddress}}{{end}}",
                container_id,
            ]
        )
    except subprocess.CalledProcessError as ex:
        if "template parsing error" in ex.stderr:
            # Fallback to the old format.
            result = _run(
                [
                    "docker",
                    "inspect",
                    "--format",
                    "{{.NetworkSettings.IPAddress}}",
                    container_id,
                ]
            )
        else:
            raise
    return result.stdout.decode().strip()


def _get_container_pid(container_id):
    """Return the host PID of the init process of *container_id*."""
    result = _run(["docker", "inspect", "--format", "{{.State.Pid}}", container_id])
    return int(result.stdout.decode().strip())


def hotplug_device_to_container(container_id, device_path, link_path=None):
    """Create a device node for *device_path* in *container_id*'s namespace.

    If *link_path* is given, it is also created as a symlink to the device node,
    similarly to the udev links under /dev/disk/by-id/ for the disks of a VM.

    Noop if the device node already exists in the container (e.g.: it was already
    hotplugged by a previous call, such as an earlier incremental replication pass).
    """
    pid = _get_container_pid(container_id)
    if link_path:
        _run(
            [
                "nsenter",
                "--target",
                str(pid),
                "--mount",
                "--",
                "sh",
                "-c",
                'mkdir -p "$(dirname "$2")" && ln -sfn "$1" "$2"',
                "sh",
                device_path,
                link_path,
            ]
        )

    exists = _run(
        ["nsenter", "--target", str(pid), "--mount", "--", "test", "-e", device_path],
        check=False,
    )
    if exists.returncode == 0:
        return

    stat_result = os.stat(device_path)
    major = os.major(stat_result.st_rdev)
    minor = os.minor(stat_result.st_rdev)

    _run(
        [
            "nsenter",
            "--target",
            str(pid),
            "--mount",
            "--",
            "mknod",
            device_path,
            "b",
            str(major),
            str(minor),
        ]
    )


def unplug_device_from_container(container_id, device_path, link_path=None):
    """Remove a device node from *container_id*'s mount namespace.

    If *link_path* is given, the symlink created for it by
    hotplug_device_to_container is removed as well.
    """
    pid = _get_container_pid(container_id)
    paths = [device_path]
    if link_path:
        paths.append(link_path)

    _run(
        [
            "nsenter",
            "--target",
            str(pid),
            "--mount",
            "--",
            "rm",
            "-f",
            *paths,
        ],
        check=False,
    )
