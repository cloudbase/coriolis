# Copyright 2026 Cloudbase Solutions Srl
# All Rights Reserved.

"""
Abstract base classes for test import / export providers.

Based on the Base* provider convention from coriolis/providers/base.py.

BaseTestImportProvider and BaseTestExportProvider contain provider-specific
logic not currently defined in the import / export providers, meant to be
used for testing-only purposes:
    - detect leaked resources
    - delete deployed replicas
    - list the disks attached to minion machines
"""

import abc
import json
import unittest

from oslo_log import log as logging

from coriolis import context as coriolis_context
from coriolis import exception, utils

LOG = logging.getLogger(__name__)

# Writes random data to a file in the current (home) directory, and flushes it.
_MUTATE_DATA_COMMAND = "dd if=/dev/urandom of=coriolis-marker bs=512 count=8 && sync"

# Lists all the block devices as JSON, empty ones included, along with their
# partitions and holders, which only get nested under them when listing their NAME:
_LIST_BLOCK_DEVICES_COMMAND = "lsblk -a -J -b -p -o NAME,KNAME,TYPE,SIZE,MOUNTPOINT"
# Lists the block device nodes in /dev:
_LIST_BLOCK_DEVICE_NODES_COMMAND = "find /dev -maxdepth 1 -type b"


def _is_in_use(block_device: dict) -> bool:
    """Whether the block device, or any of its partitions or holders, is mounted
    or used as swap."""
    return bool(block_device.get("mountpoint")) or any(
        _is_in_use(child) for child in block_device.get("children", [])
    )


def get_linux_minion_disks(
    minion_connection_info: dict,
    disk_types: tuple = ("disk",),
    include_empty: bool = False,
) -> list:
    """Return the paths of the disks attached to a Linux minion machine.

    Lists them over SSH, as Coriolis does when OS morphing: the block devices of
    the given ``lsblk`` types which have a node in the minion's /dev, as ``lsblk``
    reads sysfs, which containers share with their host. The disks holding mounted
    filesystems or swap are the minion's own, so they are left out, as are empty
    devices (e.g. unconnected network block devices), unless requested.
    """
    ssh = utils.connect_ssh(
        minion_connection_info["ip"],
        minion_connection_info.get("port", 22),
        minion_connection_info["username"],
        pkey=minion_connection_info.get("pkey"),
        password=minion_connection_info.get("password"),
        connect_timeout=30,
    )
    try:
        block_devices = json.loads(
            utils.exec_ssh_cmd(ssh, _LIST_BLOCK_DEVICES_COMMAND)
        )["blockdevices"]
        nodes = set(utils.exec_ssh_cmd(ssh, _LIST_BLOCK_DEVICE_NODES_COMMAND).split())
    finally:
        ssh.close()

    return sorted(
        block_device["kname"]
        for block_device in block_devices
        if block_device["type"] in disk_types
        and (include_empty or int(block_device["size"]))
        and block_device["kname"] in nodes
        and not _is_in_use(block_device)
    )


class BaseTestExportProvider(abc.ABC):
    """Base test provider to be used by export providers.

    The base implementation relies on a pre-existing VM referenced by
    ``source.instance_name`` in providers.yaml, which will then be used in the
    integration tests.

    Providers that need to track / clean up leaked resources around this default
    behavior (e.g.: export-side snapshots) should override ``initialize()`` /
    ``teardown()``.

    Must be mixed in ahead of the concrete ExportProvider class, and its
    own ``__init__`` called explicitly, e.g.:

        class FooTestExportProvider(BaseTestExportProvider, FooExportProvider):
            def __init__(self, event_handler=None):
                FooExportProvider.__init__(self, event_handler)
                BaseTestExportProvider.__init__(self)
    """

    def __init__(self):
        self._ctxt = coriolis_context.get_admin_context()
        self._connection_info = None
        self._instance_name = None

    def initialize(self, connection_info: dict, source_config: dict):
        """One-time initialization, before any tests run.

        Can be used to list the current resources on the source provider,
        which can then be used to check if any test resources leaked and
        clean them.
        """
        self._connection_info = connection_info
        self._instance_name = source_config.get("instance_name")

    def teardown(self, connection_info: dict):
        """One-time teardown called at atexit.

        Can be used to check and clean any leaked test resources.
        """

    def check_prerequisites(self):
        """Raise ``unittest.SkipTest`` if required infrastructure is absent."""
        provider_name = type(self).__name__

        if not self._connection_info:
            raise unittest.SkipTest(
                "%s requires 'source.connection_info' in providers.yaml" % provider_name
            )

        if not self._instance_name:
            raise unittest.SkipTest(
                "%s requires 'source.instance_name' in providers.yaml" % provider_name
            )

        try:
            self.validate_connection(self._ctxt, self._connection_info)
        except Exception as ex:
            raise unittest.SkipTest() from ex

    def get_test_instance(self, size_mb: int):
        """Return ``(instance_name, source_environment)`` to use for one test.

        *size_mb* is a hint for providers that create disposable block devices;
        providers backed by a pre-existing VM ignore it.

        The returned ``source_environment`` is merged into the transfer's
        source_environment; it is only non-empty for providers that need to
        advertise something about the instance they just created (e.g.: the
        core test provider's ``instance_block_devices``).
        """
        return self._instance_name, {}

    def delete_test_instance(self, instance_name: str):
        """Release resources allocated by ``get_test_instance()``, if any."""

    def get_test_instance_device(self, instance_name: str):
        """Return the local block-device path backing *instance_name*.

        Only meaningful for providers that back test instances with a host-readable
        device (the core test provider); other providers return ``None``.
        """
        return None

    def can_exec_test_vm(self) -> bool:
        """Whether ``exec_test_vm`` is implemented.

        The default is False; tests that need to run commands inside the source
        instance (e.g.: to change its data) are skipped when this is False.
        """
        return False

    def exec_test_vm(self, instance_name: str, command: str):
        """Run the shell *command* inside *instance_name*.

        Returns an ``ssh_utils.ExecResult`` (``returncode``, ``stdout``, ``stderr``).
        Only called when ``can_exec_test_vm()`` is True. Providers are expected to
        SSH into the instance, or to otherwise enter its filesystem if it is not
        reachable (e.g.: chroot for the core test provider).
        """
        raise NotImplementedError(
            "%s does not support executing commands in test instances"
            % type(self).__name__
        )

    def mutate_test_instance_data(self, instance_name: str):
        """Change some data on *instance_name*'s primary disk.

        Called between two executions of the same transfer to force a detectable
        difference for an incremental sync to pick up. Only called when
        ``can_exec_test_vm()`` is True.
        """
        result = self.exec_test_vm(instance_name, _MUTATE_DATA_COMMAND)
        if result.returncode != 0:
            raise exception.CoriolisException(
                "Failed to mutate the data of instance '%s' (exit code %s): %s"
                % (instance_name, result.returncode, result.stderr)
            )

    def get_minion_disks(self, minion_connection_info: dict) -> list:
        """Return the paths of the disks attached to a minion machine of the
        source minion pools, besides the minion's own disks.

        Used to check that transfers leave none attached to the minions, which
        other transfers go on to use. The default lists the disks of Linux minions
        over SSH (see ``get_linux_minion_disks``). Providers whose minions have
        unmounted disks of their own (e.g. config drives) must leave them out.
        """
        return get_linux_minion_disks(minion_connection_info)


class BaseTestImportProvider(abc.ABC):
    def initialize(self, connection_info: dict):
        """One-time initialization, before any tests run.

        Can be used to list the current resources on the target provider,
        which can then be used to check if any test resources leaked and
        clean them.
        """

    def teardown(self, connection_info: dict):
        """One-time teardown called at atexit.

        Can be used to check and clean any leaked test resources.
        """

    def check_prerequisites(self):
        """Raise ``unittest.SkipTest`` if required infrastructure is absent."""

    def delete_deployed_instance(
        self,
        connection_info: dict,
        instance_name: str,
    ):
        """Destroy the VM created at the destination by a completed deployment.

        Called during integration test cleanup after each deployment test, so
        that finalized VMs do not accumulate across runs and cause failures in
        later tests (e.g. name collisions, resource exhaustion).
        """

    def get_minion_disks(self, minion_connection_info: dict) -> list:
        """Return the paths of the disks attached to a minion machine of the
        destination minion pools, besides the minion's own disks.

        Used to check that transfers and deployments leave none attached to the
        minions, which others go on to use. The default lists the disks of Linux
        minions over SSH (see ``get_linux_minion_disks``). Providers whose minions
        have unmounted disks of their own (e.g. config drives) must leave them out.
        """
        return get_linux_minion_disks(minion_connection_info)
