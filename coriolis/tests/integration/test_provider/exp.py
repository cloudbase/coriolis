# Copyright 2026 Cloudbase Solutions Srl
# All Rights Reserved.

"""
Export-side (source) implementation of the test provider.

Uses Replicator (via SSH to a Docker data-minion container) to deploy and
manage the coriolis-replicator service and perform disk replication.
"""

import csv
import io
import os
import shutil
import tempfile
import time
import unittest
import uuid

from oslo_config import cfg
from oslo_log import log as logging

from coriolis import constants, events
from coriolis.providers import backup_writers
from coriolis.providers import replicator as replicator_module
from coriolis.providers.base import (
    BaseEndpointInstancesProvider,
    BaseEndpointInventoryExportProvider,
    BaseEndpointSourceOptionsProvider,
    BaseReplicaExportProvider,
    BaseReplicaExportValidationProvider,
    BaseSourceMinionPoolProvider,
    BaseUpdateSourceReplicaProvider,
)
from coriolis.tests.integration import osmorphing_utils, provider_test_base, ssh_utils
from coriolis.tests.integration import utils as test_utils
from coriolis.tests.integration.test_provider import common

CONF = cfg.CONF
LOG = logging.getLogger(__name__)

# Real VMs always have at least one NIC; destination providers may reject an
# instance with no NIC. "network_map" in the destination's environment options
# must map "test-network" to an existing network on the destination.
_TEST_NIC_NETWORK_NAME = "test-network"
_TEST_NIC_MAC_PREFIX = "fa:16:3e"

# Name prefixes used by deploy_replica_source_resources.
_CONTAINER_PREFIXES = ("coriolis-replicator-",)


class TestExportProvider(
    common.TestProviderMixin,
    BaseEndpointInstancesProvider,
    BaseEndpointInventoryExportProvider,
    BaseEndpointSourceOptionsProvider,
    BaseUpdateSourceReplicaProvider,
    BaseReplicaExportProvider,
    BaseReplicaExportValidationProvider,
    provider_test_base.BaseTestExportProvider,
    BaseSourceMinionPoolProvider,
):
    """Source-side provider backed by a local loop device.

    ``connection_info`` (the source endpoint's connection info) has the form::

        {
            "pkey_path": "/root/.ssh/id_rsa",  # key for localhost SSH
        }

    ``source_environment`` (per-transfer source settings) has the form::

        {
            "instance_block_devices": {
                "instance-1": ["/dev/sdX"],  # source block device(s)
            },
        }
    """

    platform = "test-src"

    def __init__(self, event_handler):
        self._event_handler = event_handler
        self._test_devices = {}  # instance_name -> loop device path
        self._scenario_instances = {}  # instance_name -> cleanup state
        self._test_nics = {}  # instance_name -> test NIC info
        self._scenarios = {}

    def _get_test_nic(self, instance_name):
        """Return a stable, unique NIC for the given test instance.

        Reusing one hard-coded MAC across sequential test VMs makes DHCP
        servers hand out a stale lease, which can leave the final VM
        unreachable. Generate a fresh locally-administered MAC per instance.
        """
        nic = self._test_nics.get(instance_name)
        if nic is None:
            mac = "%s:%02x:%02x:%02x" % (
                _TEST_NIC_MAC_PREFIX,
                *uuid.uuid4().bytes[:3],
            )
            nic = {
                "id": mac,
                "network_name": _TEST_NIC_NETWORK_NAME,
                "mac_address": mac,
            }
            self._test_nics[instance_name] = nic
        return nic

    # BaseTestExportProvider - test only

    def initialize(self, connection_info: dict, source_config: dict):
        self._initial_containers = test_utils.list_containers(
            self._get_container_prefixes(_CONTAINER_PREFIXES)
        )
        self._scenarios = source_config.get("scenarios") or {}
        self._connection_info = connection_info

    def teardown(self, connection_info: dict):
        for instance_name in list(self._scenario_instances):
            self.delete_test_instance(instance_name)

        new_containers = test_utils.list_containers(
            self._get_container_prefixes(_CONTAINER_PREFIXES)
        )
        leaked_containers = new_containers - self._initial_containers

        if not leaked_containers:
            return

        for name in leaked_containers:
            test_utils.remove_container(name)

        raise AssertionError(
            "Found leaked containers during teardown: %s" % leaked_containers
        )

    def check_prerequisites(self):
        if not shutil.which("busybox"):
            raise unittest.SkipTest(
                "A statically linked 'busybox' binary is required on the host "
                "(e.g.: the busybox-static package)"
            )

        if not test_utils.container_image_exists(test_utils.DATA_MINION_IMAGE):
            raise unittest.SkipTest(
                "Docker image '%s' not found; build it with: "
                "docker build -t %s "
                "coriolis/tests/integration/dockerfiles/data-minion/"
                % (test_utils.DATA_MINION_IMAGE, test_utils.DATA_MINION_IMAGE)
            )

    def get_scenario_config(self, scenario):
        config = super().get_scenario_config(scenario)
        if not config:
            return config

        config = dict(config)
        config["guest_ssh"] = {
            "username": "root",
            "pkey_path": self._connection_info["pkey_path"],
            **(config.get("guest_ssh") or {}),
        }
        return config

    def get_test_instance(self, size_mb: int = None, scenario=None):
        if scenario is not None:
            return self._create_scenario_instance(scenario)

        if size_mb is None:
            raise RuntimeError("Either size_mb or scenario is required.")

        device = test_utils.create_loop_device(size_mb * 1024 * 1024)
        osmorphing_utils.write_busybox_rootfs_to_device(device)

        instance_name = "%s-%s" % (os.path.basename(device), uuid.uuid4().hex[:8])
        self._test_devices[instance_name] = device

        return instance_name, {
            "instance_block_devices": {instance_name: [device]},
        }

    def _create_scenario_instance(self, scenario):
        scenario_config = self.get_scenario_config(scenario)
        image_path = scenario_config.get("image_path")
        if not image_path:
            raise unittest.SkipTest(
                "No image_path configured for scenario %r under "
                "source.scenarios in providers.yaml." % scenario.name
            )
        if not os.path.exists(image_path):
            raise unittest.SkipTest(
                "Image for scenario %r does not exist: %s" % (scenario.name, image_path)
            )

        destination_environment = scenario_config.get("destination_environment") or {}
        luks_key = scenario_config.get("luks_key") or destination_environment.get(
            constants.ENCRYPTED_DISKS_PASS
        )
        if scenario.encryption == "luks" and not luks_key:
            raise unittest.SkipTest(
                "No luks_key configured for scenario %r" % scenario.name
            )

        disk_dir = tempfile.mkdtemp(
            prefix="coriolis-osmorph-src-", dir=os.path.dirname(image_path)
        )
        disk_path = os.path.join(disk_dir, "disk.raw")
        osmorphing_utils.qemu_img_convert(image_path, disk_path, image_format="raw")
        loop_dev = osmorphing_utils.setup_loopback(disk_path)

        try:
            self._inject_scenario_ssh_key(scenario, loop_dev, luks_key)
        except Exception:
            osmorphing_utils.teardown_loopback(loop_dev)
            shutil.rmtree(disk_dir, ignore_errors=True)
            raise

        instance_name = "osmorph-src-%s" % uuid.uuid4().hex[:8]
        self._scenario_instances[instance_name] = {
            "loop": loop_dev,
            "disk_dir": disk_dir,
        }

        return instance_name, {
            "instance_block_devices": {instance_name: [loop_dev]},
            "firmware_type": (
                constants.FIRMWARE_TYPE_EFI
                if scenario.firmware == "uefi"
                else constants.FIRMWARE_TYPE_BIOS
            ),
        }

    def _inject_scenario_ssh_key(self, scenario, loop_dev, luks_key):
        pubkey_path = self._connection_info["pkey_path"] + ".pub"
        if not os.path.exists(pubkey_path):
            raise RuntimeError("SSH public key not found at %s" % pubkey_path)

        if scenario.encryption == "luks":
            root_dev = loop_dev + ("p3" if scenario.firmware == "uefi" else "p2")
            osmorphing_utils.wait_for_partition_devices(root_dev)
            with tempfile.NamedTemporaryFile(
                mode="w", suffix=".key", delete=False
            ) as fh:
                key_file = fh.name
                fh.write(luks_key)
            try:
                with osmorphing_utils.luks_open(
                    root_dev, key_file, disable_keyring=True
                ) as mapper_path:
                    osmorphing_utils.inject_ssh_key(mapper_path, pubkey_path)
            finally:
                os.unlink(key_file)
            return

        deadline = time.monotonic() + 10
        partitions = []
        root_dev = None
        while time.monotonic() < deadline:
            partitions = osmorphing_utils.list_partitions(loop_dev)
            root_dev = osmorphing_utils.find_partition_with_top_level_dirs(
                partitions, ["etc"]
            )
            if root_dev is not None:
                break
            time.sleep(0.2)

        if not partitions:
            raise RuntimeError("No partitions found on %s" % loop_dev)
        if root_dev is None:
            raise RuntimeError(
                "Could not find an OS root partition among %s" % partitions
            )
        osmorphing_utils.inject_ssh_key(root_dev, pubkey_path)

    def delete_test_instance(self, instance_name: str):
        self._test_nics.pop(instance_name, None)
        scenario_state = self._scenario_instances.pop(instance_name, None)
        if scenario_state:
            osmorphing_utils.teardown_loopback(scenario_state["loop"])
            shutil.rmtree(scenario_state["disk_dir"], ignore_errors=True)
            return

        device = self._test_devices.pop(instance_name, None)
        if device:
            test_utils.remove_loop_device(device)

    def get_test_instance_device(self, instance_name: str):
        return self._test_devices.get(instance_name)

    def can_exec_test_vm(self):
        return True

    def exec_test_vm(self, instance_name: str, command: str, guest_ssh: dict = None):
        """Run *command* chrooted in the instance's busybox rootfs."""
        result = osmorphing_utils.chroot_exec(
            self._test_devices[instance_name], command
        )
        return ssh_utils.ExecResult(
            result.returncode, result.stdout.decode(), result.stderr.decode()
        )

    def _event_manager(self):
        return events.EventManager(self._event_handler)

    def _make_replicator(self, conn_info, event_mgr, volumes_info, repl_state):
        """Build a Replicator that connects via SSH to *conn_info*.

        *conn_info* must contain ``ip``, ``port``, ``username``, and a ``pkey``, as
        returned by ``TestProviderMixin._create_minion``'s ``ssh_connection_info``.
        An optional ``use_tunnel`` key forces the replicator client to connect through
        an SSH tunnel instead of directly to the replicator's TCP port.
        """
        return replicator_module.Replicator(
            conn_info,
            event_mgr,
            volumes_info,
            repl_state,
            use_tunnel=conn_info.get("use_tunnel", False),
            _allow_loop_devices=True,
        )

    # BaseExportInstanceProvider

    def get_source_environment_schema(self):
        return {
            "type": "object",
            "properties": {
                "instance_block_devices": {"type": "object"},
                "use_tunnel": {"type": "boolean"},
                "firmware_type": {
                    "type": "string",
                    "enum": [
                        constants.FIRMWARE_TYPE_BIOS,
                        constants.FIRMWARE_TYPE_EFI,
                    ],
                },
            },
        }

    # BaseEndpointInstancesProvider

    def get_instances(
        self,
        ctxt,
        connection_info,
        source_environment,
        limit=None,
        last_seen_id=None,
        instance_name_pattern=None,
        refresh=False,
    ):
        # "instance_block_devices" is keyed by instance name.
        instance_block_devices = source_environment.get("instance_block_devices", {})
        names = list(instance_block_devices.keys()) or ["test-instance"]
        return [self._instance_info(name) for name in names]

    def get_instance(self, ctxt, connection_info, source_environment, instance_name):
        return self._instance_info(instance_name)

    # BaseEndpointInventoryExportProvider

    def export_instance_inventory(self, ctxt, connection_info, source_environment):
        instance = self._instance_info("test-instance")
        output = io.StringIO()

        writer = csv.writer(output)
        writer.writerow(
            [
                "VM ID",
                "VM Name",
                "Guest OS",
                "Num CPUs",
                "Memory (MB)",
                "NIC Count",
            ]
        )
        writer.writerow(
            [
                instance["id"],
                instance["name"],
                instance["os_type"],
                instance["num_cpu"],
                instance["memory_mb"],
                len(instance["devices"]["nics"]),
            ]
        )

        return output.getvalue()

    def _instance_info(self, name):
        return {
            "id": name,
            "name": name,
            "instance_name": name,
            "num_cpu": 1,
            "memory_mb": 512,
            "min_memory_mb": 512,
            "max_memory_mb": 512,
            "dynamic_memory_enabled": False,
            "os_type": "linux",
            "nested_virtualization": False,
            "devices": {
                "disks": [],
                "nics": [self._get_test_nic(name)],
                "cdroms": [],
                "serial_ports": [],
                "floppies": [],
                "controllers": [],
            },
        }

    # BaseEndpointSourceOptionsProvider

    def get_source_environment_options(
        self, ctxt, connection_info, env=None, option_names=None
    ):
        return [
            {
                "name": "source_opt",
                "values": ["foo", "lish"],
                "config_default": "foo",
            },
        ]

    # BaseUpdateSourceReplicaProvider

    def check_update_source_environment_params(
        self, ctxt, connection_info, instance_name, volumes_info, old_params, new_params
    ):
        return volumes_info

    def get_os_morphing_tools(self, os_type, osmorphing_info):
        return []

    # BaseReplicaExportProvider

    def get_replica_instance_info(
        self, ctxt, connection_info, source_environment, instance_name
    ):
        """Return minimal export info describing the source block device(s)."""
        block_devices = source_environment.get("instance_block_devices", {})
        block_device_paths = block_devices.get(instance_name, [])

        return {
            "id": instance_name,
            "name": instance_name,
            "instance_name": instance_name,
            "num_cpu": 1,
            "memory_mb": 512,
            "min_memory_mb": 512,
            "max_memory_mb": 512,
            "dynamic_memory_enabled": False,
            "os_type": "linux",
            "nested_virtualization": False,
            "firmware_type": source_environment.get(
                "firmware_type", constants.FIRMWARE_TYPE_BIOS
            ),
            "devices": {
                "disks": [
                    {
                        "id": os.path.basename(path),
                        "format": "raw",
                        "size_bytes": _get_block_device_size(path),
                    }
                    for path in block_device_paths
                ],
                "nics": [self._get_test_nic(instance_name)],
                "cdroms": [],
                "serial_ports": [],
                "floppies": [],
                "controllers": [],
            },
        }

    def deploy_replica_source_resources(
        self, ctxt, connection_info, export_info, source_environment
    ):
        block_devices = source_environment.get("instance_block_devices", {})
        block_device_paths = block_devices.get(export_info["instance_name"], [])

        # Real minions have udev running, so partition device nodes exist for
        # every registered partition. The Docker data-minion has no udev; pass
        # the host partition nodes explicitly so the replicator sees the same
        # block-device topology as it would on a real minion.
        devices = block_device_paths + _get_partition_device_paths(block_device_paths)
        info = self._create_minion(
            "coriolis-replicator",
            connection_info,
            devices=devices,
        )
        container_id = info["container_id"]
        src_conn_info = info["ssh_connection_info"]
        src_conn_info["use_tunnel"] = source_environment.get("use_tunnel", False)

        try:
            replicator = self._make_replicator(
                src_conn_info, self._event_manager(), [], None
            )
            replicator.init_replicator()

            disk_mappings = {
                os.path.basename(path): path for path in block_device_paths
            }
            return {
                "connection_info": src_conn_info,
                "migr_resources": {
                    "container_id": container_id,
                    "disk_mappings": disk_mappings,
                },
            }
        except Exception:
            test_utils.remove_container(container_id)
            raise

    def delete_replica_source_resources(
        self, ctxt, connection_info, source_environment, migr_resources_dict
    ):
        container_id = (migr_resources_dict or {}).get("container_id")
        if container_id:
            test_utils.remove_container(container_id)

    def replicate_disks(
        self,
        ctxt,
        connection_info,
        source_environment,
        instance_name,
        source_resources,
        source_conn_info,
        target_conn_info,
        volumes_info,
        incremental,
    ):
        repl_state = _extract_repl_state(volumes_info) if incremental else None

        disk_mappings = source_resources.get("disk_mappings")
        container_id = None
        hotplugged = []
        if disk_mappings is None:
            # Minion pool case: "source_resources" only carries the pool minion's
            # container_id. the block devices were never attached to the container,
            # so hotplug them now.
            container_id = source_resources["container_id"]
            block_devices = source_environment.get("instance_block_devices", {})
            block_device_paths = block_devices.get(instance_name, [])
            hotplugged = block_device_paths + _get_partition_device_paths(
                block_device_paths
            )
            for path in hotplugged:
                test_utils.hotplug_device_to_container(container_id, path)

            disk_mappings = {
                os.path.basename(path): path for path in block_device_paths
            }

        try:
            replicator = self._make_replicator(
                source_conn_info, self._event_manager(), volumes_info, repl_state
            )
            replicator.init_replicator()
            if incremental:
                # The replicator process is already running, either started by
                # deploy_replica_source_resources() or persisting on a pool minion across
                # executions, and it only loads the state file and computes whole-disk
                # checksums at startup. Without restarting it, the previous replica state
                # would be ignored (resulting in full syncs), and "verify_disk_integrity"
                # would compare against a stale, pre-sync checksum on a pool minion.
                replicator.update_state(repl_state or [], restart=True)
            replicator.wait_for_chunks()

            source_volumes_info = [
                {
                    "disk_id": vol["disk_id"],
                    "disk_path": disk_mappings.get(vol["disk_id"], vol["disk_id"]),
                }
                for vol in volumes_info
                if vol.get(constants.VOLUME_INFO_REPLICATE_DISK_DATA, True)
            ]
            for vol in volumes_info:
                if not vol.get(constants.VOLUME_INFO_REPLICATE_DISK_DATA, True):
                    LOG.debug(
                        "Skipping replication for disk '%s' "
                        "(replicate_disk_data is False; the disk is replicated "
                        "by its owner instance's task).",
                        vol.get("disk_id"),
                    )

            backup_writer = backup_writers.BackupWritersFactory(
                target_conn_info, volumes_info
            ).get_writer()

            replicator.replicate_disks(
                source_volumes_info,
                backup_writer,
                verify_checksum=source_environment.get("verify_disk_integrity", False),
            )
        finally:
            # Like a real source provider would, release the disks it attached
            # for the replication, the minion being reused by other transfers:
            for path in hotplugged:
                test_utils.unplug_device_from_container(container_id, path)

        return volumes_info

    def delete_replica_source_snapshots(
        self, ctxt, connection_info, source_environment, volumes_info
    ):
        # not implemented for loop devices.
        return volumes_info

    def shutdown_instance(
        self, ctxt, connection_info, source_environment, instance_name
    ):
        # Nothing to shut down for a block device.
        pass

    # BaseReplicaExportValidationProvider

    def validate_replica_export_input(
        self, ctxt, connection_info, instance_name, source_environment
    ):
        return {}

    # BaseSourceMinionPoolProvider

    def get_minion_pool_environment_schema(self):
        return self.get_source_environment_schema()

    def get_minion_pool_options(
        self, ctxt, connection_info, env=None, option_names=None
    ):
        return self.get_source_environment_options(
            ctxt, connection_info, env, option_names
        )

    def create_minion(
        self,
        ctxt,
        connection_info,
        environment_options,
        pool_identifier,
        pool_os_type,
        pool_shared_resources,
        new_minion_identifier,
    ):
        # Devices are hotplugged after container creation via mknod / nsenter.
        # We must pre-authorize all block devices through the
        # --device-cgroup-rule option, otherwise any device added will be
        # inaccessible ("operation not permitted" error on open).
        result = self._create_minion(
            "coriolis-pool-minion",
            connection_info,
            device_cgroup_rules=["b *:* rwm"],
        )

        return {
            "connection_info": result["ssh_connection_info"],
            "minion_provider_properties": {
                "container_id": result["container_id"],
            },
        }


# Helpers
def _get_partition_device_paths(block_device_paths):
    """Return partition device nodes for the given whole-disk paths."""
    paths = []
    for path in block_device_paths:
        paths.extend(osmorphing_utils.list_partitions(path))
    return paths


def _get_block_device_size(device):
    """Return the size in bytes of *device* using its sysfs entry."""
    dev_name = os.path.basename(device)

    size_sectors_path = "/sys/block/%s/size" % dev_name
    with open(size_sectors_path) as fh:
        sectors = int(fh.read().strip())

    return sectors * 512


def _extract_repl_state(volumes_info):
    """Collect per-disk replicator state stored in volumes_info entries."""
    state = []
    for vol in volumes_info:
        rs = vol.get("replica_state")
        if rs:
            state.append(rs)

    return state
