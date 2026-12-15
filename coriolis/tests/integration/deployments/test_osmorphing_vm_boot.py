# Copyright 2026 Cloudbase Solutions Srl
# All Rights Reserved.

"""Platform-agnostic OS morphing scenarios for external destination providers.

The test asks the configured source provider for a fixture listed under
``source.scenarios`` in providers.yaml, runs a normal Coriolis transfer and
deployment, and then runs guest commands through the destination provider's
``exec_test_vm``. Guest credentials come from the scenario fixture
configuration; the test does not guess usernames or inject keys.

The in-tree destination test provider only manages loop devices and does not
create a real VM, so these tests skip when it is configured.

LUKS key material is expected to be prepared with the source fixture or image.
This test never adds or removes keyslots.

The matrix is intentionally not a full Cartesian product: for every distro,
each knob value is exercised at least once (BIOS and UEFI, plain and LUKS).
Adding a scenario is one row in ``_SCENARIOS``.
"""

import time
import unittest
from unittest import mock

import ddt

from coriolis import constants, exception
from coriolis.osmorphing import manager as osmorphing_manager
from coriolis.tests.integration import base as integration_base
from coriolis.tests.integration import osmorphing_scenarios

# OS detection uses canonical distribution names; scenario names use the
# lower-case identifiers used in image/fixture keys.
_DISTRO_DETECT_NAMES = {
    "ubuntu": "Ubuntu",
    "debian": "Debian",
    "centos": "CentOS",
    "rocky": "Rocky Linux",
}

# Pairwise coverage per distro: each distro gets a BIOS row and a UEFI row,
# and between them one plain and one LUKS row. Ubuntu additionally keeps the
# existing LUKS+UEFI image covered. Rocky 9 is represented by its LUKS row,
# which is the image the CI matrix builds for it.
_SCENARIOS = [
    osmorphing_scenarios.OsmorphingScenario("ubuntu", "24.04", "bios", "luks"),
    osmorphing_scenarios.OsmorphingScenario("ubuntu", "24.04", "uefi", "luks"),
    osmorphing_scenarios.OsmorphingScenario("ubuntu", "24.04", "bios", "plain"),
    osmorphing_scenarios.OsmorphingScenario("debian", "12", "bios", "luks"),
    osmorphing_scenarios.OsmorphingScenario("debian", "12", "uefi", "plain"),
    osmorphing_scenarios.OsmorphingScenario("centos", "9", "bios", "luks"),
    osmorphing_scenarios.OsmorphingScenario("centos", "9", "uefi", "plain"),
    osmorphing_scenarios.OsmorphingScenario("rocky", "9", "bios", "luks"),
]


@ddt.ddt
class OsMorphingVMBootTest(integration_base.ReplicaIntegrationTestBase):
    """OS-morph a provider-supplied instance and boot the result."""

    _CREATE_TRANSFER_IN_SETUP = False

    @classmethod
    def setUpClass(cls):
        super().setUpClass()
        if cls._harness.uses_core_test_import_provider():
            raise unittest.SkipTest(
                "OS morphing scenario tests require an external destination "
                "provider that creates a real VM; the in-tree test provider "
                "only manages loop devices."
            )

    def _exec(self, instance_name, guest_ssh, command):
        return self._imp_provider.exec_test_vm(
            instance_name, command, guest_ssh=guest_ssh
        )

    def _assert_os_release(self, instance_name, guest_ssh, scenario):
        result = self._exec(instance_name, guest_ssh, "cat /etc/os-release")
        self.assertEqual(0, result.returncode, result.stderr)

        values = {}
        for line in result.stdout.splitlines():
            if "=" in line:
                key, value = line.split("=", 1)
                values[key.strip()] = value.strip().strip('"')

        self.assertEqual(
            scenario.distro,
            values.get("ID"),
            "Unexpected OS ID after morphing: %r" % values.get("ID"),
        )
        self.assertTrue(
            values.get("VERSION_ID", "").startswith(scenario.version),
            "Unexpected OS version after morphing: %r" % values.get("VERSION_ID"),
        )

    def _assert_luks_migration_state(self, instance_name, guest_ssh):
        """Check that the guest was actually OS-morphed.

        An unmorphed source image also satisfies the OS release and package
        checks, so LUKS scenarios need a migration-specific artifact.  The
        firstboot cleanup removes the migration keyfile from crypttab before
        rebuilding the initramfs and rebooting, so wait for either that
        cleanup to finish (the completion marker) or the keyfile to still be
        present (e.g. cleanup aborted because no TPM was available).
        """
        command = (
            "if sudo test -e /var/lib/coriolis/firstboot-complete; then "
            "echo firstboot-complete; "
            "elif sudo grep -qE '^[^#].*/etc/luks/coriolis_.*\\.key' "
            "/etc/crypttab; then echo migration-keyfile; "
            "else echo missing; fi"
        )
        deadline = time.monotonic() + 420
        state = None
        while time.monotonic() < deadline:
            try:
                result = self._exec(instance_name, guest_ssh, command)
            except Exception as ex:
                # The guest may be rebooting after the firstboot cleanup.
                state = "SSH error: %s" % ex
                time.sleep(5)
                continue

            self.assertEqual(0, result.returncode, result.stderr)
            state = result.stdout.strip()
            if state in ("firstboot-complete", "migration-keyfile"):
                return
            time.sleep(5)

        self.fail(
            "Guest LUKS migration state did not settle within 420s "
            "(last state: %r); the deployed disk does not appear to be "
            "OS-morphed or its firstboot cleanup did not complete" % state
        )

    def _detect_guest_pkg_manager(self, instance_name, guest_ssh):
        result = self._exec(
            instance_name,
            guest_ssh,
            "command -v dpkg >/dev/null 2>&1 && echo dpkg || "
            "{ command -v rpm >/dev/null 2>&1 && echo rpm || echo unknown; }",
        )
        return result.stdout.strip()

    def _remote_package_installed(self, instance_name, guest_ssh, pkg_manager, pkg):
        if pkg_manager == "dpkg":
            cmd = "dpkg -s %s" % pkg
        elif pkg_manager == "rpm":
            cmd = "rpm -q %s" % pkg
        else:
            self.fail("Could not detect a package manager in the guest")

        return self._exec(instance_name, guest_ssh, cmd).returncode == 0

    def _get_os_morphing_packages(self, provider, scenario):
        osmorphing_info = {}
        if scenario.encryption == "luks":
            osmorphing_info[constants.ENCRYPTED_DISKS_PASS] = "test"

        detected_os_info = {
            "os_type": "linux",
            "distribution_name": _DISTRO_DETECT_NAMES.get(
                scenario.distro, scenario.distro
            ),
            "release_version": scenario.version,
            "friendly_release_name": scenario.name,
        }
        try:
            tools_cls = osmorphing_manager.get_osmorphing_tools_class_for_provider(
                provider,
                detected_os_info,
                detected_os_info["os_type"],
                osmorphing_info,
            )
        except (NotImplementedError, exception.OSMorphingToolsNotFound):
            return None
        if tools_cls is None:
            return None

        tools = tools_cls(
            None,
            "/",
            "/dev/null",
            None,
            mock.MagicMock(),
            detected_os_info,
            {},
        )
        return tools.get_packages()

    def _assert_packages_state(self, instance_name, guest_ssh, scenario):
        pkg_manager = self._detect_guest_pkg_manager(instance_name, guest_ssh)
        import_packages = self._get_os_morphing_packages(self._imp_provider, scenario)
        if import_packages is None:
            self.fail(
                "Destination provider did not expose OS morphing tools for "
                "scenario %r" % scenario.name
            )

        packages_add, _ = import_packages
        export_packages = self._get_os_morphing_packages(self._exp_provider, scenario)
        packages_remove = []
        if export_packages is not None:
            packages_remove = sorted(set(export_packages[1]) - set(packages_add))

        for pkg in packages_add:
            self.assertTrue(
                self._remote_package_installed(
                    instance_name, guest_ssh, pkg_manager, pkg
                ),
                "Expected package %r not installed after OS morphing" % pkg,
            )
        for pkg in packages_remove:
            self.assertFalse(
                self._remote_package_installed(
                    instance_name, guest_ssh, pkg_manager, pkg
                ),
                "Package %r should have been removed during OS morphing" % pkg,
            )

    def _assert_grub_root_stable(self, instance_name, guest_ssh):
        for cfg in ("/boot/grub/grub.cfg", "/boot/grub2/grub.cfg"):
            result = self._exec(instance_name, guest_ssh, "cat %s 2>/dev/null" % cfg)
            if result.stdout:
                self.assertNotIn(
                    "root=/dev/loop",
                    result.stdout,
                    "%s still references a stale OS-morphing loop device" % cfg,
                )

    def _run_scenario(self, scenario, clone_disks=True):
        scenario_config = self._exp_provider.get_scenario_config(scenario)
        guest_ssh = scenario_config.get("guest_ssh") or {}
        if not guest_ssh.get("username"):
            self.skipTest(
                "Scenario %r must configure guest_ssh.username under "
                "source.scenarios in providers.yaml." % scenario.name
            )
        if not (guest_ssh.get("password") or guest_ssh.get("pkey_path")):
            self.skipTest(
                "Scenario %r must configure guest_ssh.password or "
                "guest_ssh.pkey_path under source.scenarios in "
                "providers.yaml." % scenario.name
            )
        if not self._imp_provider.can_exec_test_vm():
            self.skipTest(
                "Destination provider %s does not support guest command "
                "execution." % type(self._imp_provider).__name__
            )

        instance_name, source_environment = self._exp_provider.get_test_instance(
            scenario=scenario
        )
        self._instance_name = instance_name
        self.addCleanup(self._exp_provider.delete_test_instance, instance_name)

        destination_environment = dict(self._imp_env_options)
        destination_environment.update(
            scenario_config.get("destination_environment") or {}
        )

        transfer = self._create_transfer(
            self._src_endpoint.id,
            self._dst_endpoint.id,
            instances=[instance_name],
            destination_minion_pool_id=self._dst_pool_id,
            origin_minion_pool_id=self._src_pool_id,
            source_environment={
                **source_environment,
                **self._exp_env_options,
            },
            destination_environment=destination_environment,
        )
        self.addCleanup(self._cleanup_provider_dst_devices, transfer.id)

        deployment = self._execute_transfer_and_deployment(
            deployment_kwargs={"clone_disks": clone_disks},
            transfer=transfer,
        )
        deployed_instance = deployment.instances[0]

        self._assert_os_release(deployed_instance, guest_ssh, scenario)
        self._assert_packages_state(deployed_instance, guest_ssh, scenario)
        self._assert_grub_root_stable(deployed_instance, guest_ssh)
        if scenario.encryption == "luks":
            self._assert_luks_migration_state(deployed_instance, guest_ssh)

    @ddt.data(*_SCENARIOS)
    def test_os_morph_and_boot(self, scenario):
        self._run_scenario(scenario)

    def test_os_morph_and_boot_without_disk_cloning(self):
        """Exercise OS morphing on the replica disks, without cloning them."""
        scenario = osmorphing_scenarios.OsmorphingScenario(
            "ubuntu", "24.04", "bios", "luks"
        )
        self._run_scenario(scenario, clone_disks=False)
