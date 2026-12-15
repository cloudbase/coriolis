# Copyright 2026 Cloudbase Solutions Srl
# All Rights Reserved.

from unittest import mock

from coriolis import constants
from coriolis.osmorphing import base, centos, debian, luks, manager, rocky, ubuntu
from coriolis.tests import test_base


class _UbuntuTools(ubuntu.BaseUbuntuMorphingTools):
    _packages = {None: [("cloud-init", True)]}


class _DebianTools(debian.BaseDebianMorphingTools):
    _packages = {None: [("qemu-guest-agent", True)]}


class _CentOSTools(centos.BaseCentOSMorphingTools):
    _packages = {None: [("qemu-guest-agent", True)]}


class _RockyTools(rocky.BaseRockyLinuxMorphingTools):
    _packages = {None: [("qemu-guest-agent", True)]}


class _UnsupportedTools(base.BaseLinuxOSMorphingTools):
    _packages = {None: [("qemu-guest-agent", True)]}

    @classmethod
    def check_os_supported(cls, detected_os_info):
        return True


class LUKSMorphingToolsTestCase(test_base.CoriolisBaseTestCase):
    """Test suite for the core LUKS OS-morphing tools support."""

    def _detected_info(self, distribution_name, release_version):
        return {
            "os_type": constants.OS_TYPE_LINUX,
            "distribution_name": distribution_name,
            "release_version": release_version,
            "friendly_release_name": mock.sentinel.friendly_release_name,
        }

    def _instantiate(self, tools_cls, distribution_name, release_version):
        detected_os_info = self._detected_info(distribution_name, release_version)
        return tools_cls(
            mock.sentinel.conn,
            mock.sentinel.os_root_dir,
            mock.sentinel.os_root_dev,
            mock.sentinel.hypervisor,
            mock.sentinel.event_manager,
            detected_os_info,
            mock.sentinel.osmorphing_parameters,
        )

    def test_get_luks_morphing_tools_class_ubuntu(self):
        tools_cls = luks.get_luks_morphing_tools_class(_UbuntuTools)

        self.assertTrue(issubclass(tools_cls, luks.LUKSMorphingMixin))
        self.assertTrue(issubclass(tools_cls, _UbuntuTools))
        self.assertIs(tools_cls, luks.get_luks_morphing_tools_class(_UbuntuTools))

    def test_get_luks_morphing_tools_class_debian(self):
        tools_cls = luks.get_luks_morphing_tools_class(_DebianTools)

        self.assertTrue(issubclass(tools_cls, luks.DebianLUKSMorphingMixin))
        self.assertTrue(issubclass(tools_cls, _DebianTools))

    def test_get_luks_morphing_tools_class_centos(self):
        tools_cls = luks.get_luks_morphing_tools_class(_CentOSTools)

        self.assertTrue(issubclass(tools_cls, luks.CentOSLUKSMorphingMixin))
        self.assertTrue(issubclass(tools_cls, _CentOSTools))

    def test_get_luks_morphing_tools_class_rocky(self):
        tools_cls = luks.get_luks_morphing_tools_class(_RockyTools)

        self.assertTrue(issubclass(tools_cls, luks.RockyLinuxLUKSMorphingMixin))
        self.assertTrue(issubclass(tools_cls, _RockyTools))

    def test_get_luks_morphing_tools_class_unsupported(self):
        self.assertIsNone(luks.get_luks_morphing_tools_class(_UnsupportedTools))

    def test_get_luks_morphing_tools_class_already_luks(self):
        tools_cls = luks.get_luks_morphing_tools_class(_UbuntuTools)

        self.assertIs(tools_cls, luks.get_luks_morphing_tools_class(tools_cls))

    def test_get_luks_morphing_tools_class_custom_luks_packages(self):
        class CustomLUKSTools(luks.UbuntuLUKSMorphingMixin, _UbuntuTools):
            _LUKS_PACKAGES = [("custom-package", False)]

        self.assertIs(
            CustomLUKSTools,
            luks.get_luks_morphing_tools_class(CustomLUKSTools),
        )
        tools = self._instantiate(CustomLUKSTools, "Ubuntu", "22.04")
        packages_add, packages_remove = tools.get_packages()
        self.assertEqual(["cloud-init", "custom-package"], packages_add)
        self.assertEqual(["cloud-init"], packages_remove)

    def test_get_packages_merges_debian_luks_packages(self):
        tools_cls = luks.get_luks_morphing_tools_class(_DebianTools)
        tools = self._instantiate(tools_cls, "Debian", "12")

        packages_add, packages_remove = tools.get_packages()

        self.assertEqual(
            ["qemu-guest-agent"] + [pkg for pkg, _ in luks.DEBIAN_LUKS_PACKAGES],
            packages_add,
        )
        self.assertEqual(
            ["qemu-guest-agent"]
            + [
                pkg
                for pkg, remove_on_export in luks.DEBIAN_LUKS_PACKAGES
                if remove_on_export
            ],
            packages_remove,
        )

    def test_get_packages_deduplicates_luks_packages(self):
        class DuplicateTools(debian.BaseDebianMorphingTools):
            _packages = {None: [("clevis", True)]}

        tools_cls = luks.get_luks_morphing_tools_class(DuplicateTools)
        tools = self._instantiate(tools_cls, "Debian", "12")

        packages_add, packages_remove = tools.get_packages()

        self.assertEqual(1, packages_add.count("clevis"))
        self.assertEqual(1, packages_remove.count("clevis"))

    def test_check_os_supported_ubuntu(self):
        tools_cls = luks.get_luks_morphing_tools_class(_UbuntuTools)

        self.assertTrue(
            tools_cls.check_os_supported(self._detected_info("Ubuntu", "22.04"))
        )
        self.assertTrue(
            tools_cls.check_os_supported(self._detected_info("Ubuntu", "24.04"))
        )
        self.assertFalse(
            tools_cls.check_os_supported(self._detected_info("Ubuntu", "20.04"))
        )

    def test_check_os_supported_debian(self):
        tools_cls = luks.get_luks_morphing_tools_class(_DebianTools)

        self.assertTrue(
            tools_cls.check_os_supported(self._detected_info("Debian", "12"))
        )
        self.assertFalse(
            tools_cls.check_os_supported(self._detected_info("Debian", "11"))
        )

    def test_check_os_supported_centos(self):
        tools_cls = luks.get_luks_morphing_tools_class(_CentOSTools)

        self.assertTrue(
            tools_cls.check_os_supported(self._detected_info("CentOS", "8"))
        )
        self.assertTrue(
            tools_cls.check_os_supported(self._detected_info("CentOS", "9"))
        )
        self.assertFalse(
            tools_cls.check_os_supported(self._detected_info("CentOS", "7"))
        )

    def test_check_os_supported_rocky(self):
        tools_cls = luks.get_luks_morphing_tools_class(_RockyTools)

        self.assertTrue(
            tools_cls.check_os_supported(self._detected_info("Rocky Linux", "9"))
        )
        self.assertFalse(
            tools_cls.check_os_supported(self._detected_info("Rocky Linux", "7"))
        )


class ManagerLUKSTestCase(test_base.CoriolisBaseTestCase):
    """Test suite for LUKS tool selection in the OS-morphing manager."""

    def setUp(self):
        super().setUp()
        self.provider = mock.MagicMock()
        self.osmorphing_info = {
            constants.ENCRYPTED_DISKS_PASS: "passphrase",
        }
        self.detected_os_info = {
            "os_type": constants.OS_TYPE_LINUX,
            "distribution_name": "Ubuntu",
            "release_version": "22.04",
            "friendly_release_name": "Ubuntu 22.04",
        }

    def test_get_osmorphing_tools_class_for_provider_wraps_luks(self):
        self.provider.get_os_morphing_tools.return_value = [_UbuntuTools]

        result = manager.get_osmorphing_tools_class_for_provider(
            self.provider,
            self.detected_os_info,
            constants.OS_TYPE_LINUX,
            self.osmorphing_info,
        )

        self.assertTrue(issubclass(result, luks.UbuntuLUKSMorphingMixin))
        self.assertTrue(issubclass(result, _UbuntuTools))
        self.assertEqual(luks.get_luks_morphing_tools_class(_UbuntuTools), result)

    def test_get_osmorphing_tools_class_for_provider_skips_unsupported_luks(self):
        self.provider.get_os_morphing_tools.return_value = [_UnsupportedTools]

        result = manager.get_osmorphing_tools_class_for_provider(
            self.provider,
            self.detected_os_info,
            constants.OS_TYPE_LINUX,
            self.osmorphing_info,
        )

        self.assertIsNone(result)

    def test_get_osmorphing_tools_class_for_provider_filters_by_luks_release(self):
        self.provider.get_os_morphing_tools.return_value = [_UbuntuTools]
        self.detected_os_info["release_version"] = "20.04"

        result = manager.get_osmorphing_tools_class_for_provider(
            self.provider,
            self.detected_os_info,
            constants.OS_TYPE_LINUX,
            self.osmorphing_info,
        )

        self.assertIsNone(result)

    def test_get_osmorphing_tools_class_for_provider_non_linux_unchanged(self):
        self.provider.get_os_morphing_tools.return_value = [_UnsupportedTools]
        self.osmorphing_info["os_type"] = constants.OS_TYPE_WINDOWS

        result = manager.get_osmorphing_tools_class_for_provider(
            self.provider,
            self.detected_os_info,
            constants.OS_TYPE_WINDOWS,
            self.osmorphing_info,
        )

        self.assertIs(_UnsupportedTools, result)
