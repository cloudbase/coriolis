# Copyright 2026 Cloudbase Solutions Srl
# All Rights Reserved.

"""Shared LUKS OS-morphing support.

The per-distro OS-morphing tools in the providers should not need to
duplicate LUKS package lists, release constraints, or LUKS-specific tool
subclasses.  Core wraps the provider's regular Linux OS-morphing tool
classes with the matching mixin when an encrypted-disk passphrase is
configured.
"""

import functools

from coriolis.osmorphing import centos, debian, rocky, ubuntu

UBUNTU_LUKS_PACKAGES = [
    ("clevis", True),
    ("clevis-luks", True),
    ("clevis-initramfs", True),
    ("clevis-tpm2", True),
]

DEBIAN_LUKS_PACKAGES = [
    ("clevis", True),
    ("clevis-luks", True),
    ("clevis-tpm2", True),
    ("clevis-initramfs", True),
    ("cryptsetup-initramfs", False),
]

RHEL_LUKS_PACKAGES = [
    ("cryptsetup", False),
    ("device-mapper", False),
    ("clevis", True),
    ("clevis-luks", True),
    ("clevis-dracut", True),
    ("tpm2-tools", True),
    ("tpm2-tss", True),
]


class LUKSMorphingMixin:
    """Mixin adding LUKS packages and release checks to OS-morphing tools."""

    _LUKS_PACKAGES = []
    _LUKS_MIN_RELEASE = None

    @classmethod
    def check_os_supported(cls, detected_os_info):
        if not super().check_os_supported(detected_os_info):
            return False

        if cls._LUKS_MIN_RELEASE is None:
            return True

        return cls._version_supported_util(
            detected_os_info["release_version"],
            minimum=cls._LUKS_MIN_RELEASE,
        )

    def get_packages(self):
        packages_add, packages_remove = super().get_packages()
        packages_add = list(packages_add)
        packages_remove = list(packages_remove)

        for package_name, remove_on_export in self._LUKS_PACKAGES:
            if package_name not in packages_add:
                packages_add.append(package_name)
            if remove_on_export and package_name not in packages_remove:
                packages_remove.append(package_name)

        return packages_add, packages_remove


class UbuntuLUKSMorphingMixin(LUKSMorphingMixin):
    _LUKS_PACKAGES = UBUNTU_LUKS_PACKAGES
    _LUKS_MIN_RELEASE = 22.04


class DebianLUKSMorphingMixin(LUKSMorphingMixin):
    _LUKS_PACKAGES = DEBIAN_LUKS_PACKAGES
    _LUKS_MIN_RELEASE = 12


class CentOSLUKSMorphingMixin(LUKSMorphingMixin):
    _LUKS_PACKAGES = RHEL_LUKS_PACKAGES
    _LUKS_MIN_RELEASE = 8


class RockyLinuxLUKSMorphingMixin(LUKSMorphingMixin):
    _LUKS_PACKAGES = RHEL_LUKS_PACKAGES
    _LUKS_MIN_RELEASE = 8


@functools.lru_cache(maxsize=None)
def get_luks_morphing_tools_class(base_tools_cls):
    """Return a LUKS-enabled subclass of ``base_tools_cls``.

    Returns ``None`` for tools classes which do not belong to a distro
    family supported by the core LUKS OS-morphing workflow.  Classes which
    already use a LUKS mixin (for example provider test tools with custom
    package sets) are returned unchanged.
    """
    if not isinstance(base_tools_cls, type):
        return None
    if issubclass(base_tools_cls, LUKSMorphingMixin):
        return base_tools_cls
    if issubclass(base_tools_cls, ubuntu.BaseUbuntuMorphingTools):
        mixin_cls = UbuntuLUKSMorphingMixin
    elif issubclass(base_tools_cls, debian.BaseDebianMorphingTools):
        mixin_cls = DebianLUKSMorphingMixin
    elif issubclass(base_tools_cls, rocky.BaseRockyLinuxMorphingTools):
        mixin_cls = RockyLinuxLUKSMorphingMixin
    elif issubclass(base_tools_cls, centos.BaseCentOSMorphingTools):
        mixin_cls = CentOSLUKSMorphingMixin
    else:
        return None

    return type(
        "LUKS%s" % base_tools_cls.__name__,
        (mixin_cls, base_tools_cls),
        {"__module__": base_tools_cls.__module__},
    )
