# Copyright 2016 Cloudbase Solutions Srl
# All Rights Reserved.

import os
import re
import shlex
import uuid

from oslo_log import log as logging

from coriolis import constants, exception, utils
from coriolis.osmorphing import base

RED_HAT_DISTRO_IDENTIFIER = "Red Hat Enterprise Linux"
# RHEL 7 os-release NAME includes the "Server" variant. RHEL 8+ does not.
RED_HAT_SERVER_DISTRO_IDENTIFIER = "Red Hat Enterprise Linux Server"

LOG = logging.getLogger(__name__)

# NOTE: some constants duplicated for backwards-compatibility:
RELEASE_RHEL = RED_HAT_DISTRO_IDENTIFIER
RELEASE_CENTOS = "CentOS"
RELEASE_FEDORA = "Fedora"


class BaseRedHatMorphingTools(base.BaseLinuxOSMorphingTools):
    BIOS_GRUB_LOCATION = "/boot/grub2"
    UEFI_GRUB_LOCATION = "/boot/efi/EFI/redhat"
    _IFCFG_NM_CONTROLLED_MIN_VERSION = 8

    @classmethod
    def check_os_supported(cls, detected_os_info):
        if detected_os_info['distribution_name'] not in (
            RED_HAT_DISTRO_IDENTIFIER,
            RED_HAT_SERVER_DISTRO_IDENTIFIER,
        ):
            return False
        return cls._version_supported_util(
            detected_os_info['release_version'], minimum=7
        )

    def __init__(
        self,
        conn,
        os_root_dir,
        os_root_dev,
        hypervisor,
        event_manager,
        detected_os_info,
        osmorphing_parameters,
        operation_timeout=None,
        nics_set_dhcp=True,
    ):
        super(BaseRedHatMorphingTools, self).__init__(
            conn,
            os_root_dir,
            os_root_dev,
            hypervisor,
            event_manager,
            detected_os_info,
            osmorphing_parameters,
            operation_timeout,
            nics_set_dhcp,
        )

    def disable_predictable_nic_names(self):
        self._update_kernel_cmdline_args(args_to_add=["net.ifnames=0", "biosdevname=0"])

    def _update_kernel_cmdline_args(self, args_to_add=None, args_to_remove=None):
        """Updates the kernel command line arguments using 'grubby'.

        On BLS-based releases (RHEL 9+), 'grub2-mkconfig' does not propagate
        kernel arguments into the '/boot/loader/entries' boot entries.
        'grubby --update-kernel=ALL' updates every boot entry and replaces
        the base implementation rather than supplementing it, so it must not
        be paired with a GRUB2 regeneration for the same update.

        """

        args_to_add = self._normalize_kernel_cmdline_args(args_to_add)
        args_to_remove = self._normalize_kernel_cmdline_args(args_to_remove)
        if not args_to_add and not args_to_remove:
            return False

        for option, args in (
            ("--remove-args", args_to_remove),
            ("--args", args_to_add),
        ):
            if not args:
                continue
            self._exec_cmd_chroot(
                "grubby --update-kernel=ALL %s=%s"
                % (option, shlex.quote(" ".join(args)))
            )

        return True

    def get_update_grub2_command(self):
        location = self._get_grub2_cfg_location()
        return "grub2-mkconfig -o %s" % location

    def _get_grub2_cfg_location(self):
        """Get GRUB2 config location for Red Hat-based distros.

        On RHEL 9.4+ and related distros (Rocky, Alma, etc.), the EFI grub.cfg
        is a wrapper that loads from /boot/grub2/grub.cfg. grub2-mkconfig
        refuses to overwrite the wrapper and requires output to
        /boot/grub2/grub.cfg. Prefer the BIOS path when it exists.
        """
        uefi_cfg = os.path.join(self.UEFI_GRUB_LOCATION, "grub.cfg")
        bios_cfg = os.path.join(self.BIOS_GRUB_LOCATION, "grub.cfg")
        # Prefer /boot/grub2/grub.cfg - on RHEL 9.4+ UEFI, the EFI file is a
        # wrapper and grub2-mkconfig must write to /boot/grub2/grub.cfg
        if self._test_path_chroot(bios_cfg):
            return bios_cfg
        if self._test_path_chroot(uefi_cfg):
            return uefi_cfg
        raise Exception(
            "could not determine grub location. boot partition not mounted?"
        )

    def _has_systemd(self):
        try:
            self._exec_cmd_chroot("rpm -q systemd")
            return True
        except Exception:
            return False

    def _set_dhcp_net_config(self, ifcfgs_ethernet):
        for ifcfg_file, iface_cfg in ifcfgs_ethernet:
            if iface_cfg.get("BOOTPROTO") == "none":
                iface_cfg["BOOTPROTO"] = "dhcp"
                iface_cfg["UUID"] = str(uuid.uuid4())

                if 'IPADDR' in iface_cfg:
                    del iface_cfg['IPADDR']
                if 'GATEWAY' in iface_cfg:
                    del iface_cfg['GATEWAY']
                if 'NETMASK' in iface_cfg:
                    del iface_cfg['NETMASK']
                if 'NETWORK' in iface_cfg:
                    del iface_cfg['NETWORK']

                self._write_config_file(ifcfg_file, iface_cfg)

        network_cfg_file = "etc/sysconfig/network"
        network_cfg = self._read_config_file(network_cfg_file, check_exists=True)
        if "GATEWAY" in network_cfg:
            del network_cfg["GATEWAY"]
            self._write_config_file(network_cfg_file, network_cfg)

    def _comment_keys_from_ifcfg_files(
        self, keys, interfaces=None, backup_file_suffix=".bak"
    ):
        """Comments the provided list of keys from all 'ifcfg-*' files.
        Optinally skips ifcfg files for interfaces not listed in 'interfaces'.
        """
        if not interfaces:
            interfaces = []
        scripts_dir = os.path.join(self._os_root_dir, self._NETWORK_SCRIPTS_PATH)
        all_ifcfg_files = utils.list_ssh_dir(self._ssh, scripts_dir)
        regex = "^(ifcfg-[a-z0-9]+)$"

        for ifcfgf in all_ifcfg_files:
            if not re.match(regex, ifcfgf):
                LOG.debug("Skipping ifcfg file with unknown filename '%s'." % ifcfgf)
                continue

            if interfaces and not any([i in ifcfgf for i in interfaces]):
                LOG.debug(
                    "Skipping ifcfg file '%s' as it's not for one of the "
                    "requested interfaces (%s)",
                    ifcfgf,
                    interfaces,
                )
                continue

            fullpath = os.path.join(scripts_dir, ifcfgf)
            for key in keys:
                self._exec_cmd(
                    "sudo sed -i%s -E -e 's/^(%s=.*)$/# \\1/g' %s"
                    % (backup_file_suffix, key, fullpath)
                )
            LOG.debug("Commented all %s references from '%s'" % (keys, fullpath))

    def set_net_config(self, nics_info, dhcp):
        if dhcp:
            nics_info = nics_info or []
            if not nics_info:
                return
            self.disable_predictable_nic_names()
            nmconnection_files = self._get_existing_ethernet_nmconnection_files()
            if nmconnection_files:
                self._write_nmconnection_configs(nics_info, nmconnection_files)
            else:
                self._write_nic_configs(nics_info)
            return

        LOG.info("Setting static IP configuration")
        self._setup_network_preservation(nics_info)

    def get_installed_packages(self):
        cmd = 'rpm -qa --qf "%{NAME}\\n"'
        try:
            self.installed_packages = self._exec_cmd_chroot(cmd).splitlines()
        except exception.CoriolisException:
            LOG.warning("Failed to get installed packages")
            LOG.trace(utils.get_exception_details())
            self.installed_packages = []

    def _yum_install(self, package_names):
        try:
            yum_cmd = 'yum install %s -y %s %s' % (
                " ".join(package_names),
                "--setopt=strict=1",
                "--setopt=skip_missing_names_on_install=0",
            )
            self._exec_cmd_chroot(yum_cmd)
        except exception.CoriolisException as err:
            raise exception.FailedPackageInstallationException(
                package_names=package_names, package_manager='yum', error=str(err)
            ) from err

    def _yum_uninstall(self, package_names):
        try:
            for package_name in package_names:
                # NOTE: 'clean_requirements_on_remove=0' prevents yum/dnf from
                # also removing generic system packages (tar, pciutils, fuse,
                # libxslt, etc.) which it considers unused dependencies of the
                # package being removed, but which must be kept on the migrated
                # VM. This is set through '--setopt' as '--noautoremove' is
                # DNF-only and is rejected by YUM 3 (RHEL 7 and derivatives).
                yum_cmd = (
                    f'yum remove {package_name} -y '
                    '--setopt=clean_requirements_on_remove=0'
                )
                self._exec_cmd_chroot(yum_cmd)
        except exception.CoriolisException as err:
            raise exception.FailedPackageUninstallationException(
                package_names=package_names, package_manager='yum', error=str(err)
            ) from err

    def _yum_clean_all(self):
        try:
            self._exec_cmd_chroot("yum clean all")
        except exception.CoriolisException:
            # On systems with no enabled repos, yum clean fails with
            # "There are no enabled repos". This is non-fatal since
            # there is nothing to clean.
            LOG.warning(
                "yum clean all failed (e.g. no enabled repos), continuing. Error: %s",
                utils.get_exception_details(),
            )
        if self._test_path('var/cache/yum'):
            self._exec_cmd_chroot("rm -rf /var/cache/yum")

    def _get_repos_to_enable(self):
        return []

    def enable_repos(self, repo_names):
        """Enable repositories using subscription-manager for
        Red Hat Enterprise Linux.

        This method should be overridden by subclasses that use different
        repository management tools.
        """
        if not repo_names:
            return

        # RHEL uses subscription-manager for all versions
        for repo in repo_names:
            cmd = 'subscription-manager repos --enable=%s' % repo
            try:
                self._exec_cmd_chroot(cmd)
                LOG.info("Enabled repository '%s' using subscription-manager", repo)
            except exception.CoriolisException:
                LOG.warning(
                    f"Failed to enable repository {repo}. "
                    f"Error was: {utils.get_exception_details()}"
                )

    def pre_packages_install(self, package_names):
        super(BaseRedHatMorphingTools, self).pre_packages_install(package_names)
        self._yum_clean_all()
        if 'grubby' not in self.installed_packages:
            self._yum_install(['grubby'])
        else:
            LOG.debug("Skipping package 'grubby' as it's already installed")

    def _install_uefi_fallback_bootloader(self):
        """Install the removable UEFI bootloader on the ESP.

        A migrated disk may be booted by a hypervisor without the original
        UEFI NVRAM boot entry (e.g. CloudStack creates a new VM for the
        final disk). In that case the firmware only finds the disk through
        ``EFI/BOOT/BOOTX64.EFI``, so make sure the fallback is present.
        """
        try:
            self._exec_cmd_chroot("mountpoint -q /boot/efi")
        except exception.CoriolisException:
            LOG.warning(
                "No EFI System Partition mounted at /boot/efi; skipping "
                "removable UEFI bootloader installation."
            )
            return

        arch = self._exec_cmd_chroot("uname -m").splitlines()[0]
        target_arch = {"x86_64": "x86_64", "aarch64": "aa64"}.get(arch)
        if not target_arch:
            LOG.warning(
                "Can't create a removable UEFI bootloader for unsupported "
                "architecture: %s",
                arch,
            )
            return

        modules_dir = "/usr/lib/grub/%s-efi" % target_arch
        if not self._test_path_chroot(modules_dir):
            package = {
                "x86_64": "grub2-efi-x64-modules",
                "aarch64": "grub2-efi-aa64-modules",
            }.get(arch)
            if package:
                LOG.info("Installing %s to provide the GRUB EFI modules", package)
                self._yum_install([package])

        self._exec_cmd_chroot(
            "grub2-install --removable --force --target=%s-efi "
            "--efi-directory=/boot/efi" % target_arch
        )

    def post_packages_install(self, package_names):
        self._configure_cloud_init()
        self._run_dracut()
        if (
            self._osmorphing_parameters.get("firmware_type")
            == constants.FIRMWARE_TYPE_EFI
        ):
            self._install_uefi_fallback_bootloader()
        self._set_selinux_autorelabel()
        super(BaseRedHatMorphingTools, self).post_packages_install(package_names)

    def install_packages(self, package_names):
        repos_to_enable = self._get_repos_to_enable()
        self.enable_repos(repos_to_enable)
        self._yum_install(package_names)

    def uninstall_packages(self, package_names):
        self._yum_uninstall(package_names)

    def _run_dracut(self):
        self._exec_cmd_chroot("dracut --regenerate-all -f")

    def _set_network_nozeroconf_config(self):
        network_cfg_file = "etc/sysconfig/network"
        network_cfg = self._read_config_file(network_cfg_file, check_exists=True)
        network_cfg["NOZEROCONF"] = "yes"
        self._write_config_file(network_cfg_file, network_cfg)

    def _write_config_file(self, chroot_path, config_data):
        content = self._get_config_file_content(config_data)
        self._write_file_sudo(chroot_path, content)

    def _get_config_file_content(self, config):
        return "%s\n" % "\n".join(['%s="%s"' % (k, v) for k, v in config.items()])
