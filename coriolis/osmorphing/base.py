# Copyright 2016 Cloudbase Solutions Srl
# All Rights Reserved.

import abc
import itertools
import os
import re
import shlex
import uuid
from typing import Any

import yaml
from oslo_log import log as logging
from packaging.version import InvalidVersion, Version

from coriolis import exception, utils
from coriolis.osmorphing.netpreserver import factory

GRUB2_SERIAL = "serial --word=8 --stop=1 --speed=%d --parity=%s --unit=0"
GRUB2_CMDLINE_OPTIONS = ["GRUB_CMDLINE_LINUX", "GRUB_CMDLINE_LINUX_DEFAULT"]
LOG = logging.getLogger(__name__)

IFCFG_TEMPLATE = """
TYPE=Ethernet
BOOTPROTO=dhcp
DEFROUTE=yes
IPV4_FAILURE_FATAL=no
IPV6INIT=yes
IPV6_AUTOCONF=yes
IPV6_DEFROUTE=yes
IPV6_FAILURE_FATAL=no
NAME=%(device_name)s
DEVICE=%(device_name)s
ONBOOT=yes
NM_CONTROLLED=%(nm_controlled)s
"""

NMCONNECTION_TEMPLATE = """[connection]
id=%(device_name)s
uuid=%(connection_uuid)s
type=ethernet
interface-name=%(device_name)s
autoconnect=true

[ethernet]

[ipv4]
method=auto
may-fail=false

[ipv6]
method=auto
addr-gen-mode=default
"""


# Required OS release fields which are expected from the OSDetect tools.
# 'schemas.CORIOLIS_DETECTED_OS_MORPHING_INFO_SCHEMA' schema:
REQUIRED_DETECTED_OS_FIELDS = [
    "os_type",
    "distribution_name",
    "release_version",
    "friendly_release_name",
]
DEFAULT_CLOUD_USER = "cloud-user"
CLOUD_INIT_SERVICE_UNIT_NAME = "cloud-init"
CLOUD_INIT_SERVICE_UNIT_NAME_FALLBACK = "cloud-init-main"
# cloud-init stage units hooked into 'cloud-init.target' through their
# '[Install] WantedBy=cloud-init.target'. The network stage is not listed:
# 'cloud-config.target' pulls it in ('cloud-init.service', renamed to
# 'cloud-init-network.service' in newer cloud-init), and some packages (e.g.
# openSUSE 16) ship 'cloud-init.service' with an empty '[Install]' section,
# so it cannot be enabled. 'cloud-init-main.service' (single-process
# cloud-init) is handled by the CLOUD_INIT_SERVICE_UNIT_NAME_FALLBACK path.
CLOUD_INIT_TARGET_UNIT_PATHS = (
    "usr/lib/systemd/system/cloud-init.target",
    "lib/systemd/system/cloud-init.target",
)
CLOUD_INIT_TARGET_STAGE_UNIT_NAMES = (
    "cloud-init-local",
    "cloud-config",
    "cloud-final",
)

FIRST_BOOT_SCRIPT_RUNNER = """#!/bin/bash

first_error=0

function run_scripts {
    script_dir=$1

    for f in "$script_dir"/*.sh; do
        if [ -x "$f" ]; then
            echo "Invoking script: $f"
            "$f"
            rc=$?
            echo "Exit code: $rc"

            if [ $rc -ne 0 ] && [ $first_error -eq 0 ]; then
                first_error=$rc
            fi
        else
            echo "Ignoring script, not executable: $f"
        fi
    done
}

# Run Coriolis provided scripts.
run_scripts /usr/lib/coriolis/firstboot/service

# Run user provided scripts.
run_scripts /usr/lib/coriolis/firstboot/user

if [ $first_error -eq 0 ]; then
    echo "All the scripts completed successfully."
    echo "Creating /var/lib/coriolis/firstboot-complete"
    mkdir -p /var/lib/coriolis
    touch /var/lib/coriolis/firstboot-complete
else
    echo "One of the scripts failed."
    echo "Won't create /var/lib/coriolis/firstboot-complete"
fi

exit $first_error
"""

FIRST_BOOT_SCRIPT_RUNNER_PATH = "/usr/lib/coriolis/firstboot/run-firstboot.sh"
FIRST_BOOT_SYSTEMD_UNIT = """
[Unit]
Description=Coriolis replica first-boot scripts.
After=network-online.target
Wants=network-online.target
ConditionPathExists=!/var/lib/coriolis/firstboot-complete

[Service]
Type=oneshot
ExecStart=/usr/lib/coriolis/firstboot/run-firstboot.sh
RemainAfterExit=yes
StandardOutput=journal+console
StandardError=journal+console

[Install]
WantedBy=multi-user.target
"""

FIRST_BOOT_SYSTEMD_UNIT_NAME = "coriolis-firstboot.service"
FIRST_BOOT_SYSTEMD_UNIT_PATH = f"/etc/systemd/system/{FIRST_BOOT_SYSTEMD_UNIT_NAME}"


class BaseOSMorphingTools(metaclass=abc.ABCMeta):
    def __init__(
        self,
        conn,
        os_root_dir: str,
        os_root_device: str,
        hypervisor,
        event_manager,
        detected_os_info: dict[str, str],
        osmorphing_parameters: dict[Any, Any],
        operation_timeout,
        nics_set_dhcp: bool = True,
    ):

        self.check_detected_os_info_parameters(detected_os_info)

        self._conn = conn
        self._os_root_dir = os_root_dir
        self._os_root_device = os_root_device
        self._distro = detected_os_info['distribution_name']
        self._version = detected_os_info['release_version']
        self._hypervisor = hypervisor
        self._event_manager = event_manager
        self._detected_os_info = detected_os_info
        self._environment: dict[str, str] = {}
        self._osmorphing_parameters = osmorphing_parameters
        self._nics_set_dhcp = nics_set_dhcp
        self._osmorphing_operation_timeout = operation_timeout

    @classmethod
    @abc.abstractmethod
    def get_required_detected_os_info_fields(cls):
        raise NotImplementedError("Required OS params not defined.")

    @classmethod
    def check_detected_os_info_parameters(
        cls, detected_os_info: dict[str, str]
    ) -> bool:
        required_fields = cls.get_required_detected_os_info_fields()
        missing_os_info_fields = [
            field for field in required_fields if field not in detected_os_info
        ]
        if missing_os_info_fields:
            raise exception.InvalidDetectedOSParams(
                "There are parameters (%s) which are required by %s but "
                "are missing from the detected OS info: %s"
                % (missing_os_info_fields, cls.__name__, detected_os_info)
            )

        extra_os_info_fields = [
            field for field in detected_os_info if field not in required_fields
        ]
        if extra_os_info_fields:
            raise exception.InvalidDetectedOSParams(
                "There were detected OS info parameters (%s) which were not "
                "expected by %s: %s"
                % (extra_os_info_fields, cls.__name__, detected_os_info)
            )
        return True

    @classmethod
    @abc.abstractmethod
    def check_os_supported(cls, detected_os_info):
        raise NotImplementedError(
            "OS compatibility check not implemented for tools class %s" % (cls.__name__)
        )

    @abc.abstractmethod
    def get_installed_packages(self) -> None:
        pass

    @abc.abstractmethod
    def set_net_config(self, nics_info: list | None, dhcp: bool) -> None:
        pass

    @abc.abstractmethod
    def get_packages(self) -> tuple[list, list]:
        return [], []

    @abc.abstractmethod
    def run_user_script(self, user_script: str) -> None:
        pass

    @abc.abstractmethod
    def register_firstboot_script(
        self,
        script: str,
        index: int = 0,
        user_provided: bool = True,
        script_filename: str | None = None,
    ) -> None:
        """Register a script to be executed during the first replica boot.

        :param script: the script content
        :param index: script execution index (0-99), used as a script filename
                      prefix. The scripts will be executed in alphabetic order,
                      the Coriolis scripts first and then user provided scripts
                      afterwards.
        :param user_provider: whether this is a Coriolis internal script
                              (executed first) or user provided script.
        :param script_filename: optional script filename. The index parameter
                                will be ignored when explicitly specifying
                                the filename. Coriolis internal scripts should
                                specify a filename to facilitate debugging.
        """
        pass

    @abc.abstractmethod
    def pre_packages_install(self, package_names: list[str]) -> None:
        pass

    @abc.abstractmethod
    def install_packages(self, package_names: list[str]) -> None:
        pass

    @abc.abstractmethod
    def post_packages_install(self, package_names: list[str]) -> None:
        pass

    @abc.abstractmethod
    def pre_packages_uninstall(self, package_names):
        pass

    @abc.abstractmethod
    def uninstall_packages(self, package_names):
        pass

    @abc.abstractmethod
    def post_packages_uninstall(self, package_names):
        pass

    def set_environment(self, environment: dict[str, str]) -> None:
        """Merges the given environment into the tools' own environment.

        The variables declared by the tools' constructor (such as
        DEBIAN_FRONTEND for the Debian-based tools) are preserved, unless
        the given environment explicitly overrides them.

        The variables are copied over instead of the mapping being stored
        as-is, as the environment provided by the OSMount tools is shared
        between the OSDetect and the OSMorphing tools of both the export
        and the import providers.
        """
        self._environment.update(environment or {})


class BaseLinuxOSMorphingTools(BaseOSMorphingTools):
    _packages: dict = {}
    _NETWORK_SCRIPTS_PATH = "etc/sysconfig/network-scripts"
    _NM_CONNECTIONS_PATH = "etc/NetworkManager/system-connections"
    # ifcfg profile template written for DHCP NICs. Subclasses may override it
    # when the target uses a different ifcfg format (e.g. wicked-based SUSE).
    _IFCFG_TEMPLATE = IFCFG_TEMPLATE
    # Minimum OS major version at which ifcfg profiles should be marked as
    # NetworkManager-controlled (NM_CONTROLLED=yes).
    _IFCFG_NM_CONTROLLED_MIN_VERSION: int | None = None

    def __init__(
        self,
        conn,
        os_root_dir: str,
        os_root_dev: str,
        hypervisor,
        event_manager,
        detected_os_info: dict[str, str],
        osmorphing_parameters: dict[Any, Any],
        operation_timeout=None,
        nics_set_dhcp: bool = True,
    ):
        super(BaseLinuxOSMorphingTools, self).__init__(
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
        self._ssh = conn
        self._grub2_update_scheduled = False

    @property
    def datasource_list(self):
        return []

    @classmethod
    def get_required_detected_os_info_fields(cls) -> list[str]:
        return REQUIRED_DETECTED_OS_FIELDS

    @classmethod
    def _version_supported_util(
        cls, version: str, minimum: float, maximum=None
    ) -> bool:
        """Parses version strings which are prefixed with a floating point and
        checks whether the value is between the provided minimum and maximum
        (excluding the maximum).
        If a check for specific version is desired, the provided minimum and
        maximum values should be set to equal.
        Ex: "18.04LTS" => 18.04
        """
        if not version:
            return False

        if type(version) is not str:
            raise ValueError(
                "Non-string version provided: %s (type %s)" % (version, type(version))
            )

        float_regex = "([0-9]+(\\.[0-9]+)?)"
        match = re.match(float_regex, version)
        if not match:
            LOG.warn("Version string '%s' does not contain a float", version)
            return False

        version_float = None
        try:
            version_float = float(match.groups()[0])
        except ValueError:
            LOG.warn("Failed to parse float OS release '%s'", match.groups()[0])
            return False
        LOG.debug(
            "Extracted float version from string '%s' is: %s", version, version_float
        )

        if version_float < minimum:
            LOG.debug(
                "Version '%s' smaller than the minimum of '%s' for release: %s",
                version_float,
                minimum,
                version,
            )
            return False

        if maximum:
            if maximum == minimum and version_float == minimum:
                LOG.debug(
                    "Version '%s' coincides exactly with the required "
                    "minimum/maximum version: %s",
                    version_float,
                    minimum,
                )
                return True
            if version_float >= maximum:
                LOG.debug(
                    "Version '%s' is larger or equal to the maximum of '%s' "
                    "for release: %s",
                    version_float,
                    maximum,
                    version,
                )
                return False

        return True

    @classmethod
    def _parse_version_util(cls, version: str) -> Version:
        if not version:
            raise ValueError(f"Empty or missing version: {version!r}")

        try:
            return Version(str(version))
        except InvalidVersion as exc:
            raise ValueError(
                f"Could not parse version from release string: {version!r}"
            ) from exc

    def get_packages(self) -> tuple[list, list]:
        k_add = [h for h in self._packages.keys() if h is None or h == self._hypervisor]

        add = [
            p[0]
            for p in itertools.chain.from_iterable(
                [pkgs for k, pkgs in self._packages.items() if k in k_add]
            )
        ]

        # If the second value in the tuple is True, the package must
        # be uninstalled on export
        remove = [
            p[0]
            for p in itertools.chain.from_iterable(
                [pkgs for k, pkgs in self._packages.items()]
            )
            if p[1]
        ]

        return add, remove

    def run_user_script(self, user_script: str) -> None:
        if len(user_script) == 0:
            return

        script_path = "/tmp/coriolis_user_script"
        try:
            utils.write_ssh_file(self._conn, script_path, user_script)
        except Exception as err:
            raise exception.CoriolisException(
                "Failed to copy user script to target system."
            ) from err

        try:
            utils.exec_ssh_cmd(
                self._conn, "sudo chmod +x %s" % script_path, get_pty=False
            )

            utils.exec_ssh_cmd(
                self._conn,
                'sudo "%s" "%s"' % (script_path, self._os_root_dir),
                get_pty=False,
            )
        except Exception as err:
            raise exception.CoriolisException("Failed to run user script.") from err

    def pre_packages_install(self, package_names: list[str]) -> None:
        self._copy_resolv_conf()

    def post_packages_install(self, package_names: list[str]) -> None:
        self._run_scheduled_grub2_update()
        self._restore_resolv_conf()

    def pre_packages_uninstall(self, package_names):
        self._copy_resolv_conf()

    def post_packages_uninstall(self, package_names):
        self._restore_resolv_conf()

    def get_update_grub2_command(self):
        raise NotImplementedError()

    def _test_path(self, chroot_path: str) -> bool:
        chroot_path = chroot_path.lstrip('/')
        path = os.path.join(self._os_root_dir, chroot_path)
        return utils.test_ssh_path(self._ssh, path)

    def _read_file(self, chroot_path):
        chroot_path = chroot_path.lstrip('/')
        path = os.path.join(self._os_root_dir, chroot_path)
        return utils.read_ssh_file(self._ssh, path)

    def _write_file(self, chroot_path: str, content: str) -> None:
        chroot_path = chroot_path.lstrip('/')
        path = os.path.join(self._os_root_dir, chroot_path)
        utils.write_ssh_file(self._ssh, path, content)

    def _list_dir(self, chroot_path):
        chroot_path = chroot_path.lstrip('/')
        path = os.path.join(self._os_root_dir, chroot_path)
        return utils.list_ssh_dir(self._ssh, path)

    def _exec_cmd(self, cmd: str, timeout=None) -> str:
        if not timeout:
            timeout = self._osmorphing_operation_timeout
        try:
            return utils.exec_ssh_cmd(
                self._ssh,
                cmd,
                environment=self._environment,
                get_pty=False,
                timeout=timeout,
            )
        except exception.MinionMachineCommandTimeout as ex:
            raise exception.OSMorphingSSHOperationTimeout(
                cmd=cmd, timeout=timeout
            ) from ex

    def _exec_cmd_chroot(self, cmd: str, timeout=None) -> str:
        if not timeout:
            timeout = self._osmorphing_operation_timeout
        try:
            return utils.exec_ssh_cmd_chroot(
                self._ssh,
                self._os_root_dir,
                cmd,
                environment=self._environment,
                get_pty=False,
                timeout=timeout,
            )
        except exception.MinionMachineCommandTimeout as ex:
            raise exception.OSMorphingSSHOperationTimeout(
                cmd=cmd, timeout=timeout
            ) from ex

    def _check_user_exists(self, username):
        try:
            self._exec_cmd_chroot("id -u %s" % username)
            return True
        except Exception:
            return False

    def _write_file_sudo(self, chroot_path: str, content: str) -> None:
        # NOTE: writes the file to a temp location due to permission issues
        tmp_file = 'tmp/%s' % str(uuid.uuid4())
        self._write_file(tmp_file, content)
        self._exec_cmd_chroot("cp /%s /%s" % (tmp_file, chroot_path))
        self._exec_cmd_chroot("rm /%s" % tmp_file)
        utils.exec_ssh_cmd(self._ssh, "sudo sync", self._environment, get_pty=False)

    def _enable_systemd_service(self, service_name):
        self._exec_cmd_chroot("systemctl enable %s.service" % service_name)

    def _disable_systemd_service(self, service_name):
        self._exec_cmd_chroot("systemctl disable %s.service" % service_name)

    def _disable_upstart_service(self, service_name):
        self._exec_cmd_chroot("echo manual | tee /etc/init/%s.override" % service_name)

    def _get_os_release(self):
        return self._read_config_file("etc/os-release", check_exists=True)

    def _read_config_file(self, chroot_path, check_exists=False):
        chroot_path = chroot_path.lstrip('/')
        full_path = os.path.join(self._os_root_dir, chroot_path)
        return utils.read_ssh_ini_config_file(
            self._ssh, full_path, check_exists=check_exists
        )

    def _read_config_file_sudo(self, chroot_path, check_exists=False):
        if self._test_path_chroot(chroot_path) is False:
            if check_exists:
                raise IOError("could not find %s" % chroot_path)
            return {}
        content = self._read_file_sudo(chroot_path)
        config = utils.parse_ini_config(content)
        return config

    def _get_net_config_files(self, network_scripts_path):
        dir_content = self._list_dir(network_scripts_path)
        return [
            os.path.join(network_scripts_path, f)
            for f in dir_content
            if re.match("^ifcfg-(.*)", f)
        ]

    def _get_ifcfgs_by_type(self, ifcfg_type, network_scripts_path):
        ifcfgs = []
        for ifcfg_file in self._get_net_config_files(network_scripts_path):
            ifcfg = self._read_config_file_sudo(ifcfg_file)
            detected_type = ifcfg.get('TYPE')
            if not detected_type:
                detected_type = "Ethernet"
                ifcfg["TYPE"] = detected_type
            if detected_type.lower() == ifcfg_type.lower():
                ifcfgs.append((ifcfg_file, ifcfg))
        return ifcfgs

    def _get_nmconnection_files(self, network_scripts_path):
        dir_content = self._list_dir(network_scripts_path)
        return [
            os.path.join(network_scripts_path, f)
            for f in dir_content
            if re.match(r"^(.*\.nmconnection)$", f)
        ]

    def _get_keyfiles_by_type(self, nmconnection_type, network_scripts_path):
        keyfiles = []
        for file in self._get_nmconnection_files(network_scripts_path):
            keyfile = self._read_config_file_sudo(file)
            if keyfile.get("type") == nmconnection_type:
                keyfiles.append((file, keyfile))
        return keyfiles

    def _get_existing_ethernet_nmconnection_files(self):
        if not self._test_path(self._NM_CONNECTIONS_PATH):
            return []
        return [
            cfg_path
            for cfg_path, _ in self._get_keyfiles_by_type(
                "ethernet", self._NM_CONNECTIONS_PATH
            )
        ]

    def _get_ifcfg_nm_controlled(self):
        min_version = self._IFCFG_NM_CONTROLLED_MIN_VERSION
        if min_version is not None and self._version_supported_util(
            self._version, minimum=min_version
        ):
            return "yes"
        return "no"

    def _backup_nmconnection_files(
        self, nmconnection_files=None, backup_file_suffix=".bak"
    ):
        if nmconnection_files is None:
            nmconnection_files = self._get_existing_ethernet_nmconnection_files()
        for cfg_path in nmconnection_files:
            self._exec_cmd_chroot(
                'mv "%s" "%s%s"' % (cfg_path, cfg_path, backup_file_suffix)
            )
            LOG.debug("Backed up nmconnection profile '%s'", cfg_path)

    def _backup_ethernet_ifcfg_configs(self, backup_file_suffix=".bak"):
        if not self._test_path(self._NETWORK_SCRIPTS_PATH):
            return
        for cfg_path, _ in self._get_ifcfgs_by_type(
            "Ethernet", self._NETWORK_SCRIPTS_PATH
        ):
            if os.path.basename(cfg_path) == "ifcfg-lo":
                continue
            self._exec_cmd_chroot(
                'mv "%s" "%s%s"' % (cfg_path, cfg_path, backup_file_suffix)
            )
            LOG.debug("Backed up ifcfg profile '%s'", cfg_path)

    def _write_nic_configs(self, nics_info):
        self._backup_ethernet_ifcfg_configs()
        for idx, _ in enumerate(nics_info or []):
            dev_name = "eth%d" % idx
            cfg_path = "%s/ifcfg-%s" % (self._NETWORK_SCRIPTS_PATH, dev_name)
            self._write_file_sudo(
                cfg_path,
                self._IFCFG_TEMPLATE
                % {
                    "device_name": dev_name,
                    "nm_controlled": self._get_ifcfg_nm_controlled(),
                },
            )

    def _write_nmconnection_configs(self, nics_info, nmconnection_files=None):
        nics_info = nics_info or []
        if not nics_info:
            return

        # Systems may have both nmconnection keyfiles and legacy ifcfg
        # profiles; back up Ethernet profiles from both so stale source configs
        # cannot override the freshly written DHCP profiles.
        self._backup_nmconnection_files(nmconnection_files)
        self._backup_ethernet_ifcfg_configs()

        for idx, _ in enumerate(nics_info):
            dev_name = "eth%d" % idx
            cfg_path = "%s/%s.nmconnection" % (self._NM_CONNECTIONS_PATH, dev_name)
            self._write_file_sudo(
                cfg_path,
                NMCONNECTION_TEMPLATE
                % {
                    "device_name": dev_name,
                    "connection_uuid": str(uuid.uuid4()),
                },
            )
            self._exec_cmd_chroot("chmod 600 /%s" % cfg_path)

    def _copy_resolv_conf(self) -> None:
        resolv_conf = "etc/resolv.conf"
        resolv_conf_path = os.path.join(self._os_root_dir, resolv_conf)
        resolv_conf_path_old = "%s.old" % resolv_conf_path

        if self._test_path(resolv_conf):
            self._exec_cmd(
                "sudo mv -f %s %s" % (resolv_conf_path, resolv_conf_path_old)
            )
        self._exec_cmd(
            'sudo cp -L --remove-destination /etc/resolv.conf %s' % resolv_conf_path
        )

    def _restore_resolv_conf(self) -> None:
        resolv_conf = "etc/resolv.conf"
        resolv_conf_old = "%s.old" % resolv_conf
        resolv_conf_path = os.path.join(self._os_root_dir, resolv_conf)
        resolv_conf_path_old = "%s.old" % resolv_conf_path

        if self._test_path(resolv_conf_old):
            self._exec_cmd(
                "sudo mv -f %s %s" % (resolv_conf_path_old, resolv_conf_path)
            )

    def _replace_fstab_entries_device_prefix(
        self, current_prefix="/dev/sd", new_prefix="/dev/sd"
    ):
        fstab_chroot_path = "etc/fstab"
        fstab_contents = self._read_file(fstab_chroot_path).decode()
        LOG.debug("Contents of /%s: %s", fstab_chroot_path, fstab_contents)
        fstab_contents_lines = fstab_contents.splitlines()

        found = False
        regex = "^(%s)" % current_prefix
        for i, line in enumerate(fstab_contents_lines):
            if re.match(regex, line):
                found = True
                LOG.debug(
                    "Found FSTAB line starting with '%s': %s" % (current_prefix, line)
                )
                fstab_contents_lines[i] = re.sub(regex, new_prefix, line)

        if found:
            self._event_manager.progress_update(
                "Replacing all /etc/fstab entries prefixed with "
                "'%s' to '%s'" % (current_prefix, new_prefix)
            )
            self._exec_cmd_chroot(
                "mv -f /%s /%s.bak" % (fstab_chroot_path, fstab_chroot_path)
            )
            self._write_file(fstab_chroot_path, "\n".join(fstab_contents_lines))

    def _set_selinux_autorelabel(self) -> None:
        LOG.debug("setting autorelabel on /")
        try:
            self._exec_cmd_chroot("touch /.autorelabel")
        except Exception as err:
            LOG.warning("Failed to set autorelabel: %r" % err)

    def _write_cloud_init_mods_config(self, cloud_cfg):
        cloud_cfgs_dir = "/etc/cloud/cloud.cfg.d"
        cloud_config_path = f"{cloud_cfgs_dir}/99_coriolis.cfg"
        if not self._test_path(cloud_cfgs_dir):
            self._exec_cmd_chroot("mkdir -p %s" % cloud_cfgs_dir)
        self._event_manager.progress_update("Customizing cloud-init configuration")
        new_cloud_cfg = yaml.dump(cloud_cfg, Dumper=yaml.SafeDumper)
        self._write_file_sudo(cloud_config_path, new_cloud_cfg)

    def _disable_installer_cloud_config(self):
        installer_config_path = "/etc/cloud/cloud.cfg.d/99-installer.cfg"
        if self._test_path(installer_config_path):
            self._event_manager.progress_update(
                "Disabling installer-generated cloud-config"
            )
            self._exec_cmd_chroot(
                f"mv {installer_config_path} {installer_config_path}.bak"
            )

    def _ensure_cloud_init_not_disabled(self):
        disabler_file = "/etc/cloud/cloud-init.disabled"
        system_conf_disabler = "/etc/systemd/system.conf"
        grub_conf_disabler = "/etc/default/grub"
        if self._test_path(disabler_file):
            self._exec_cmd_chroot(f"rm {disabler_file}")
        if self._test_path(system_conf_disabler):
            self._exec_cmd_chroot(
                "sed -i '/cloud-init=disabled/d' %s" % system_conf_disabler
            )
        if self._test_path(grub_conf_disabler):
            contents = self._read_file_sudo(grub_conf_disabler)
            if "cloud-init=disabled" in contents:
                self._update_kernel_cmdline_args(args_to_remove=["cloud-init=disabled"])

    def _reset_cloud_init_run(self):
        self._exec_cmd_chroot("cloud-init clean --logs")

    def _get_cloud_init_modules(self):
        cloud_cfg_path = 'etc/cloud/cloud.cfg'
        if not self._test_path(cloud_cfg_path):
            return
        cloud_cfg_content = self._read_file_sudo(cloud_cfg_path)
        cloud_cfg = yaml.load(cloud_cfg_content, Loader=yaml.SafeLoader)
        modules = cloud_cfg.get('cloud_init_modules', [])

        return modules

    def _get_default_cloud_user(self):
        cloud_cfg_path = 'etc/cloud/cloud.cfg'
        if not self._test_path(cloud_cfg_path):
            return DEFAULT_CLOUD_USER
        cloud_cfg_content = self._read_file_sudo(cloud_cfg_path)
        cloud_cfg = yaml.load(cloud_cfg_content, Loader=yaml.SafeLoader)
        return (
            cloud_cfg.get('system_info', {})
            .get('default_user', {})
            .get('name', DEFAULT_CLOUD_USER)
        )

    def _create_cloudinit_user(self):
        cloud_user = self._get_default_cloud_user()
        if not self._check_user_exists(cloud_user):
            self._exec_cmd_chroot("useradd %s" % cloud_user)

    def _has_systemd_chroot(self):
        return self._test_path("/lib/systemd/system")

    def _configure_cloud_init(self) -> None:
        cloud_cfg_mods = {}
        if "cloud-init" not in self.get_packages()[0]:
            return

        self._disable_installer_cloud_config()
        self._ensure_cloud_init_not_disabled()
        self._reset_cloud_init_run()

        if self._osmorphing_parameters.get('retain_user_credentials', False):
            cloud_cfg_user_retention = {
                'disable_root': False,
                'ssh_pwauth': True,
                'users': [],
            }
            cloud_cfg_mods.update(cloud_cfg_user_retention)
        else:
            self._create_cloudinit_user()

        if not self._nics_set_dhcp:
            disabled_network_config = {"network": {"config": "disabled"}}
            cloud_cfg_mods.update(disabled_network_config)
            modules = self._get_cloud_init_modules()
            if 'update_etc_hosts' in modules:
                modules = [m for m in modules if m != 'update_etc_hosts']
                cloud_cfg_mods.update({'cloud_init_modules': modules})

        if self.datasource_list:
            datasource_cfg = {'datasource_list': self.datasource_list}
            cloud_cfg_mods.update(datasource_cfg)
        else:
            LOG.warning("No datasource_list passed to cloud-init")

        self._write_cloud_init_mods_config(cloud_cfg_mods)

        if self._has_systemd_chroot():
            try:
                self._enable_systemd_service(CLOUD_INIT_SERVICE_UNIT_NAME)
            except exception.CoriolisException:
                LOG.warning(
                    "Failed to enable service unit with name "
                    f"{CLOUD_INIT_SERVICE_UNIT_NAME}. Trying new name."
                )
                # NOTE(dvincze): New versions of cloud-init (>26) got its
                # unit service name renamed.
                self._enable_systemd_service(CLOUD_INIT_SERVICE_UNIT_NAME_FALLBACK)
            self._enable_cloud_init_target_stages()

    def _enable_cloud_init_target_stages(self) -> None:
        """Enable disabled cloud-init stage units wanted by cloud-init.target.

        cloud-init-generator only links 'cloud-init.target' into
        'multi-user.target' at boot; the stages run only if they are enabled
        into 'cloud-init.target.wants'. Some packages (e.g. openSUSE 16's
        cloud-init 25.1) neither enable them on install nor give
        'cloud-init.service' an '[Install]' section, so enabling it is a
        silent no-op and no stage runs.
        """
        try:
            has_target = any(self._test_path(p) for p in CLOUD_INIT_TARGET_UNIT_PATHS)
        except Exception:
            LOG.warning(
                "Failed to check for cloud-init.target in the guest. Skipping "
                "cloud-init stage units enablement. Error was: "
                f"{utils.get_exception_details()}"
            )
            return
        if not has_target:
            LOG.debug(
                "cloud-init.target not found in the guest. Skipping cloud-init "
                "stage units enablement."
            )
            return

        for unit_name in CLOUD_INIT_TARGET_STAGE_UNIT_NAMES:
            try:
                # NOTE: 'systemctl is-enabled' exits non-zero for disabled or
                # missing units, so its output is used instead of its exit
                # code.
                state = self._exec_cmd_chroot(
                    f"systemctl is-enabled {unit_name}.service 2>/dev/null || true"
                ).strip()
                if state != "disabled":
                    LOG.debug(
                        f"cloud-init stage unit '{unit_name}.service' state "
                        f"is '{state or 'not-found'}'. Leaving it unchanged."
                    )
                    continue
                LOG.info(
                    f"cloud-init stage unit '{unit_name}.service' is "
                    "disabled. Enabling it for cloud-init.target."
                )
                self._enable_systemd_service(unit_name)
            except Exception:
                LOG.warning(
                    "Failed to enable cloud-init stage unit "
                    f"'{unit_name}.service'. Continuing. Error was: "
                    f"{utils.get_exception_details()}"
                )

    def _test_path_chroot(self, path: str) -> bool:
        # This method uses _exec_cmd_chroot() instead of SFTP stat()
        # because in some situations, the SSH user used may not have
        # execute rights on one or more of the folders that lead up
        # to the file we are testing. In such cases, you simply get
        # a permission denied error. Using _exec_cmd_chroot(),
        # ensures you always run as root.
        if path.startswith('/') is False:
            path = "/%s" % path
        exists = self._exec_cmd_chroot('[ -f "%s" ] && echo 1 || echo 0' % path).rstrip(
            '\n'
        )
        return exists == "1"

    def _read_file_sudo(self, chroot_path):
        if chroot_path.startswith("/") is False:
            chroot_path = "/%s" % chroot_path
        contents = self._exec_cmd_chroot('cat "%s"' % chroot_path)
        return contents

    def _read_grub_config(self, config):
        if self._test_path_chroot(config) is False:
            raise IOError("could not find %s" % config)
        contents = self._read_file_sudo(config)
        ret = {}
        for line in contents.split('\n'):
            if line.startswith("#"):
                continue
            details = line.split("=", 1)
            if len(details) != 2:
                continue
            ret[details[0]] = details[1].strip('"')
        return ret

    def _get_grub_config_obj(self, grub_conf=None):
        grub_conf = grub_conf or "/etc/default/grub"
        if self._test_path_chroot(grub_conf) is False:
            raise IOError("could not find %s" % grub_conf)
        tmp_file = self._exec_cmd_chroot("mktemp").rstrip('\n')
        self._exec_cmd_chroot("/bin/cp -fp %s %s" % (grub_conf, tmp_file))
        config_file = self._read_grub_config(tmp_file)
        config_obj = {
            "source": grub_conf,
            "location": tmp_file,
            "contents": config_file,
        }
        return config_obj

    def _validate_grub_config_obj(self, config_obj):
        if type(config_obj) is not dict:
            raise ValueError("invalid configObj")

        missing = []

        for key in ("location", "source", "contents"):
            if not config_obj.get(key):
                missing.append(key)

        if len(missing) > 0:
            raise ValueError("Invalid configObj. Missing: %s" % ", ".join(missing))

    def set_grub_value(self, option, value, config_obj, replace=True):
        self._validate_grub_config_obj(config_obj)

        # the sed script and the config path are shell-quoted so that
        # values holding spaces, quotes or leading dashes reach sed
        # as a single argument instead of being split into separate options.
        def append_to_cfg(opt, val):
            cmd = "sed -ie %s %s" % (
                shlex.quote('$a%s="%s"' % (opt, val)),
                shlex.quote(config_obj["location"]),
            )
            self._exec_cmd_chroot(cmd)

        def replace_in_cfg(opt, val):
            cmd = "sed -i %s %s" % (
                shlex.quote('s|^%s=.*|%s="%s"|g' % (opt, opt, val)),
                shlex.quote(config_obj["location"]),
            )
            self._exec_cmd_chroot(cmd)

        if config_obj["contents"].get(option, False):
            if replace:
                replace_in_cfg(option, value)
        else:
            append_to_cfg(option, value)
        cfg = self._read_file_sudo(config_obj["location"])
        LOG.warning("TEMP CONFIG IS: %r" % cfg)

    @staticmethod
    def _normalize_kernel_cmdline_args(args: list | None) -> list[str]:
        """Returns the given kernel command line arguments as a list."""

        if isinstance(args, str):
            return [args] if args else []
        return list(args or [])

    @staticmethod
    def _get_kernel_cmdline_arg_value(arg):
        """Converts a kernel command line argument to a Grub2ConfigEditor value."""

        key, separator, value = arg.partition("=")
        if not separator:
            return {"opt_type": "single", "opt_val": key}
        return {"opt_type": "key_val", "opt_key": key, "opt_val": value}

    def _update_kernel_cmdline_args(
        self, args_to_add: list | None = None, args_to_remove: list | None = None
    ) -> bool:
        """Updates the kernel command line arguments in the GRUB2 defaults.

        The arguments are edited in '/etc/default/grub' and the GRUB2 config
        regeneration is scheduled so that they reach the boot entries.
        """
        args_to_add = self._normalize_kernel_cmdline_args(args_to_add)
        args_to_remove = self._normalize_kernel_cmdline_args(args_to_remove)
        if not args_to_add and not args_to_remove:
            return False

        grub_conf = self._get_grub_default_conf()
        if not grub_conf:
            LOG.warning(
                "Could not find '/etc/default/grub'. Skipping kernel command "
                "line arguments update."
            )
            return False

        cfg = utils.Grub2ConfigEditor(self._read_file_sudo(grub_conf))
        for option in GRUB2_CMDLINE_OPTIONS:
            for arg in args_to_remove:
                cfg.remove_from_option(option, self._get_kernel_cmdline_arg_value(arg))
            for arg in args_to_add:
                # NOTE: arguments are appended as "single" values because
                # append_to_option replaces the value of an existing "key_val"
                # argument with the same name instead of appending another
                # one, which would not allow setting multiple "console=" args.
                cfg.append_to_option(option, {"opt_type": "single", "opt_val": arg})
        self._write_file_sudo(grub_conf.lstrip("/"), cfg.dump())
        self._schedule_grub2_update()

        return True

    def _get_grub_default_conf(self) -> str | None:
        grub_conf = "/etc/default/grub"
        if self._test_path_chroot(grub_conf):
            return grub_conf
        return None

    def _set_grub_os_prober_setting(self, grub_conf, value):
        """Set or remove GRUB_DISABLE_OS_PROBER in /etc/default/grub."""
        if value is None:
            self._exec_cmd_chroot("sed -i '/^GRUB_DISABLE_OS_PROBER=/d' %s" % grub_conf)
            return
        config_obj = self._get_grub_config_obj(grub_conf)
        replace = "GRUB_DISABLE_OS_PROBER" in config_obj["contents"]
        self.set_grub_value(
            "GRUB_DISABLE_OS_PROBER", value, config_obj, replace=replace
        )
        self._apply_grub2_config(config_obj, execute_update_grub=False)

    def _execute_update_grub(self):
        """Regenerate guest GRUB config.

        Temporarily disable os-prober to prevent discovery of host boot
        entries.
        """
        grub_conf = self._get_grub_default_conf()
        original_value = None
        if grub_conf:
            original_value = self._read_grub_config(grub_conf).get(
                "GRUB_DISABLE_OS_PROBER"
            )
            self._set_grub_os_prober_setting(grub_conf, "true")
        try:
            self._exec_cmd_chroot(self.get_update_grub2_command())
        finally:
            if grub_conf:
                self._set_grub_os_prober_setting(grub_conf, original_value)

    def _schedule_grub2_update(self):
        """Flags that the GRUB2 config needs to be regenerated.

        This is used to avoid running the potentially slow update command
        multiple times during OSMorphing. Instead, the update is deferred and
        run once at the end of the process, in 'post_packages_install'.
        """
        self._grub2_update_scheduled = True

    def _run_scheduled_grub2_update(self) -> None:
        """Runs the deferred GRUB2 config regeneration, if one was scheduled.

        The pending flag is cleared so that a subsequent call is a no-op
        unless another GRUB modification schedules an update again.
        """
        if self._grub2_update_scheduled:
            self._execute_update_grub()
            self._grub2_update_scheduled = False

    def _apply_grub2_config(self, config_obj, execute_update_grub=True):
        self._validate_grub_config_obj(config_obj)
        self._exec_cmd_chroot(
            "mv -f %s %s" % (config_obj["location"], config_obj["source"])
        )
        if execute_update_grub:
            self._schedule_grub2_update()

    def _set_grub2_console_settings(
        self,
        consoles=None,
        speed=None,
        parity=None,
        grub_conf=None,
        execute_update_grub=True,
    ):
        # This method updates the GRUB2 config file and adds serial console
        # support.
        #
        # param: consoles: list: Consoles you wish to enable on the migrated
        # instance. By default, this method ensures: tty0 and ttyS0
        # param: speed: int: Baud rate for the serial console
        # param: parity: string: Options are: no, odd, even
        # param: grub_conf: string: Path to grub2 config

        valid_parity = ["no", "odd", "even"]
        if parity and parity not in valid_parity:
            raise ValueError(
                "Valid values for parity are: %s" % ", ".join(valid_parity)
            )

        speed = speed or 115200
        parity = parity or "no"
        consoles = consoles or ["tty0", "ttyS0"]

        if type(consoles) is not list:
            raise ValueError("invalid consoles option")

        serial_cmd = GRUB2_SERIAL % (int(speed), parity)

        config_obj = self._get_grub_config_obj(grub_conf)
        self.set_grub_value("GRUB_SERIAL_COMMAND", serial_cmd, config_obj)

        options = []
        for console in consoles:
            c = "console=%s" % console
            options.append(c)

        self._apply_grub2_config(config_obj, execute_update_grub)
        self._update_kernel_cmdline_args(args_to_add=options)

    def _add_net_udev_rules(self, net_ifaces_info):
        coriolis_udev_rules_file = "etc/udev/rules.d/99-coriolis-net.rules"
        if net_ifaces_info:
            content = utils.get_udev_net_rules(net_ifaces_info)
            self._write_file_sudo(coriolis_udev_rules_file, content)

    def _setup_network_preservation(self, nics_info) -> None:
        net_ifaces_info = dict()

        net_preserver_class = factory.get_net_preserver(self)
        LOG.info("Using network preserver class: %s", net_preserver_class)
        if not net_preserver_class:
            raise exception.CoriolisException(
                "Could not find any valid static network configuration"
            )
        netpreserver = net_preserver_class(self)
        netpreserver.parse_network()
        LOG.info("Parsed network configuration: %s", netpreserver.interface_info)

        for nic in nics_info:
            nic_mac = nic.get('mac_address')
            new_nic_mac = nic.get('new_mac_address') or nic_mac
            if new_nic_mac != nic_mac:
                LOG.info("MAC address changed: %s -> %s", nic_mac, new_nic_mac)
            nic_ips = nic.get('ip_addresses')
            if not nic_mac:
                LOG.warning(
                    "Parsed NIC '%s' info does not contain MAC address"
                    % nic.get('name')
                )
                continue

            matching_ifaces = dict()
            for iface, info in netpreserver.interface_info.items():
                mac_address = info.get('mac_address')
                ip_addresses = info.get('ip_addresses', [])
                if mac_address and mac_address == nic_mac:
                    if new_nic_mac != nic_mac:
                        raise exception.CoriolisException(
                            "The NIC '%s' configuration explicitly targets "
                            "MAC '%s', however its MAC changed to '%s'. "
                            "Coriolis defines udev rules for preserving the "
                            "interface name, mapping it to the new MAC "
                            "address but DOES NOT modify Linux network "
                            "configuration files. Depending on the target "
                            "platform capabilities, consider using DHCP, "
                            "enabling MAC address preservation or removing "
                            "the explicit MAC filter from the NIC "
                            "configuration." % (nic.get('name'), nic_mac, new_nic_mac)
                        )
                    LOG.info(
                        "Found matching interface for NIC '%s' with MAC '%s'.",
                        nic.get('name'),
                        nic_mac,
                    )
                    matching_ifaces[iface] = nic_mac
                    break
                if ip_addresses and nic_ips:
                    if set(ip_addresses) & set(nic_ips):
                        # A ':' in the name marks an address label on the parent
                        # device. udev can only rename the parent.
                        if ":" in iface:
                            LOG.info(
                                "Skipping IP alias interface '%s' for the udev rule.",
                                iface,
                            )
                            continue
                        LOG.info(
                            "Found matching interface for NIC '%s' "
                            "with new MAC '%s', identified by IP.",
                            nic.get('name'),
                            new_nic_mac,
                        )
                        matching_ifaces[iface] = new_nic_mac
                        break
            if not matching_ifaces:
                LOG.warning(
                    "Could not find a matching guest interface for NIC '%s' "
                    "with MAC address '%s' (old MAC address: %s)",
                    nic,
                    new_nic_mac,
                    nic_mac,
                )
            net_ifaces_info.update(matching_ifaces)

        self._add_net_udev_rules(net_ifaces_info)

        return

    def register_firstboot_script(
        self,
        script: str,
        index: int = 0,
        user_provided: bool = True,
        script_filename: str | None = None,
    ) -> None:

        if not script:
            LOG.debug("Empty first-boot script, skipping...")
            return

        if user_provided:
            script_dir = "/usr/lib/coriolis/firstboot/user"
        else:
            script_dir = "/usr/lib/coriolis/firstboot/service"

        if not script_filename:
            unique_id = str(uuid.uuid4()).split("-")[0]
            script_filename = f"{index:02d}-{unique_id}.sh"

        script_path = os.path.join(script_dir, script_filename)

        self._exec_cmd_chroot(f"mkdir -p {script_dir}")
        self._write_file_sudo(script_path, script)
        self._exec_cmd_chroot(f"chown root:root {script_path}")
        self._exec_cmd_chroot(f"chmod 755 {script_path}")

        # systemd unit used to launch first-boot scripts.
        if not self._test_path(FIRST_BOOT_SYSTEMD_UNIT_PATH):
            self._write_file_sudo(FIRST_BOOT_SYSTEMD_UNIT_PATH, FIRST_BOOT_SYSTEMD_UNIT)
            self._exec_cmd_chroot("chown root:root %s" % FIRST_BOOT_SYSTEMD_UNIT_PATH)
            self._exec_cmd_chroot("chmod 644 %s" % FIRST_BOOT_SYSTEMD_UNIT_PATH)
            wants_dir = "/etc/systemd/system/multi-user.target.wants"
            self._exec_cmd_chroot("mkdir -p %s" % wants_dir)
            self._exec_cmd_chroot(
                "ln -sf %s %s/%s"
                % (
                    FIRST_BOOT_SYSTEMD_UNIT_PATH,
                    wants_dir,
                    FIRST_BOOT_SYSTEMD_UNIT_NAME,
                )
            )

        # A script that iterates over "/usr/lib/coriolis/firstboot/*.sh"
        # scripts and runs them.
        if not self._test_path(FIRST_BOOT_SCRIPT_RUNNER_PATH):
            self._write_file_sudo(
                FIRST_BOOT_SCRIPT_RUNNER_PATH, FIRST_BOOT_SCRIPT_RUNNER
            )
            self._exec_cmd_chroot("chown root:root %s" % FIRST_BOOT_SCRIPT_RUNNER_PATH)
            self._exec_cmd_chroot("chmod 755 %s" % FIRST_BOOT_SCRIPT_RUNNER_PATH)

        LOG.info(f"Registered first-boot script: {script_path}")
