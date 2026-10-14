# Copyright 2016 Cloudbase Solutions Srl
# All Rights Reserved.
# pylint: disable=anomalous-backslash-in-string

import abc
import base64
import collections
import itertools
import os
import re
import uuid
from typing import Any

from oslo_log import log as logging

from coriolis import constants, exception, utils
from coriolis.osmorphing.osmount import luks_mixin

LOG = logging.getLogger(__name__)

MAJOR_COLUMN_INDEX = 4

# lsblk TYPE values that represent migration volumes.
_VOLUME_BLOCK_DEVICE_TYPES = frozenset({"disk"})


class BaseOSMountTools(metaclass=abc.ABCMeta):
    def __init__(
        self,
        connection_info: dict,
        event_manager,
        ignore_devices: list[str],
        operation_timeout,
        osmorphing_info: dict | None = None,
    ):
        self._event_manager = event_manager
        self._ignore_devices = ignore_devices
        self._environment: dict[str, str] = {}
        self._connection_info = connection_info
        self._osmount_operation_timeout = operation_timeout
        self._osmorphing_info = osmorphing_info or {}
        self._connect()

    @abc.abstractmethod
    def _connect(self) -> None:
        pass

    @abc.abstractmethod
    def get_connection(self):
        pass

    @abc.abstractmethod
    def check_os(self) -> bool:
        pass

    def setup(self):
        pass

    @abc.abstractmethod
    def mount_os(self) -> tuple[str, str]:
        pass

    @abc.abstractmethod
    def dismount_os(self, root_dir: str) -> None:
        pass

    def set_proxy(self, proxy_settings: dict):
        pass

    def remove_encryption_artifacts(self, os_root_dir: str):
        pass

    def install_encryption_firstboot_setup(self, os_root_dir: str, os_morphing_tools):
        pass

    def get_environment(self) -> dict[str, str]:
        return self._environment

    @abc.abstractmethod
    def run_user_script(self, user_script: str) -> None:
        """Run pre-os-mount user script."""
        pass


class BaseSSHOSMountTools(BaseOSMountTools):
    @utils.retry_on_error(max_attempts=5, sleep_seconds=3)
    def _connect(self) -> None:
        connection_info = self._connection_info

        ip = connection_info["ip"]
        port = connection_info.get("port", 22)
        username = connection_info["username"]
        pkey = connection_info.get("pkey")
        password = connection_info.get("password")

        LOG.info(
            "Waiting for SSH connectivity on OSMorphing host: %(ip)s:%(port)s",
            {"ip": ip, "port": port},
        )
        utils.wait_for_port_connectivity(ip, port)

        self._event_manager.progress_update(
            "Connecting through SSH to OSMorphing host on: %(ip)s:%(port)s"
            % ({"ip": ip, "port": port})
        )
        ssh = utils.connect_ssh(ip, port, username, pkey=pkey, password=password)
        ssh.set_log_channel("paramiko.morpher.%s.%s" % (ip, port))
        self._ssh = ssh

    def setup(self) -> None:
        utils.check_env_command(self._ssh)
        if self._allow_ssh_env_vars():
            self._ssh.close()
            self._connect()

    def _allow_ssh_env_vars(self) -> bool:
        self._exec_cmd('sudo sed -i -e "\$aAcceptEnv *" /etc/ssh/sshd_config')
        try:
            utils.restart_service(self._ssh, "sshd")
        except exception.CoriolisException:
            # Newer Ubuntu distros renamed this service to `ssh`
            LOG.warning(
                "Could not restart service sshd. Attempting to restart ssh service"
            )
            utils.restart_service(self._ssh, 'ssh')
        return True

    def _exec_cmd(self, cmd: str, timeout=None) -> str:
        if not timeout:
            timeout = self._osmount_operation_timeout
        try:
            return utils.exec_ssh_cmd(
                self._ssh, cmd, self._environment, get_pty=False, timeout=timeout
            )
        except exception.MinionMachineCommandTimeout as ex:
            raise exception.OSMorphingSSHOperationTimeout(
                cmd=cmd, timeout=timeout
            ) from ex

    def _exec_sudo_env_cmd(self, cmd: str, timeout=None) -> str:
        """
        Runs a sudo command that also passes all the environment variables to
        the underlying command. Replaces sudo's -E flag, which is not currently
        supported in all shipped sudo variants (like sudo-rs).
        """

        if not timeout:
            timeout = self._osmount_operation_timeout
        env_cmd = "sudo %s%s" % (utils.get_env_command_prefix(self._environment), cmd)
        try:
            return utils.exec_ssh_cmd(
                self._ssh,
                env_cmd,
                environment=self._environment,
                get_pty=False,
                timeout=timeout,
            )
        except exception.MinionMachineCommandTimeout as ex:
            raise exception.OSMorphingSSHOperationTimeout(
                cmd=cmd,
                timeout=timeout,
            ) from ex

    def get_connection(self):
        return self._ssh


class BaseLinuxOSMountTools(luks_mixin.LinuxLUKSMixin, BaseSSHOSMountTools):
    def _get_pvs(self):
        out = self._exec_cmd("sudo pvdisplay -c").splitlines()
        LOG.debug("Output of 'pvdisplay -c' command: %s", out)
        pvs = {}
        for line in out:
            if line == "":
                continue
            line = line.strip().split(":")
            if len(line) >= 2:
                if pvs.get(line[1]) is None:
                    pvs[line[1]] = [
                        line[0],
                    ]
                else:
                    pvs[line[1]].append(line[0])
            else:
                LOG.warn("Ignoring improper `pvdisplay` output entry: %s" % line)
        LOG.debug("Physical Volume attributes: %s", pvs)
        return pvs

    def _get_vgs(self) -> dict[Any, Any]:
        """Returns a dict of the form: {
            "VG UUID": {
                "name": "<VG name>",
                "pvs": ["list", "of", "PV", "names", "in", "VG"],
            }
        }
        """
        vgs_cmd = "sudo vgs -o vg_name,pv_name,vg_uuid, --noheadings --separator :"
        out = self._exec_cmd(vgs_cmd).splitlines()
        LOG.debug("Output of %s command: %s", vgs_cmd, out)
        vgs_uuid_map: dict[str, dict] = {}
        for line in out:
            if line == "":
                continue
            fields = line.strip().split(":")
            if len(fields) >= 3:
                vg_name, pv_name, vg_uuid = fields[0], fields[1], fields[2]

                if vg_uuid in vgs_uuid_map:
                    vgs_uuid_map[vg_uuid]["pvs"].append(pv_name)
                else:
                    new_name = vg_name
                    # Ensure that there isn't an existing VG with a
                    # coinciding name, and rename it if so.
                    if vg_name in [vg['name'] for vg in vgs_uuid_map.values()]:
                        new_name = str(uuid.uuid4())
                        LOG.debug(
                            "VG with name '%s' already detected. Renaming VG "
                            "with UUID '%s' to '%s' to avoid conflicts",
                            vg_name,
                            vg_uuid,
                            new_name,
                        )
                        self._exec_cmd("sudo vgrename %s %s" % (vg_uuid, new_name))
                    vgs_uuid_map[vg_uuid] = {"name": new_name, "pvs": [pv_name]}
            else:
                LOG.warning("Ignoring improper `vgs` output entry: %s", fields)
        LOG.debug("Volume groups: %s", vgs_uuid_map)

        return vgs_uuid_map

    def _check_vgs(self) -> None:
        try:
            self._exec_cmd("sudo vgck")
        except Exception as ex:
            raise exception.CoriolisException(
                "An LVM-related problem has been encountered which prevents "
                "the OSMorphing from proceeding further. Please ensure that "
                "the source VM's LVM configuration is correct and the VM is "
                "able to use all LVM volumes on the source. Error occured "
                "while checking the consistency of all LVM VGs: %s" % str(ex)
            )

    def _get_vgnames(self):
        vg_names = []
        vgscan_out_lines = self._exec_cmd("sudo vgscan").splitlines()
        LOG.debug("Output of vgscan commnad: %s", vgscan_out_lines)
        for vgscan_out_line in vgscan_out_lines:
            m = re.match(
                r'\s*Found volume group "(.*)" using metadata type lvm2',
                vgscan_out_line,
            )
            if m:
                vg_names.append(m.groups()[0])
        LOG.debug("Volume group names: %s", vg_names)
        return vg_names

    def _get_lv_paths(self) -> list[Any]:
        """Returns list with paths of available LVM volumes."""
        lvm_paths = []
        out = self._exec_cmd("sudo lvdisplay -c").strip()
        if out:
            LOG.debug("Decoded `lvdisplay` output data: %s", out)
            out_lines = out.splitlines()
            for line in out_lines:
                lvm_vol = line.strip().split(':')
                if lvm_vol:
                    lvm_paths.append(lvm_vol[0])

        LOG.debug("Found LVM device paths: %s", lvm_paths)
        return lvm_paths

    def _check_mount_fstab_partitions(
        self,
        os_root_dir: str,
        skip_mounts: list[str] = ["/", "/boot"],
        skip_filesystems: list[str] = ["swap"],
        mountable_lvm_devs: list | None = None,
    ) -> list[Any]:
        """Reads the contents of /etc/fstab from the VM's root directory and
        tries to mount all clearly identified (by UUID, label, or path)
        filesystems. Returns the list of the new directories which were
        mounted.
        param: skip_mounts: list(str()): list of directories (inside the
        chroot) to not try to mount.
        param: skip_filesystems: list(str()): list of filesystem types to skip
        mounting entirely
        param: mountable_lvm_devs: list(str()): list of LVM device paths which
        exist and are mountable should they appear in /etc/fstab
        """
        new_mountpoints = []
        etc_fstab_path = os.path.join(os_root_dir, "etc/fstab")
        if not utils.test_ssh_path(self._ssh, etc_fstab_path):
            LOG.warn(
                "etc/fstab file not found in '%s'. Cannot mount non-root dirs",
                os_root_dir,
            )
            return []

        etc_fstab_raw = utils.read_ssh_file(self._ssh, etc_fstab_path)
        etc_fstab = etc_fstab_raw.decode('utf-8')

        LOG.debug(
            "Mounting non-root partitions from fstab file: %s"
            % (base64.b64encode(etc_fstab_raw).decode())
        )

        # dictionary of the form {"mountpoint":
        #   {"device": "<dev>", "filesystem": "<fs>", "options": "<opts>"}}
        mounts = {}
        # fstab entry format:
        # <device> <mountpoint> <filesystem> <options> <dump> <fsck>
        fstab_entry_regex = (
            "^(\s*([^#\s]+)\s+(\S+)\s+(\S+)\s+(\S+)(\s+(\d)(\s+(\d))?)?\s*)$"
        )
        for line in etc_fstab.splitlines():
            match = re.match(fstab_entry_regex, line)

            if not match:
                LOG.warn("Skipping unparseable /etc/fstab line: '%s'", line)
                continue

            device = match.group(2)
            mountpoint = match.group(3)

            if not mountpoint.startswith('/'):
                LOG.warning(
                    f"Skipping mountpoint that is not a valid directory: {mountpoint}"
                )
                continue

            if mountpoint in mounts:
                raise exception.CoriolisException(
                    "Mountpoint '%s' appears to be mounted twice in "
                    "'/etc/fstab'" % mountpoint
                )

            mounts[mountpoint] = {
                "device": device,
                "filesystem": match.group(4),
                "options": match.group(5),
            }
        # NOTE: we sort the mountpoints based on length to ensure
        # they get mounted in the correct order:
        mounts = collections.OrderedDict(
            (mountpoint, mounts[mountpoint]) for mountpoint in sorted(mounts, key=len)
        )

        # regex for supported fstab device references:
        fs_uuid_entry_regex = "^((UUID=|/dev/disk/by-uuid/)(.+))$"
        fs_label_entry_regex = "^((LABEL=|/dev/disk/by-label/)(.+))$"
        if not mountable_lvm_devs:
            mountable_lvm_devs = []
        device_paths = self._get_device_file_paths(mountable_lvm_devs)
        for mountpoint, details in mounts.items():
            device = details['device']
            fs_uuid_match = re.match(fs_uuid_entry_regex, device)
            if fs_uuid_match:
                device = "/dev/disk/by-uuid/%s" % fs_uuid_match.group(3)
            else:
                fs_label_match = re.match(fs_label_entry_regex, device)
                if fs_label_match:
                    device = "/dev/disk/by-label/%s" % fs_label_match.group(3)
                else:
                    device_file_path = self._get_symlink_target(device)
                    if device not in mountable_lvm_devs and (
                        device_file_path not in device_paths
                    ):
                        LOG.warn(
                            "Found fstab entry for dir %s which references "
                            "device %s. Only LVM volumes or devices "
                            "referenced by UUID=*, /dev/disk/by-uuid/*, "
                            "LABEL=*, or /dev/disk/by-label/* notation are "
                            "supported. Devicemapper paths for LVM volumes "
                            "are also supported. Skipping mounting directory."
                            % (mountpoint, device)
                        )
                        continue
            if mountpoint in skip_mounts:
                LOG.debug("Skipping undesired mount: %s: %s", mountpoint, details)
                continue
            if details["filesystem"] in skip_filesystems:
                LOG.debug(
                    "Skipping mounting undesired FS for device %s: %s", device, details
                )
                continue

            LOG.debug("Attempting to mount fstab device: %s: %s", device, details)
            # NOTE: `mountpoint` should always be an absolute path:
            chroot_mountpoint = "%s%s" % (os_root_dir, mountpoint)
            if not utils.test_ssh_path(self._ssh, device):
                LOG.warn("Device path %s not found, skipping mount.", device)
                continue
            mountcmd = "sudo mount -t %s -o %s %s '%s'" % (
                details["filesystem"],
                details["options"],
                device,
                chroot_mountpoint,
            )
            try:
                self._exec_cmd(mountcmd)
                new_mountpoints.append(chroot_mountpoint)
            except Exception:
                LOG.warn(
                    "Failed to run fstab filesystem mount command: '%s'. "
                    "Skipping mount. Error details: %s",
                    mountcmd,
                    utils.get_exception_details(),
                )

        if new_mountpoints:
            LOG.info(
                "The following new /etc/fstab entries were successfully mounted: %s",
                new_mountpoints,
            )

        return new_mountpoints

    def _get_symlink_target(self, symlink: str) -> str:
        target = symlink
        try:
            target = self._exec_cmd('readlink -en %s' % symlink)
            LOG.debug("readlink %s returned: %s" % (symlink, target))
        except Exception:
            LOG.warn(
                'Target not found for symlink: %s. Original link path '
                'will be returned' % symlink
            )

        return target

    def _get_device_file_paths(self, symlink_list: list[Any]) -> list[Any]:
        """Reads a list of symlink paths, such as `/dev/GROUP/VOLUME0` or
        `/dev/mapper/GROUP-VOLUME0` and returns a list of respective links'
        target device file paths, such as `/dev/dm0`
        """
        dev_file_paths = []
        for link in symlink_list:
            dev_file = self._get_symlink_target(link)
            if not dev_file:
                dev_file = link
            dev_file_paths.append(dev_file)
        return dev_file_paths

    def _get_mounted_devices(self) -> list[Any]:
        mounts = self._exec_cmd("cat /proc/mounts").splitlines()
        ret = []
        mounted_device_numbers = []
        dev_nmb_cmd = "mountpoint -x %s"
        for line in mounts:
            colls = line.split()
            if colls[0].startswith("/dev"):
                dev_name = self._get_symlink_target(colls[0])
                if not utils.test_ssh_path(self._ssh, dev_name):
                    LOG.warn("Device name %s not found, skipping mount.", dev_name)
                    continue
                ret.append(dev_name)
                mounted_device_numbers.append(
                    self._exec_cmd(dev_nmb_cmd % dev_name).rstrip()
                )

        block_devs = self._exec_cmd("ls -al /dev | grep ^b || true").splitlines()
        for dev_line in block_devs:
            dev = dev_line.split()
            major_minor = "%s:%s" % (
                dev[MAJOR_COLUMN_INDEX].rstrip(','),
                dev[MAJOR_COLUMN_INDEX + 1],
            )

            if major_minor in mounted_device_numbers:
                dev_path = "/dev/%s" % dev[-1]
                if dev_path not in ret:
                    ret.append(dev_path)

        LOG.debug("Currently mounted devices: %s", ret)
        return ret

    def _get_mount_destinations(self):
        mounts = self._exec_cmd("cat /proc/mounts").splitlines()
        ret = set()
        for line in mounts:
            colls = line.split()
            ret.add(colls[1])
        return ret

    def _get_volume_block_devices(self) -> list[str]:
        # NOTE: depending on the version of the worker OS, scanning for just
        # the device NAME may lead to LVM volumes getting displayed as:
        # "<VG-name>-<LV-name> (dm-N)",
        #   where 'ln -s /dev/dm-N /dev/<VG-name>/<LV-name>'
        # Querying for the kernel device name (KNAME) should ensure we get the
        # device names we desire both for physical and logical volumes.
        raw = self._exec_cmd("lsblk -lnao KNAME,TYPE")
        LOG.debug("All block devices: %s", raw)

        block_dev_types = _VOLUME_BLOCK_DEVICE_TYPES
        if self._osmorphing_info.get("_include_loop_devices"):
            # the test provider sets up loop devices.
            block_dev_types |= {"loop"}

        # Include top-level disk (and, if opted in, loop) devices only.
        volume_devs = []
        for line in raw.splitlines():
            parts = line.split()
            if len(parts) >= 2 and parts[1] in block_dev_types:
                volume_devs.append("/dev/%s" % parts[0])

        LOG.debug("Ignoring block devices: %s", self._ignore_devices)
        volume_devs = [d for d in volume_devs if d not in self._ignore_devices]

        # lsblk reads sysfs, which is shared with the host inside containers,
        # so it may list devices that have no /dev node here. Drop any such
        # phantom entries.
        volume_devs = [d for d in volume_devs if utils.test_ssh_path(self._ssh, d)]

        LOG.info("Volume block devices: %s", volume_devs)
        return volume_devs

    def _find_dev_with_contents(
        self,
        devices: list[str],
        all_files: list | None = None,
        one_of_files: list | None = None,
    ) -> str | None:
        if all_files and one_of_files:
            raise exception.CoriolisException(
                "all_files and one_of_files are mutually exclusive"
            )
        dev_name = None
        for dev_path in devices:
            dirs = None
            tmp_dir: str | None = self._exec_cmd('mktemp -d').splitlines()[0]
            try:
                self._exec_cmd('sudo mount %s %s' % (dev_path, tmp_dir))
                # NOTE: it's possible that the device was mounted successfully
                # but an I/O error occurs later along the line:
                dirs = utils.list_ssh_dir(self._ssh, tmp_dir)
                LOG.debug("Contents of device %s:\n%s", dev_path, dirs)

                if all_files and dirs:
                    common = [i if i in dirs else None for i in all_files]
                    if not all(common):
                        continue

                    dev_name = dev_path
                    break
                elif one_of_files and dirs:
                    common = [i for i in one_of_files if i in dirs]
                    if len(common) > 0:
                        dev_name = dev_path
                        break

            except Exception:
                self._event_manager.progress_update(
                    "Failed to mount and scan device '%s'" % dev_path
                )
                LOG.warn(
                    "Failed to mount and scan device '%s':\n%s",
                    dev_path,
                    utils.get_exception_details(),
                )
                utils.ignore_exceptions(self._exec_cmd)("sudo umount %s" % tmp_dir)
                utils.ignore_exceptions(self._exec_cmd)("sudo rmdir %s" % tmp_dir)
                tmp_dir = None
                continue
            finally:
                if tmp_dir:
                    self._exec_cmd('sudo umount %s' % tmp_dir)

        return dev_name

    def _mask_minion_efi_firmware(self, os_root_dir: str) -> None:
        firmware_type = self._osmorphing_info.get("firmware_type")
        if firmware_type is None:
            firmware_type = self._osmorphing_info.get("osmorphing_parameters", {}).get(
                "firmware_type"
            )
        if firmware_type != constants.FIRMWARE_TYPE_BIOS:
            return
        efi_dir = os.path.join(os_root_dir, "sys/firmware/efi")
        if not utils.test_ssh_path(self._ssh, efi_dir):
            return
        LOG.info(
            "OSMorphing minion machine is UEFI-booted, but the OS being "
            "migrated is BIOS-booted. Masking '/sys/firmware' in the "
            "OSMorphing chroot at '%s'",
            os_root_dir,
        )
        self._exec_cmd(
            "sudo mount -t tmpfs tmpfs %s" % os.path.join(os_root_dir, "sys/firmware")
        )

    def _find_and_mount_root(self, devices: list[str]) -> tuple[str, str]:
        files = ["etc", "bin", "sbin", "boot"]
        os_root_dir = None
        os_root_device = self._find_dev_with_contents(devices, all_files=files)

        if os_root_device is None:
            raise exception.OperatingSystemNotFound(
                "Coriolis was unable to identify the root partition of the OS "
                "being migrated for mounting during OSMorphing. Please ensure "
                "that the source VM's root partition(s) are not encrypted, "
                "and that they are using a filesystem type and version which "
                "is supported by the OS images used for the OSMorphing minion "
                "machine. Also ensure that the source VM's mountpoint "
                "declarations in '/etc/fstab' are all correct, and are "
                "declared using '/dev/disk/by-uuid/' or 'UUID=' notation. "
                "If all else fails, please retry while using an OSMorphing "
                "minion machine image which is the same OS release as the VM "
                "being migrated."
            )

        try:
            tmp_dir = self._exec_cmd('mktemp -d').splitlines()[0]
            self._exec_cmd('sudo mount %s %s' % (os_root_device, tmp_dir))
            os_root_dir = tmp_dir
        except Exception as ex:
            self._event_manager.progress_update(
                "Exception occurred while Coriolis was attempting to mount the"
                " root device (%s) of the OS being migrated for OSMorphing. "
                "Please ensure that the source VM's root partition(s) are "
                "using a filesystem type and version which is supported by the"
                " OS images used for the OSMorphing minion machine. Also "
                "ensure that the source VM's mountpoint declarations in "
                "'/etc/fstab' are all correct, and are declared using "
                "'/dev/disk/by-uuid/' or 'UUID=' notation. If all else fails, "
                "please retry while using an OSMorphing minion machine image "
                "which is the same OS release as the VM being migrated. Error "
                "was: %s" % (os_root_device, str(ex))
            )
            LOG.error(ex)
            LOG.warn(
                "Failed to mount root device '%s':\n%s",
                os_root_device,
                utils.get_exception_details(),
            )
            utils.ignore_exceptions(self._exec_cmd)("sudo umount %s" % tmp_dir)
            utils.ignore_exceptions(self._exec_cmd)("sudo rmdir %s" % tmp_dir)
            raise

        for directory in ['proc', 'sys', 'dev', 'run']:
            mount_dir = os.path.join(os_root_dir, directory)
            if not utils.test_ssh_path(self._ssh, mount_dir):
                LOG.info("No '%s' directory in mounted OS. Skipping mount.", directory)
                continue
            self._exec_cmd(
                'sudo mount -o bind /%(dir)s/ %(mount_dir)s'
                % {'dir': directory, 'mount_dir': mount_dir}
            )
            # NOTE: the bind above joins the minion's peer group, so a unit
            # restarting on the minion during OSMorphing has its per-unit
            # '/run/credentials/<unit>' mount show up under the bind as well,
            # which would later fail the 'umount -R'.
            self._exec_cmd('sudo mount --make-private %s' % mount_dir)

        self._mask_minion_efi_firmware(os_root_dir)

        if os_root_device in devices:
            devices.remove(os_root_device)

        return os_root_dir, os_root_device

    def mount_os(self) -> tuple[str, str]:
        # Prevent Coriolis mounts from being propagated to other namespaces
        # belonging to Systemd services. These would be leaked when running
        # "unmount -R" in this namespace, being especially troublesome if the
        # minion gets reused. Stale mounts can prevent the FS from being
        # remounted (e.g. if os-morphing gets retried).
        #
        # The other "--make-(r)private" calls may no longer be required.
        self._exec_cmd("sudo mount --make-rprivate /")

        dev_paths = []
        mounted_devs = self._get_mounted_devices()

        volume_devs = self._get_volume_block_devices()
        for volume_dev in volume_devs:
            self._exec_cmd("sudo partx -v -a %s || true" % volume_dev)
            dev_paths += self._exec_cmd("sudo ls -1 %s*" % volume_dev).splitlines()
        LOG.debug("All simple devices to scan: %s", dev_paths)

        self._unlock_luks_devices(dev_paths)

        lvm_dev_paths = []
        self._check_vgs()
        vgs = self._get_vgs()
        for vg_uuid, vg_props in vgs.items():
            if not any([pv in dev_paths for pv in vg_props['pvs']]):
                continue

            self._exec_cmd("sudo vgchange -ay -S vg_uuid=%s" % vg_uuid)
            self._exec_cmd("sudo vgchange --refresh")
            self._exec_cmd(f"sudo vgmknodes {vg_props['name']}")
            dev_vg_path = f"/dev/{vg_props['name']}"
            if not utils.test_ssh_path(self._ssh, dev_vg_path):
                LOG.warning("Volume Group '%s' not found. Skipping.", dev_vg_path)
                continue
            dev_paths_for_group = self._exec_cmd(
                f"sudo ls -1 /dev/{vg_props['name']}/*"
            ).splitlines()
            lvm_dev_paths.extend(dev_paths_for_group)
        LOG.debug("All LVM vols to scan: %s", lvm_dev_paths)

        valid_filesystems = ['ext2', 'ext3', 'ext4', 'xfs', 'btrfs']

        dev_paths_to_mount = []
        for dev_path in itertools.chain(dev_paths, lvm_dev_paths):
            LOG.debug("Checking device: '%s'", dev_path)
            dev_target = self._get_symlink_target(dev_path)
            if dev_target in mounted_devs:
                # this device is already mounted. Skip it, as it most likely
                # means this device belongs to the worker VM.
                LOG.debug(
                    "Device '%s' (target '%s') is already mounted, assuming it"
                    "belongs to the worker VM so it will be skipped",
                    dev_path,
                    dev_target,
                )
                continue
            fs_type = self._exec_cmd(
                "sudo blkid -o value -s TYPE %s || true" % dev_path
            ).splitlines()
            LOG.debug('Device %s filesystem types: %s', dev_path, fs_type)
            if fs_type and fs_type[0] in valid_filesystems:
                if fs_type[0] == "xfs":
                    utils.run_xfs_repair(self._ssh, dev_path)
                else:
                    try:
                        utils.check_fs(self._ssh, fs_type[0], dev_path)
                    except Exception as err:
                        self._event_manager.progress_update(
                            "Coriolis failed to check one of the migrated VM's"
                            " filesystems. This could have been caused by "
                            "FS corruption during the last disk sync. If "
                            "the migration fails, please ensure that any "
                            "source-side FS integrity mechanisms (e.g. "
                            "filesystem quiescing, crash-consistent backups, "
                            "etc.) are enabled and available for the source "
                            "machine. If none are available, please try "
                            "migrating/replicating the source machine while it"
                            " is powered off. Error was: %s" % str(err)
                        )
                        LOG.error(err)
                dev_paths_to_mount.append(dev_path)

        os_root_dir, os_root_device = self._find_and_mount_root(dev_paths_to_mount)

        grub_dirs = ["grub", "grub2"]
        os_boot_device = self._find_dev_with_contents(
            dev_paths_to_mount, one_of_files=grub_dirs
        )

        if os_boot_device:
            LOG.debug("Mounting boot device '%s'", os_boot_device)
            self._exec_cmd('sudo mount %s "%s/boot"' % (os_boot_device, os_root_dir))

        lvm_devs = list(set(self._get_lv_paths()) - set(mounted_devs))
        self._check_mount_fstab_partitions(os_root_dir, mountable_lvm_devs=lvm_devs)

        return os_root_dir, os_root_device

    def dismount_os(self, root_dir: str) -> None:
        # Flush dirty pages to replica volumes before unmount.
        # Later volume detach would otherwise drop in-memory writes.
        self._exec_cmd("sudo sync")
        self._exec_cmd('sudo fuser --kill --mount %s || true' % root_dir)
        # NOTE: the binds are made private as they are made, but a mount can
        # still propagate in before that happens, and chroots mounted by an
        # older worker were never severed at all. Nothing may be left shared:
        # unmounting below must not propagate back out to the minion's own
        # mounts and fail with `target is busy` on one which is still in
        # use there.
        self._exec_cmd(
            'mountpoint -q %s && sudo mount --make-rprivate %s || true'
            % (root_dir, root_dir)
        )
        self._exec_cmd('mountpoint -q %s && sudo umount -R %s' % (root_dir, root_dir))

        self._close_luks_devices()

    def set_proxy(self, proxy_settings: dict) -> None:
        url = proxy_settings.get('url')
        if not url:
            return

        username = proxy_settings.get('username')
        if username:
            password = proxy_settings.get('password', '')
            url = utils.get_url_with_credentials(url, username, password)

        LOG.debug("Proxy URL: %s", url)
        for var in ['http_proxy', 'https_proxy', 'ftp_proxy']:
            self._environment[var] = url
            # Some commands look for the uppercase var name
            self._environment[var.upper()] = url

        no_proxy = proxy_settings.get('no_proxy')
        if no_proxy:
            LOG.debug("Proxy exclusions: %s", no_proxy)
            self._environment["no_proxy"] = '.'.join(no_proxy)

    def run_user_script(self, user_script: str) -> None:
        if len(user_script) == 0:
            return

        script_path = "/tmp/coriolis_user_script"
        try:
            utils.write_ssh_file(self._ssh, script_path, user_script)
        except Exception as err:
            raise exception.CoriolisException(
                "Failed to copy user script to target system."
            ) from err

        try:
            utils.exec_ssh_cmd(
                self._ssh, "sudo chmod +x %s" % script_path, get_pty=False
            )

            utils.exec_ssh_cmd(self._ssh, f'sudo "{script_path}"', get_pty=False)
        except Exception as err:
            raise exception.CoriolisException("Failed to run user script.") from err
