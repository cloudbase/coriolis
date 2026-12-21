# Copyright 2016 Cloudbase Solutions Srl
# All Rights Reserved.

from oslo_log import log as logging

from coriolis import constants, exception, utils, wsman
from coriolis.osmorphing.osmount import base

LOG = logging.getLogger(__name__)


class WindowsMountTools(base.BaseOSMountTools):
    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)

        # A list of BitLocker encrypted volumes that were unlocked
        # by us. We'll use a first-boot script to resume BitLocker.
        self._unlocked_volumes: list[str] = []

    def _connect(self):
        connection_info = self._connection_info

        host = connection_info["ip"]
        port = connection_info.get("port", 5986)
        self._event_manager.progress_update(
            "Connecting to WinRM host: %(host)s:%(port)s" % {"host": host, "port": port}
        )

        self._conn = wsman.WSManConnection.from_connection_info(
            connection_info, self._osmount_operation_timeout
        )

    def get_connection(self):
        return self._conn

    def check_os(self):
        try:
            version_info = self._conn.exec_ps_command(
                "(get-ciminstance Win32_OperatingSystem).Caption"
            )
            LOG.debug("Windows version: %s", version_info)
            return True
        except exception.NotAuthorized:
            # NOTE: Unauthorized exceptions should be propagated.
            raise
        except exception.CoriolisException:
            LOG.debug(
                "Failed Windows OSMount OS check: %s", utils.get_exception_details()
            )
            pass
        return False

    def _bring_disks_online(self, disk_nums=None):
        if disk_nums is None:
            disk_nums = self._conn.exec_ps_command(
                "(Get-Disk | Where-Object { $_.IsOffline -eq $True }).Number"
            ).splitlines()
        for disk_num in disk_nums:
            try:
                self._conn.exec_ps_command(f"Set-Disk -IsOffline $False {disk_num}")
            except exception.CoriolisException:
                LOG.warning(
                    f"Failed setting disk {disk_num} online. Error was: "
                    f"{utils.get_exception_details()}"
                )

    def _set_basic_disks_rw_mode(self):
        read_only_disk_nums = self._conn.exec_ps_command(
            "(Get-Disk | Where-Object { $_.IsReadOnly -eq $True }).Number"
        )
        for disk_num in read_only_disk_nums.splitlines():
            try:
                self._conn.exec_ps_command(f"Set-Disk -IsReadOnly $False {disk_num}")
            except exception.CoriolisException:
                LOG.warning(
                    f"Failed setting disk {disk_num} RW flag. Error was: "
                    f"{utils.get_exception_details()}"
                )

    def _get_system_drive(self):
        return self._conn.exec_ps_command("$env:SystemDrive")

    def _get_fs_roots(self, fail_if_empty=False):
        drives = self._conn.exec_ps_command(
            "(get-psdrive -PSProvider FileSystem).Root"
        ).split(self._conn.EOL)
        if len(drives) == 0 and fail_if_empty:
            raise exception.CoriolisException("No filesystems found")
        return drives

    def _bring_nonboot_disks_offline(self, disk_nums=None):
        if disk_nums is None:
            disk_nums = self._conn.exec_ps_command(
                "(Get-Disk | Where-Object { $_.IsBoot -eq $False }).Number"
            ).splitlines()
        for disk_num in disk_nums:
            try:
                self._conn.exec_ps_command("Set-Disk -IsOffline $True %s" % disk_num)
            except exception.CoriolisException:
                LOG.warning(
                    "Failed setting disk %s offline. Error was: %s",
                    disk_num,
                    utils.get_exception_details(),
                )

    def _rebring_disks_online(self, disk_nums=None):
        self._bring_nonboot_disks_offline(disk_nums=disk_nums)
        self._bring_disks_online(disk_nums=disk_nums)

    def _set_volumes_drive_letter(self):
        disk_nums = []
        partitions = self._conn.exec_ps_command(
            'Get-Partition | Where-Object { $_.Type -eq "Basic" -and '
            '$_.NoDefaultDriveLetter -eq $True } | Select-Object -Property '
            'DiskNumber,PartitionNumber'
        )
        if partitions:
            LOG.debug(f"Partitions without default drive letter: {partitions}")
            for part in partitions.splitlines():
                part_line = part.split()
                if not len(part_line) > 1:
                    LOG.debug(f"Skipping partition line: {part_line}")
                    continue
                disk_num, part_num = part_line[:2]
                if not disk_num.isnumeric() or not part_num.isnumeric():
                    LOG.debug(f"Skipping partition line: {part_line}")
                    continue
                try:
                    self._conn.exec_ps_command(
                        f'Set-Partition -NoDefaultDriveLetter $False '
                        f'-DiskNumber {disk_num} -PartitionNumber {part_num}'
                    )
                    disk_nums.append(disk_num)
                except exception.CoriolisException:
                    LOG.warning(
                        f"Failed setting default drive letter on partition "
                        f"number '{part_num}' of disk number '{disk_num}'. "
                        f"Error was: {utils.get_exception_details()}"
                    )
            self._rebring_disks_online(disk_nums=disk_nums)

    def _get_encrypted_volume_ids(self):
        out = self._conn.exec_ps_command(
            'gwmi -ns "Root\\CIMV2\\Security\\MicrosoftVolumeEncryption" '
            '-class Win32_EncryptableVolume | % {$_.DeviceID}'
        )
        return [x for x in out.replace("\r\n", "\n").split("\n") if x]

    def _unlock_encrypted_volume(self, volume_id: str, recovery_password: str):
        self._conn.exec_ps_command(
            f'manage-bde -unlock "{volume_id}" -RecoveryPassword "{recovery_password}"'
        )

    def _unlock_encrypted_volumes(self):
        recovery_password = self._osmorphing_info.get(constants.ENCRYPTED_DISKS_PASS)
        if not recovery_password:
            LOG.info("No encrypted disk password specified, skipping BitLocker unlock.")
            return

        encrypted_volume_ids = self._get_encrypted_volume_ids()
        if not encrypted_volume_ids:
            LOG.warning(
                "Received encrypted disk password but no "
                "BitLocker encrypted volumes found."
            )
            return

        unlocked = False
        for encrypted_volume_id in encrypted_volume_ids:
            try:
                self._unlock_encrypted_volume(encrypted_volume_id, recovery_password)
                LOG.info(
                    "Successfully unlocked BitLocker encrypted volume: %s",
                    encrypted_volume_id,
                )
                unlocked = True
            except Exception:
                LOG.info(
                    "Could not unlock volume %s using the specified recovery password.",
                    encrypted_volume_id,
                )
                continue
            self._unlocked_volumes.append(encrypted_volume_id)

        if not unlocked:
            raise exception.CoriolisException(
                "Could not unlock any volume using the specified "
                "BitLocker recovery password."
            )

    def _suspend_bitlocker(self, volume_id: str):
        """Suspend BitLocker until the next reboot for a given volume.

        It doesn't decrypt the device, it just adds a publicly accessible
        BitLocker protector that automatically unlocks the volume.

        When the replica instance boots, the TPM protector will be reconfigured
        automatically. Unfortunately the '-RebootCount' parameter isn't
        honored, perhaps due to the fact that the disks are attached to a
        separate VM. For this reason, we'll use a first-boot script to resume
        BitLocker explicitly.
        """
        self._conn.exec_ps_command(f'Suspend-BitLocker "{volume_id}"')

    def _resume_bitlocker(self, volume_id: str):
        self._conn.exec_ps_command(f'Resume-BitLocker "{volume_id}"')

    def install_encryption_firstboot_setup(
        self,
        os_root_dir,
        os_morphing_tools,
    ):
        if not self._unlocked_volumes:
            LOG.info("No unlocked BitLocker volumes, skipping first-boot setup.")
            return

        # We'll inject a first-boot script to resume BitLocker explicitly.
        # Unfortunately the "-RebootCount" parameter of "Suspend-BitLocker"
        # isn't honored, perhaps due to the fact that the disks are attached
        # to a different VM.
        script_content = ""

        try:
            for encrypted_volume_id in self._unlocked_volumes:
                LOG.info(
                    "Suspending BitLocker for volume %s, scheduling it to be "
                    "resumed after first-boot.",
                    encrypted_volume_id,
                )
                # Suspend BitLocker until the replica boots.
                self._suspend_bitlocker(encrypted_volume_id)
                # Add a resume command to the first-boot script.
                script_content += f'Resume-BitLocker "{encrypted_volume_id}"\r\n'

            # Resume BitLocker after bringing the disks online,
            # which has a script priority of 10.
            os_morphing_tools.register_firstboot_script(
                script_content,
                user_provided=False,
                script_filename="11-bitlocker-firstboot.ps1",
            )
        except Exception:
            LOG.exception(
                "First-boot preparation failed, attempting to resume BitLocker."
            )
            for encrypted_volume_id in self._unlocked_volumes:
                try:
                    self._resume_bitlocker(encrypted_volume_id)
                except Exception:
                    LOG.exception(
                        "Unable to resume BitLocker for volume: %s"
                        % encrypted_volume_id
                    )
            raise

    def mount_os(self):
        self._set_basic_disks_rw_mode()
        self._bring_disks_online()
        self._unlock_encrypted_volumes()
        self._set_volumes_drive_letter()
        fs_roots = utils.retry_on_error(sleep_seconds=5)(self._get_fs_roots)(
            fail_if_empty=True
        )
        system_drive = self._get_system_drive()

        for fs_root in [r for r in fs_roots if not r[:-1] == system_drive]:
            if self._conn.test_path("%sWindows\\System32" % fs_root):
                return fs_root, None

        raise exception.OperatingSystemNotFound("root partition not found")

    def dismount_os(self, root_drive):
        self._bring_nonboot_disks_offline()

    def run_user_script(self, user_script):
        if len(user_script) == 0:
            return

        script_path = "$env:TMP\\coriolis_user_script.ps1"
        try:
            utils.write_winrm_file(self._conn, script_path, user_script)
        except Exception as err:
            raise exception.CoriolisException(
                "Failed to copy user script to target system."
            ) from err

        cmd = f'& "{script_path}"; exit $LASTEXITCODE'
        try:
            out = self._conn.exec_ps_command(cmd)
            LOG.debug("User script output: %s" % out)
        except Exception as err:
            raise exception.CoriolisException("Failed to run user script.") from err
