import unittest
from unittest import mock

from coriolis.tests.integration import ssh_utils


class ExecSSHCommandTestCase(unittest.TestCase):
    @mock.patch.object(ssh_utils.utils, "wait_for_port_connectivity")
    @mock.patch.object(ssh_utils.paramiko, "SSHClient")
    def test_exec_ssh_command_uses_port_timeout(self, mock_client, mock_wait):
        ssh = mock_client.return_value
        stdin = mock.Mock()
        stdout = mock.Mock()
        stderr = mock.Mock()
        ssh.exec_command.return_value = (stdin, stdout, stderr)
        stdout.channel.recv_exit_status.return_value = 0
        stdout.read.return_value = b"stdout"
        stderr.read.return_value = b""

        result = ssh_utils.exec_ssh_command(
            "192.0.2.1",
            "true",
            {"username": "root", "password": "secret", "port_timeout": 42},
        )

        mock_wait.assert_called_once_with("192.0.2.1", 22, max_wait=42)
        self.assertEqual(0, result.returncode)
        self.assertEqual("stdout", result.stdout)
        self.assertEqual("", result.stderr)
        ssh.close.assert_called_once_with()

    @mock.patch.object(ssh_utils.utils, "wait_for_port_connectivity")
    @mock.patch.object(ssh_utils.paramiko, "SSHClient")
    def test_exec_ssh_command_default_port_timeout(self, mock_client, mock_wait):
        ssh = mock_client.return_value
        stdin = mock.Mock()
        stdout = mock.Mock()
        stderr = mock.Mock()
        ssh.exec_command.return_value = (stdin, stdout, stderr)
        stdout.channel.recv_exit_status.return_value = 0
        stdout.read.return_value = b""
        stderr.read.return_value = b""

        ssh_utils.exec_ssh_command(
            "192.0.2.2", "true", {"username": "root", "password": "secret"}
        )

        mock_wait.assert_called_once_with("192.0.2.2", 22, max_wait=1800)
