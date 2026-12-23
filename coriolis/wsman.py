# Copyright 2016 Cloudbase Solutions Srl
# All Rights Reserved.

import base64

import requests
from oslo_log import log as logging
from oslo_utils import strutils
from winrm import exceptions as winrm_exceptions
from winrm import protocol

from coriolis import exception, utils

AUTH_BASIC = "basic"
AUTH_KERBEROS = "kerberos"
AUTH_CERTIFICATE = "certificate"

CODEPAGE_UTF8 = 65001
DEFAULT_TIMEOUT = 3600
DOWNLOAD_USER_AGENT = "Coriolis/1.0"

LOG = logging.getLogger(__name__)


class WSManConnection(object):
    def __init__(self, timeout=None):
        self._protocol = None
        self._conn_timeout = int(timeout or DEFAULT_TIMEOUT)

    EOL = "\r\n"

    @utils.retry_on_error()
    def connect(
        self, url, username, auth=None, password=None, cert_pem=None, cert_key_pem=None
    ):
        if not auth:
            if cert_pem:
                auth = AUTH_CERTIFICATE
            else:
                auth = AUTH_BASIC

        auth_transport_map = {
            AUTH_BASIC: 'plaintext',
            AUTH_KERBEROS: 'kerberos',
            AUTH_CERTIFICATE: 'ssl',
        }

        self._protocol = protocol.Protocol(
            endpoint=url,
            transport=auth_transport_map[auth],
            username=username,
            password=password,
            cert_pem=cert_pem,
            cert_key_pem=cert_key_pem,
        )

    @classmethod
    def from_connection_info(cls, connection_info, timeout=DEFAULT_TIMEOUT):
        """Returns a wsman.WSManConnection obj for the provided conn info."""
        if not isinstance(connection_info, dict):
            raise ValueError(
                "WSMan connection must be a dict. Got type '%s', value: %s"
                % (type(connection_info), connection_info)
            )

        required_keys = ["ip", "username", "password"]
        missing = [key for key in required_keys if key not in connection_info]
        if missing:
            raise ValueError(
                "The following keys were missing from WSMan connection "
                "info %s. Got: %s" % (missing, connection_info)
            )

        host = connection_info["ip"]
        port = connection_info.get("port", 5986)
        username = connection_info["username"]
        password = connection_info.get("password")
        cert_pem = connection_info.get("cert_pem")
        cert_key_pem = connection_info.get("cert_key_pem")
        url = "https://%s:%s/wsman" % (host, port)

        LOG.info(
            "Waiting for connectivity on host: %(host)s:%(port)s",
            {"host": host, "port": port},
        )
        utils.wait_for_port_connectivity(host, port)

        conn = cls(timeout)
        conn.connect(
            url=url,
            username=username,
            password=password,
            cert_pem=cert_pem,
            cert_key_pem=cert_key_pem,
        )

        return conn

    def disconnect(self):
        self._protocol = None

    def set_timeout(self, timeout):
        if timeout:
            self._protocol.timeout = timeout
            self._protocol.transport.timeout = timeout

    @utils.retry_on_error(
        terminal_exceptions=[
            winrm_exceptions.InvalidCredentialsError,
            exception.OSMorphingWinRMOperationTimeout,
        ]
    )
    def _exec_command(self, cmd, args=[], timeout=None, sanitizable=True):
        if sanitizable:
            sanitized_cmd = strutils.mask_password("%s %s" % (cmd, " ".join(args)))
        else:
            sanitized_cmd = "***"

        timeout = int(timeout or self._conn_timeout)
        self.set_timeout(timeout)
        shell_id = None
        try:
            shell_id = self._protocol.open_shell(codepage=CODEPAGE_UTF8)
            command_id = self._protocol.run_command(shell_id, cmd, args)
            try:
                (std_out, std_err, exit_code) = self._protocol.get_command_output(
                    shell_id, command_id
                )
            except requests.exceptions.ReadTimeout:
                raise exception.OSMorphingWinRMOperationTimeout(
                    cmd=sanitized_cmd, timeout=timeout
                )
            finally:
                self._protocol.cleanup_command(shell_id, command_id)

            return (std_out, std_err, exit_code)
        except winrm_exceptions.InvalidCredentialsError as ex:
            raise exception.NotAuthorized(
                message="The WinRM connection credentials are invalid. "
                "If you are using a template with a default "
                "pre-baked username/password, please ensure "
                "that you have passed the credentials to the "
                "destination Coriolis plugin you have selected,"
                " either via the Target Environment parameters "
                "set when creating the Migration/Replica, or "
                "by setting it in the destination plugin's "
                "dedicated section of the coriolis.conf "
                "static configuration file."
            ) from ex
        finally:
            if shell_id:
                self._protocol.close_shell(shell_id)

    def exec_command(
        self,
        cmd,
        args=[],
        timeout=None,
        sanitizable=True,
        include_stderr=False,
    ):
        # Our sanitization helpers do not work for base64 encoded commands,
        # in which case we'll avoid logging it so that we won't leak
        # sensitive information.
        if sanitizable:
            sanitized_cmd = strutils.mask_password("%s %s" % (cmd, " ".join(args)))
        else:
            sanitized_cmd = "***"
        LOG.debug("Executing WSMAN command: %s", sanitized_cmd)
        std_out, std_err, exit_code = self._exec_command(
            cmd, args, timeout=timeout, sanitizable=sanitizable
        )

        if exit_code:
            raise exception.WinRMCommandFailed(
                "Command \"%s\" failed with exit code: %s\n"
                "stdout: %s\nstd_err: %s"
                % (sanitized_cmd, exit_code, std_out, std_err),
                exit_code=exit_code,
            )

        if include_stderr:
            return std_out, std_err
        return std_out

    def exec_ps_command(
        self,
        cmd,
        ignore_stdout=False,
        timeout=None,
        include_stderr=False,
    ):
        LOG.debug("Executing PS command: %s", strutils.mask_password(cmd))
        base64_cmd = base64.b64encode(cmd.encode('utf-16le')).decode()
        ret = self.exec_command(
            "powershell.exe",
            [
                "-EncodedCommand",
                base64_cmd,
                "-NonInteractive",
                "-ExecutionPolicy",
                "RemoteSigned",
            ],
            timeout=timeout,
            sanitizable=False,
            include_stderr=include_stderr,
        )
        if include_stderr:
            stdout, stderr = ret
            return stdout[:-2], stderr
        else:
            stdout = ret
            return stdout[:-2]

    def test_path(self, remote_path):
        ret_val = self.exec_ps_command("Test-Path -Path \"%s\"" % remote_path)
        return ret_val == "True"

    def download_file(self, url, remote_path):
        """Download a file from a URL onto the remote Windows host."""
        LOG.debug(f'Downloading: "{url}" to "{remote_path}"')
        try:
            # Nano Server does not have Invoke-WebRequest and additionally
            # this is also faster
            self.exec_ps_command(
                "[Net.ServicePointManager]::SecurityProtocol = "
                "[Net.SecurityProtocolType]::Tls12;"
                "if(!([System.Management.Automation.PSTypeName]"
                "'System.Net.Http.HttpClient').Type) {$assembly = "
                "[System.Reflection.Assembly]::LoadWithPartialName("
                "'System.Net.Http')}; "
                "$httpClient = New-Object System.Net.Http.HttpClient; "
                "$httpClient.DefaultRequestHeaders.UserAgent.ParseAdd("
                f"'{DOWNLOAD_USER_AGENT}'); "
                f"$httpClient.GetStreamAsync('{url}').Result.CopyTo("
                f"(New-Object IO.FileStream '{remote_path}', Create, Write, "
                "None), 1MB)",
                ignore_stdout=True,
            )
        except exception.CoriolisException as ex:
            LOG.trace(utils.get_exception_details())
            raise exception.CoriolisException(
                f"Failed to download file from URL: {url} to path: "
                f"{remote_path}. Please check logs for more details."
            ) from ex

    def write_file(self, remote_path, content):
        self.exec_ps_command(
            "[IO.File]::WriteAllBytes('%s', [Convert]::FromBase64String('%s'))"
            % (remote_path, base64.b64encode(content).decode()),
            ignore_stdout=True,
        )
