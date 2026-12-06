"""This script automates the process of launching and verifying a Ray cluster using a given
cluster configuration file. It also handles cluster cleanup before and after the
verification process. The script requires one command-line argument: the path to the
cluster configuration file.

Usage:
    python launch_and_verify_cluster.py [--no-config-cache] [--retries NUM_RETRIES]
        [--num-expected-nodes NUM_NODES] [--docker-override DOCKER_OVERRIDE]
        [--wheel-override WHEEL_OVERRIDE]
        <cluster_configuration_file_path>
"""
import argparse
import glob
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
import time
import traceback
from pathlib import Path
from typing import List

import boto3
import botocore
import yaml
from google.cloud import storage

import ray
from ray.autoscaler._private.aws.config import RAY
from ray.autoscaler._private.util import fillout_defaults

# How the provider's default setup command that installs Ray starts.
RAY_INSTALL_COMMAND_PREFIX = "which ray ||"
# Where this job's Ray wheel goes on each node, relative to the home directory.
REMOTE_WHEEL_DIR = "release_test_ray_wheel"


def check_arguments():
    """Check command line arguments and return the cluster configuration file path, the
    number of retries, the number of expected nodes, and the value of the
    --no-config-cache flag.
    """
    parser = argparse.ArgumentParser(description="Launch and verify a Ray cluster")
    parser.add_argument(
        "--no-config-cache",
        action="store_true",
        help="Pass the --no-config-cache flag to Ray CLI commands",
    )
    parser.add_argument(
        "--retries",
        type=int,
        default=3,
        help="Number of retries for verifying Ray is running (default: 3)",
    )
    parser.add_argument(
        "--num-expected-nodes",
        type=int,
        default=1,
        help="Number of nodes for verifying Ray is running (default: 1)",
    )
    parser.add_argument(
        "--docker-override",
        choices=["disable", "latest", "latest-gpu", "nightly", "commit"],
        default="disable",
        help="Override the docker image used for the head node and worker nodes. "
        "Every image has this job's Python version. "
        "Disable will use the default image on the host. "
        "Latest and latest-gpu will use the latest released ray version's CPU "
        "or GPU image. "
        "Nightly will use the nightly built version. "
        "Commit will use the current build's image as long as the commit is on "
        "top of a released ray version.",
    )
    parser.add_argument(
        "--wheel-override",
        type=str,
        default="",
        help=(
            "Override the wheel used for the head node and worker node. "
            "`commit` will use this release test's wheel. "
            "A raw URL will simply just use the wheel at the URL."
        ),
    )
    parser.add_argument(
        "cluster_config", type=str, help="Path to the cluster configuration file"
    )
    args = parser.parse_args()

    return (
        args.cluster_config,
        args.retries,
        args.no_config_cache,
        args.num_expected_nodes,
        args.docker_override,
        args.wheel_override,
    )


def python_image_tag() -> str:
    """Return the Python part of a `rayproject/ray` image tag, like `py310`,
    for the Python that runs this job, which the Ray wheel under test is
    built for."""
    return f"py{sys.version_info.major}{sys.version_info.minor}"


def get_docker_image(docker_override: str):
    """Get the docker image to use for the head node and worker nodes.

    Every image has this job's Python version, so that the Ray wheel under
    test installs on it.

    Args:
        docker_override: The value of the --docker-override flag.

    Returns:
        The docker image to use for the head node and worker nodes, or None if not
        applicable.
    """
    py = python_image_tag()
    if docker_override == "latest":
        return f"rayproject/ray:latest-{py}"
    elif docker_override == "latest-gpu":
        return f"rayproject/ray:latest-{py}-gpu"
    elif docker_override == "nightly":
        return f"rayproject/ray:nightly-{py}"
    elif docker_override == "commit":
        if re.match("^[0-9]+.[0-9]+.[0-9]+$", ray.__version__):
            return f"rayproject/ray:{ray.__version__}.{ray.__commit__[:6]}-{py}"
        else:
            print(
                "Error: docker image is only available for "
                f"release version, but we get: {ray.__version__}"
            )
            sys.exit(1)
    return None


def check_file(file_path: Path):
    """Check if the provided file path is valid and readable.

    Args:
        file_path: The path of the file to check.

    Raises:
        SystemExit: If the file is not readable or does not exist.
    """
    if not file_path.is_file() or not os.access(file_path, os.R_OK):
        print(f"Error: Cannot read cluster configuration file: {file_path}")
        sys.exit(1)


def override_wheels_url(config_yaml, wheel_url):
    setup_commands = config_yaml.get("setup_commands", [])
    setup_commands.append(
        f'pip3 uninstall -y ray && pip3 install -U "ray[default] @ {wheel_url}"'
    )
    config_yaml["setup_commands"] = setup_commands


def find_local_ray_wheel() -> str:
    """Return the path of the wheel this job's Ray was installed from.

    Assumes the wheel is installed in the home directory.

    Returns:
        The path of the wheel.

    Raises:
        SystemExit: No wheel of this job's Ray and Python version is there.
    """
    cp = f"cp{sys.version_info.major}{sys.version_info.minor}"
    pattern = os.path.expanduser(f"~/ray-{ray.__version__}-{cp}-*.whl")
    wheels = glob.glob(pattern)
    if len(wheels) != 1:
        print(
            f"Error: expected one Ray wheel matching {pattern}, found {wheels}. "
            "Was the ray wheel moved from the home directory?"
        )
        sys.exit(1)
    return wheels[0]


def override_wheel_with_local(
    config_yaml: dict, wheel_path: str, files_dir: str
) -> None:
    """Install the given local Ray wheel on every node.

    The provider's default setup commands install Ray from PyPI or the
    nightly wheel when a node has no Ray, so this fills in the defaults and
    replaces that step with installing the given wheel. The node's Python
    must be this job's version, which the wheel is built for.

    Args:
        config_yaml: The cluster config, changed in place.
        wheel_path: The local path of the wheel.
        files_dir: A local directory that lives until the cluster is down.
    """
    wheel_name = os.path.basename(wheel_path)
    local_wheel_dir = os.path.join(files_dir, REMOTE_WHEEL_DIR)
    os.makedirs(local_wheel_dir, exist_ok=True)
    shutil.copy(wheel_path, local_wheel_dir)
    filled_config = fillout_defaults(config_yaml)
    # Drops the default Ray install
    setup_commands = [
        cmd
        for cmd in filled_config.get("setup_commands", [])
        if not cmd.startswith(RAY_INSTALL_COMMAND_PREFIX)
    ]
    # Append the wheel installation instead
    setup_commands.append(
        f"pip uninstall -y ray; "
        f'pip install -U "$HOME/{REMOTE_WHEEL_DIR}/{wheel_name}[default]"'
    )
    config_yaml["setup_commands"] = setup_commands
    file_mounts = config_yaml.get("file_mounts") or {}
    file_mounts[f"~/{REMOTE_WHEEL_DIR}"] = local_wheel_dir
    config_yaml["file_mounts"] = file_mounts


def override_docker_image(config_yaml, docker_image):
    docker_config = config_yaml.get("docker", {})
    docker_config["image"] = docker_image
    docker_config["container_name"] = "ray_container"
    assert docker_config.get("head_image") is None, "Cannot override head_image"
    assert docker_config.get("worker_image") is None, "Cannot override worker_image"
    config_yaml["docker"] = docker_config


def azure_authenticate():
    """Get Azure service principal credentials from AWS Secrets Manager and authenticate."""
    print("======================================")
    print("Getting Azure credentials from AWS Secrets Manager...")

    # Initialize AWS Secrets Manager client
    secrets_client = boto3.client("secretsmanager", region_name="us-west-2")

    # Get service principal credentials
    secret_response = secrets_client.get_secret_value(
        SecretId="azure-service-principal-oss-release"
    )
    secret = secret_response["SecretString"]

    client_id = json.loads(secret)["client_id"]
    tenant_id = json.loads(secret)["tenant_id"]

    # Get certificate
    cert_response = secrets_client.get_secret_value(
        SecretId="azure-service-principal-certificate"
    )
    cert = cert_response["SecretString"]

    # Write certificate to temp file
    tmp_dir = tempfile.mkdtemp()
    cert_path = os.path.join(tmp_dir, "azure_cert.pem")
    with open(cert_path, "w") as f:
        f.write(cert)

    # Login to Azure
    subprocess.check_call(
        [
            "az",
            "login",
            "--service-principal",
            "--username",
            client_id,
            "--certificate",
            cert_path,
            "--tenant",
            tenant_id,
        ]
    )


def download_ssh_key_aws():
    """Download the ssh key from the S3 bucket to the local machine."""
    print("======================================")
    print("Downloading ssh key...")
    # Create a Boto3 client to interact with S3
    s3_client = boto3.client("s3", region_name="us-west-2")

    # Set the name of the S3 bucket and the key to download
    bucket_name = "aws-cluster-launcher-test"
    key_name = "ray-autoscaler_59_us-west-2.pem"

    # Download the key from the S3 bucket to a local file
    local_key_path = os.path.expanduser(f"~/.ssh/{key_name}")
    if not os.path.exists(os.path.dirname(local_key_path)):
        os.makedirs(os.path.dirname(local_key_path))
    s3_client.download_file(bucket_name, key_name, local_key_path)

    # Set permissions on the key file
    os.chmod(local_key_path, 0o400)


def download_ssh_key_gcp():
    """Download the ssh key from the google cloud bucket to the local machine."""
    print("======================================")
    print("Downloading ssh key from GCP...")

    # Initialize the GCP storage client
    client = storage.Client()

    # Set the name of the GCS bucket and the blob (key) to download
    bucket_name = "gcp-cluster-launcher-release-test-ssh-keys"
    key_name = "ray-autoscaler_gcp_us-west1_anyscale-bridge-cd812d38_ubuntu_0.pem"

    # Get the bucket and blob
    bucket = client.get_bucket(bucket_name)
    blob = bucket.get_blob(key_name)

    # Download the blob to a local file
    local_key_path = os.path.expanduser(f"~/.ssh/{key_name}")
    if not os.path.exists(os.path.dirname(local_key_path)):
        os.makedirs(os.path.dirname(local_key_path))
    blob.download_to_filename(local_key_path)

    # Set permissions on the key file
    os.chmod(local_key_path, 0o400)


def cleanup_cluster(config_yaml: dict, cluster_config: Path) -> None:
    """Clean up the cluster using the given cluster configuration file.

    Args:
        config_yaml: The parsed cluster configuration.
        cluster_config: The path of the cluster configuration file.
    """
    print("======================================")
    print("Cleaning up cluster...")

    # We do multiple retries here because sometimes the cluster
    # fails to clean up properly, resulting in a non-zero exit code (e.g.
    # when processes have to be killed forcefully).

    last_error = None
    num_tries = 3
    for i in range(num_tries):
        try:
            env = os.environ.copy()
            env.pop("PYTHONPATH", None)
            subprocess.run(
                ["ray", "down", "-v", "-y", str(cluster_config)],
                check=True,
                capture_output=True,
                env=env,
            )
            cleanup_security_groups(config_yaml)
            # Final success
            return
        except subprocess.CalledProcessError as e:
            print(f"ray down fails[{i+1}/{num_tries}]: ")
            print(e.output.decode("utf-8"))

            # Print full traceback
            traceback.print_exc()

            # Print stdout and stderr from ray down
            print(f"stdout:\n{e.stdout.decode('utf-8')}")
            print(f"stderr:\n{e.stderr.decode('utf-8')}")

            last_error = e

    raise last_error


def cleanup_security_group(ec2_client, id):
    retry = 0
    while retry < 10:
        try:
            ec2_client.delete_security_group(GroupId=id)
            return
        except botocore.exceptions.ClientError as e:
            if e.response["Error"]["Code"] == "DependencyViolation":
                sleep_time = 2**retry
                print(
                    f"Waiting {sleep_time}s for the instance to be terminated before deleting the security group {id}"  # noqa E501
                )
                time.sleep(sleep_time)
                retry += 1
            else:
                print(f"Error deleting security group: {e}")
                return


def ensure_ssh_keys_azure():
    """Ensure that the SSH keys for Azure tests exist, and create them if they don't."""
    print("======================================")
    print("Ensuring Azure SSH keys exist...")
    private_key_path = os.path.expanduser("~/.ssh/ray-autoscaler-tests-ssh-key")
    public_key_path = os.path.expanduser("~/.ssh/ray-autoscaler-tests-ssh-key.pub")

    if os.path.exists(private_key_path) and os.path.exists(public_key_path):
        print("Azure SSH keys already exist.")
        return

    print("Azure SSH keys not found. Creating new keys...")
    ssh_dir = os.path.dirname(private_key_path)
    if not os.path.exists(ssh_dir):
        os.makedirs(ssh_dir, exist_ok=True)

    try:
        subprocess.run(
            [
                "ssh-keygen",
                "-t",
                "rsa",
                "-b",
                "4096",
                "-f",
                private_key_path,
                "-N",
                "",
                "-C",
                "ray-autoscaler-azure",
            ],
            check=True,
            capture_output=True,
        )
        print("Successfully created Azure SSH keys.")
    except subprocess.CalledProcessError as e:
        print("Error creating SSH keys:")
        print(f"stdout:\n{e.stdout.decode('utf-8')}")
        print(f"stderr:\n{e.stderr.decode('utf-8')}")
        sys.exit(1)


def cleanup_security_groups(config):
    provider_type = config.get("provider", {}).get("type")
    if provider_type != "aws":
        return

    try:
        ec2_client = boto3.client("ec2", region_name="us-west-2")
        response = ec2_client.describe_security_groups(
            Filters=[
                {
                    "Name": "tag-key",
                    "Values": [RAY],
                },
                {
                    "Name": "tag:ray-cluster-name",
                    "Values": [config["cluster_name"]],
                },
            ]
        )
        for security_group in response["SecurityGroups"]:
            cleanup_security_group(ec2_client, security_group["GroupId"])
    except Exception as e:
        print(f"Error cleaning up security groups: {e}")


# TEMPORARY (debug branch only): auth diagnostics for the cluster-launcher
# InvalidAuthToken failures. Never reads or prints the token itself.
_DIAG_CONTAINER_SCRIPT = r"""
echo "DIAG|node ray: $(python -c 'import ray; print(ray.__version__, ray.__commit__[:10])' 2>&1 | tail -1)"
echo "DIAG|node user: $(id)"
echo "DIAG|shell env: RAY_AUTH_MODE=${RAY_AUTH_MODE-<unset>} RAY_AUTH_TOKEN=${RAY_AUTH_TOKEN:+<set>} RAY_AUTH_TOKEN_PATH=${RAY_AUTH_TOKEN_PATH-<unset>}"
echo "DIAG|token file: $(stat -c '%U(%u):%G(%g) mode=%a size=%s' ~/.ray/auth_token 2>&1) readable=$(test -r ~/.ray/auth_token && echo yes || echo no)"
echo "DIAG|~/.ray dir: $(stat -c '%U(%u) mode=%a' ~/.ray 2>&1)"
for p in gcs_server raylet; do
  pid=$(pgrep -f "$p" | head -1)
  echo "DIAG|$p env: $(tr '\0' '\n' < /proc/$pid/environ 2>/dev/null | grep -E '^RAY_AUTH_MODE=' || echo 'RAY_AUTH_MODE <unset>')"
done
grep -h -o -E '.{0,30}(PermissionError|auth_token|InvalidAuthToken|[Tt]oken auth|RAY_AUTH_MODE).{0,90}' \
  /tmp/ray/session_latest/logs/monitor* /tmp/ray/session_latest/logs/gcs_server.out \
  /tmp/ray/session_latest/logs/raylet.out /tmp/ray/session_latest/logs/dashboard.log 2>/dev/null \
  | sort | uniq -c | sort -rn | head -6 | sed 's/^/DIAG|head log: /'
check() {
  label=$1; shift
  timeout 90 env "$@" python -c "import ray; ray.init('localhost:6379'); print('NODES', len(ray.nodes()))" > /tmp/diag_client.out 2>&1
  rc=$?
  echo "DIAG|client [$label]: rc=$rc $(grep -o -E "NODES [0-9]+|InvalidAuthToken|RAY_AUTH_MODE is currently '[a-z]+'|PermissionError[^,]{0,80}|No auth token[^.]{0,60}" /tmp/diag_client.out | sort -u | tr '\n' ';')"
}
check "RAY_AUTH_MODE unset" -u RAY_AUTH_MODE
check "RAY_AUTH_MODE=token" RAY_AUTH_MODE=token
"""

_DIAG_HOST_SCRIPT = r"""
echo "DIAG|host user: $(id)"
for f in $(sudo -n find /tmp/ray_tmp_mount -name auth_token 2>/dev/null); do
  echo "DIAG|host token: $f $(sudo -n stat -c '%U(%u):%G(%g) mode=%a' $f)"
done
c=$(docker ps --format '{{.Names}}' 2>/dev/null | head -1)
[ -z "$c" ] && c=$(sudo -n docker ps --format '{{.Names}}' | head -1)
echo "DIAG|container: $c"
(docker inspect -f '{{range .Mounts}}{{println .Source "->" .Destination}}{{end}}' $c 2>/dev/null \
  || sudo -n docker inspect -f '{{range .Mounts}}{{println .Source "->" .Destination}}{{end}}' $c) \
  | grep -E 'auth_token|/\.ray' | sed 's/^/DIAG|bind mount: /'
"""


def _run_diag_script(
    cluster_config: Path, script: str, env: dict, run_env: str = "auto"
) -> List[str]:
    import base64

    encoded = base64.b64encode(script.encode()).decode()
    cmd = [
        "ray",
        "exec",
        "--run-env",
        run_env,
        str(cluster_config),
        f"echo {encoded} | base64 -d | bash",
    ]
    try:
        out = subprocess.run(
            cmd, capture_output=True, env=env, timeout=600, check=False
        )
        text = out.stdout.decode(errors="replace") + out.stderr.decode(errors="replace")
    except Exception as e:  # noqa: BLE001
        return [f"DIAG|diag command failed: {e!r}"]
    lines = [
        line.strip().replace("\r", "")
        for line in text.splitlines()
        if "DIAG|" in line
    ]
    return lines or [f"DIAG|no output from run_env={run_env}: {text[-300:]!r}"]


def collect_auth_diagnostics(
    config_yaml: dict, cluster_config: Path, env: dict
) -> List[str]:
    lines = [
        f"DIAG|ray up CLI ray: {ray.__version__} {ray.__commit__[:10]}",
        f"DIAG|cluster yaml: auth_mode={config_yaml.get('auth_mode', '<unset>')} "
        f"docker image={config_yaml.get('docker', {}).get('image')}",
    ]
    lines += _run_diag_script(cluster_config, _DIAG_CONTAINER_SCRIPT, env)
    if config_yaml.get("docker", {}).get("container_name"):
        lines += _run_diag_script(cluster_config, _DIAG_HOST_SCRIPT, env, "host")
    return lines


def run_ray_commands(
    config_yaml: dict,
    cluster_config: Path,
    retries: int,
    no_config_cache: bool,
    num_expected_nodes: int = 1,
):
    """Run the necessary Ray commands to start a cluster, verify Ray is running, and clean
    up the cluster.

    Args:
        config_yaml: The parsed cluster configuration.
        cluster_config: The path of the cluster configuration file.
        retries: The number of retries for the verification step.
        no_config_cache: Whether to pass the --no-config-cache flag to the ray CLI
            commands.
        num_expected_nodes: The number of nodes that should be running before
            verification is considered successful.
    """
    provider_type = config_yaml.get("provider", {}).get("type")
    if provider_type == "azure":
        azure_authenticate()
    print("======================================")
    print("Starting new cluster...")
    cmd = ["ray", "up", "-v", "-y"]
    if no_config_cache:
        cmd.append("--no-config-cache")
    cmd.append(str(cluster_config))
    env = os.environ.copy()
    env.pop("PYTHONPATH", None)
    try:
        subprocess.run(cmd, check=True, capture_output=True, env=env)
    except subprocess.CalledProcessError as e:
        print(e.output)
        # print stdout and stderr
        print(f"stdout:\n{e.stdout.decode('utf-8')}")
        print(f"stderr:\n{e.stderr.decode('utf-8')}")
        raise e

    print("======================================")
    print("Verifying Ray is running...")

    success = False
    count = 0
    while count < retries:
        try:
            cmd = [
                "ray",
                "exec",
                "-v",
                str(cluster_config),
                (
                    'python -c \'import ray; ray.init("localhost:6379");'
                    + f" assert len(ray.nodes()) >= {num_expected_nodes}'"
                ),
            ]
            if no_config_cache:
                cmd.append("--no-config-cache")
            subprocess.run(cmd, check=True, env=env)
            success = True
            break
        except subprocess.CalledProcessError:
            count += 1
            print(f"Verification failed. Retry attempt {count} of {retries}...")
            time.sleep(60)

    diag_lines = collect_auth_diagnostics(config_yaml, cluster_config, env)

    # The release harness prints the test's results JSON in the Buildkite log
    # when the test passes.
    output_json = os.environ.get("TEST_OUTPUT_JSON")
    if output_json:
        with open(output_json, "w") as f:
            json.dump(
                {f"diag_{i:02d}": line[:400] for i, line in enumerate(diag_lines)},
                f,
            )

    def print_diag():
        # Printed last so it lands in the 100-line tail Buildkite keeps.
        print("=============== AUTH DIAGNOSTICS ===============")
        for line in diag_lines:
            print(line[:400])
        print("================================================")
        sys.stdout.flush()

    if not success:
        print("======================================")
        print(
            f"Error: Verification failed after {retries} attempts. Cleaning up cluster "
            "before exiting..."
        )
        try:
            cleanup_cluster(config_yaml, cluster_config)
        finally:
            print_diag()
        print("======================================")
        print("Exiting script.")
        sys.stdout.flush()
        # Let the job log catch up before the harness reads its tail.
        time.sleep(180)
        sys.exit(1)

    print("======================================")
    print("Ray verification successful.")

    try:
        cleanup_cluster(config_yaml, cluster_config)
    finally:
        print_diag()

    print("======================================")
    print("Finished executing script successfully.")


if __name__ == "__main__":
    (
        cluster_config,
        retries,
        no_config_cache,
        num_expected_nodes,
        docker_override,
        wheel_override,
    ) = check_arguments()
    cluster_config = Path(cluster_config)
    check_file(cluster_config)

    print(f"Using cluster configuration file: {cluster_config}")
    print(f"Number of retries for 'verify ray is running' step: {retries}")
    print(f"Using --no-config-cache flag: {no_config_cache}")
    print(f"Number of expected nodes for 'verify ray is running': {num_expected_nodes}")

    config_yaml = yaml.safe_load(cluster_config.read_text())
    # Make the cluster name unique
    config_yaml["cluster_name"] = (
        config_yaml["cluster_name"] + "-" + str(int(time.time()))
    )

    print("======================================")
    print(f"Overriding docker image...: {docker_override}")
    docker_override_image = get_docker_image(docker_override)
    print(f"Using docker image: {docker_override_image}")
    if docker_override_image:
        override_docker_image(config_yaml, docker_override_image)

    # After the image, as the wheel's setup commands run in its container.
    print("======================================")
    print(f"Overriding ray wheel...: {wheel_override}")
    if wheel_override == "commit":
        wheel_path = find_local_ray_wheel()
        print(f"Using this job's Ray wheel: {wheel_path}")
        # Holds the wheel that is mounted on the nodes. It's in the job's
        # temporary directory, so it's left for the job to clean up.
        override_wheel_with_local(config_yaml, wheel_path, tempfile.mkdtemp())
    elif wheel_override:
        override_wheels_url(config_yaml, wheel_override)

    provider_type = config_yaml.get("provider", {}).get("type")
    config_yaml["provider"]["cache_stopped_nodes"] = False
    if provider_type == "azure":
        ensure_ssh_keys_azure()
    elif provider_type == "aws":
        download_ssh_key_aws()
        config_yaml["provider"].pop("availability_zone", None)
    elif provider_type == "gcp":
        download_ssh_key_gcp()
        # Get the active account email
        account_email = (
            subprocess.run(
                ["gcloud", "config", "get-value", "account"],
                stdout=subprocess.PIPE,
                check=True,
            )
            .stdout.decode("utf-8")
            .strip()
        )
        print("Active account email:", account_email)
        # Get the current project ID
        project_id = (
            subprocess.run(
                ["gcloud", "config", "get-value", "project"],
                stdout=subprocess.PIPE,
                check=True,
            )
            .stdout.decode("utf-8")
            .strip()
        )
        print(
            f"Injecting GCP project '{project_id}' into cluster configuration file..."
        )
        config_yaml["provider"]["project_id"] = project_id
    elif provider_type == "vsphere":
        print("======================================")
        print("VSPHERE provider detected.")
    else:
        print("======================================")
        print("Provider type not recognized. Exiting script.")
        sys.exit(1)

    # Create a new temporary file and dump the updated configuration into it
    with tempfile.NamedTemporaryFile(suffix=".yaml") as temp:
        temp.write(yaml.dump(config_yaml).encode("utf-8"))
        temp.flush()
        cluster_config = Path(temp.name)
        run_ray_commands(
            config_yaml, cluster_config, retries, no_config_cache, num_expected_nodes
        )
