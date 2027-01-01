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
# The uv release that creates a node's Python environment, and where it goes
# on the node. The directory is the test's own, so the installer changes no
# shell profile.
NODE_UV_VERSION = "0.13.4"
NODE_UV_DIR = "$HOME/ray_release_test_uv"
# How the name of every AWS cluster this script launches starts. The instance
# role of the AWS tests can only stop, terminate and tag the instances and
# security groups of a cluster whose name starts with it.
AWS_CLUSTER_NAME_PREFIX = "ray-launcher-test-"
# The instance profile of the AWS tests, which `aws/tests/aws_compute.yaml`
# gives the node that runs this script. The head node of the cluster that the
# script launches gets it too.
AWS_INSTANCE_PROFILE = "ray-cluster-launcher-test"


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


def unique_cluster_name(config_yaml: dict) -> str:
    """Return a name for the cluster that no other run of a test has.

    Args:
        config_yaml: The parsed cluster configuration.

    Returns:
        The configuration's cluster name with the time appended. On AWS it
        also starts with `AWS_CLUSTER_NAME_PREFIX`.
    """
    name = f"{config_yaml['cluster_name']}-{int(time.time())}"
    if config_yaml.get("provider", {}).get("type") == "aws":
        name = AWS_CLUSTER_NAME_PREFIX + name
    return name


def set_aws_head_instance_profile(config_yaml: dict) -> None:
    """Give the head node of an AWS cluster the instance profile of the tests.

    Without an instance profile in the configuration, `ray up` gives the head
    node the provider's default one, `ray-autoscaler-v1`, and creates it when
    it's missing. The role of the node that runs this script can do neither.

    Args:
        config_yaml: The cluster config, changed in place.

    Raises:
        SystemExit: The configuration doesn't define its head node's type.
    """
    head_node_type = fillout_defaults(config_yaml)["head_node_type"]
    node_types = config_yaml.get("available_node_types") or {}
    if head_node_type not in node_types:
        print(
            f"Error: the cluster configuration has to define the head node type "
            f"{head_node_type} under available_node_types, so that the head node "
            f"can get the instance profile {AWS_INSTANCE_PROFILE}."
        )
        sys.exit(1)
    node_config = node_types[head_node_type].setdefault("node_config", {})
    node_config["IamInstanceProfile"] = {"Name": AWS_INSTANCE_PROFILE}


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


def node_python_setup_command() -> str:
    """Return a setup command that gives a node this job's Python version.

    The Ray wheel under test is built for this job's Python, and a node
    image's own Python can be another version: the AWS default AMI's newest
    and the pinned GCP image's are 3.10. The command does nothing when
    `python` on the node, or in its container, already is this job's version.
    Otherwise it installs uv, which downloads a Python of that version into a
    virtual environment, and puts the environment first on the PATH of the
    later commands, which each run in a new shell that sources `~/.bashrc`.
    The environment has pip, which the later commands install with.

    The command can run more than once on a node, after a provider's default
    setup command has put the image's Python first on the PATH again. It then
    only puts the environment it made first again: `uv venv` asks before it
    replaces an environment, which hangs the setup.

    Returns:
        The shell command.
    """
    major, minor = sys.version_info.major, sys.version_info.minor
    env_dir = f"$HOME/ray_release_test_py{major}{minor}"
    return (
        f"python -c 'import sys; "
        f"sys.exit(sys.version_info[:2] != ({major}, {minor}))' 2>/dev/null || "
        f'(([ -x "{env_dir}/bin/python" ] || '
        f"(curl -LsSf https://astral.sh/uv/{NODE_UV_VERSION}/install.sh | "
        f'env UV_UNMANAGED_INSTALL="{NODE_UV_DIR}" sh && '
        f'"{NODE_UV_DIR}/uv" venv --seed --python {major}.{minor} "{env_dir}")) && '
        f"echo 'export PATH=\"{env_dir}/bin:$PATH\"' >> ~/.bashrc)"
    )


def override_wheel_with_local(
    config_yaml: dict, wheel_path: str, files_dir: str
) -> None:
    """Install the given local Ray wheel on every node.

    The provider's default setup commands install Ray from PyPI or the
    nightly wheel when a node has no Ray, so this fills in the defaults and
    replaces that step with installing the given wheel. The wheel is built
    for this job's Python, so a node with another Python first gets an
    environment of this job's version.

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
    # Append the wheel installation instead, on a Python it installs on
    setup_commands.append(node_python_setup_command())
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
    key_name = "ray-autoscaler_60_us-west-2.pem"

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


def print_head_node_diagnostics(cluster_config: Path, env: dict) -> None:
    """Print the head node's view of the cluster and its autoscaler logs.

    They say why a worker node didn't join, and are gone once the cluster is
    cleaned up. A failure to get them is only printed.

    Args:
        cluster_config: The path of the cluster configuration file.
        env: The environment that the other `ray` commands ran with.
    """
    print("======================================")
    print("Head node diagnostics...")
    command = (
        "ray status; "
        "tail -n 200 /tmp/ray/session_latest/logs/monitor*.log "
        "/tmp/ray/session_latest/logs/monitor*.err "
        "/tmp/ray/session_latest/logs/monitor*.out"
    )
    try:
        subprocess.run(
            ["ray", "exec", str(cluster_config), command],
            check=False,
            env=env,
            timeout=300,
        )
    except (OSError, subprocess.SubprocessError) as e:
        print(f"Couldn't get the head node diagnostics: {e}")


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
    env = os.environ.copy()
    env.pop("PYTHONPATH", None)

    # Whatever happens from here on, the cluster is torn down before this returns:
    # `ray up` can fail after it has launched the head node, and nothing else
    # owns that node.
    verified = False
    try:
        print("======================================")
        print("Starting new cluster...")
        cmd = ["ray", "up", "-v", "-y"]
        if no_config_cache:
            cmd.append("--no-config-cache")
        cmd.append(str(cluster_config))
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
                verified = True
                break
            except subprocess.CalledProcessError:
                count += 1
                print(f"Verification failed. Retry attempt {count} of {retries}...")
                time.sleep(60)

        if not verified:
            print("======================================")
            print(
                f"Error: Verification failed after {retries} attempts. Cleaning up "
                "cluster before exiting..."
            )
            print_head_node_diagnostics(cluster_config, env)
            sys.exit(1)

        print("======================================")
        print("Ray verification successful.")
    finally:
        try:
            cleanup_cluster(config_yaml, cluster_config)
        except Exception:
            # A cleanup failure fails a run that was otherwise passing. On a run
            # that already failed, report it and keep the original error.
            if verified:
                raise
            traceback.print_exc()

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
    config_yaml["cluster_name"] = unique_cluster_name(config_yaml)
    print(f"Cluster name: {config_yaml['cluster_name']}")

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
        set_aws_head_instance_profile(config_yaml)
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
