# syntax=docker/dockerfile:1.3-labs

ARG DOCKER_IMAGE_BASE_BUILD=cr.ray.io/rayproject/oss-ci-base_ml-py3.11
FROM $DOCKER_IMAGE_BASE_BUILD

ARG RAY_CI_JAVA_BUILD=
ARG IMAGE_TYPE=base
ARG PYTHON=3.11
ARG PYTHON_DEPSET=python/deplocks/ci/data-$IMAGE_TYPE-ci_depset_py$PYTHON.lock

COPY $PYTHON_DEPSET /home/ray/python_depset.lock

SHELL ["/bin/bash", "-ice"]

RUN <<EOF
#!/bin/bash

set -ex

curl -fsSL https://pgp.mongodb.com/server-8.0.asc | \
  sudo gpg -o /usr/share/keyrings/mongodb-server-8.0.gpg --dearmor
echo "deb [ arch=amd64,arm64 signed-by=/usr/share/keyrings/mongodb-server-8.0.gpg ] \
  https://repo.mongodb.org/apt/ubuntu jammy/mongodb-org/8.0 multiverse" | \
  sudo tee /etc/apt/sources.list.d/mongodb-org-8.0.list
sudo apt-get update
sudo apt-get install -y mongodb-org

if [[ $RAY_CI_JAVA_BUILD == 1 ]]; then
  # These packages increase the image size quite a bit, so we only install them
  # as needed.
  sudo apt-get install -y -qq maven openjdk-8-jre openjdk-8-jdk
  # Ensure Java 8 is the default; Ubuntu 22.04 defaults to Java 11 which
  # breaks Spark's reflective access to DirectByteBuffer.
  if [[ "$(dpkg --print-architecture)" == "arm64" ]]; then
      sudo update-alternatives --set java /usr/lib/jvm/java-8-openjdk-arm64/jre/bin/java
  else
      sudo update-alternatives --set java /usr/lib/jvm/java-8-openjdk-amd64/jre/bin/java
  fi
fi

# Every apt install has to happen above this line. The conda step below puts
# the miniforge lib dir on the system loader path, and conda-forge ffmpeg
# brings its own libdbus. A dpkg postinst that runs after that (e.g. the dbus
# upgrade that openjdk's recommends drag in whenever Ubuntu ships a new dbus)
# resolves dbus-uuidgen against the conda library and fails with
# "version `LIBDBUS_PRIVATE_1.12.20' not found".

# torchcodec (ray.data.read_lerobot's video decoder) dlopens libtorchcodec, which
# links the FFmpeg shared libraries. Ubuntu 22.04's apt ffmpeg is 4.4.2
# (libavutil.so.56) -- too old; torchcodec 0.9 needs ffmpeg 5-8
# (libavutil.so.57-60). Install ffmpeg 7 from conda-forge into the image's
# miniforge env and add its lib dir to the loader path so torchcodec finds it.
conda install -y -c conda-forge "ffmpeg=7.*"
echo "$(conda info --base)/lib" | sudo tee /etc/ld.so.conf.d/conda-ffmpeg.conf > /dev/null
sudo ldconfig

# The conda solve above can remove or downgrade python packages in the
# miniforge env (e.g. exceptiongroup, jinja2) while satisfying ffmpeg's
# constraints, so the depset must be installed after it to keep the env
# matching the lock. --reinstall is required because conda can delete files
# of packages whose dist-info still matches the lock (stale conda-meta
# entries for packages pip previously replaced, e.g. msgpack), which would
# otherwise make uv skip them.
# TODO(elliot-barn): install ffmpeg into a dedicated conda env
# (conda create -n ffmpeg) and point ld.so.conf at that env's lib dir, so the
# solve cannot touch base site-packages at all; then this --reinstall and the
# ordering constraint can go away.
uv pip install -r /home/ray/python_depset.lock --no-deps --system --reinstall --index-strategy unsafe-best-match

if [[ "$IMAGE_TYPE" == "pyarrow-nightly" ]]; then
  uv pip install \
    --system \
    --prerelease allow \
    --extra-index-url https://pypi.fury.io/arrow-nightlies/ \
    --upgrade-package pyarrow \
    pyarrow
fi

# daft caps pyarrow < 26, so the lock resolves at 25.x; force the actual
# latest pyarrow on top for the latest-lane image. The 3.11 image keeps the
# locked 25.x so that the "arrow v25" test lanes still cover pyarrow 25.
if [[ "$IMAGE_TYPE" == "pyarrow-latest" && "$PYTHON" != "3.11" ]]; then
  uv pip install \
    --system \
    --upgrade-package pyarrow \
    "pyarrow==26.0.1"
fi

EOF
