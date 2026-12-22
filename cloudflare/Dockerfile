# What the commands of an agent find. Add the packages that your agents often need: they cannot
# use `apt`, and each machine installs its own copy of what it gets with `pip`.
#
# A machine needs `sh`, `timeout`, `find`, `tar`, `gzip` and the folder /work of the user 1000.
FROM python:3.13-slim-trixie
RUN apt-get update \
 && apt-get install -y --no-install-recommends ca-certificates curl git jq ripgrep \
 && rm -rf /var/lib/apt/lists/* \
 && useradd --uid 1000 --home-dir /work agent \
 && install -d -o 1000 -g 1000 /work
ENV PATH=/work/.local/bin:/usr/local/bin:/usr/bin:/bin
WORKDIR /work
