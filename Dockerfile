FROM python:3.14-slim

ARG UID=1000

RUN set -eux; \
  useradd --create-home --home-dir /dropbox --uid "${UID}" --shell /bin/sh dropbox; \
  apt-get update; \
  apt-get install -y --no-install-recommends gcc libc6-dev libffi-dev; \
  rm -rf /var/lib/apt/lists/*

WORKDIR /src
COPY pyproject.toml LICENSE.txt README.md ./
COPY src ./src

RUN set -eux; \
  python -m pip install --no-cache-dir --upgrade pip; \
  python -m pip install --no-cache-dir .; \
  python -m pip check; \
  rm -rf /src

USER dropbox
VOLUME ["/dropbox"]
WORKDIR /dropbox

CMD ["maestral", "start", "-f"]
