FROM python:3.13-slim-trixie
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates curl git ripgrep zstd

ARG GVISOR=20261221.0 CLAUDE=2.1.356
RUN cd /tmp \
 && curl -fsSLO "https://storage.googleapis.com/gvisor/releases/release/${GVISOR}/$(uname -m)/gvisor.tar.zstd" \
 && curl -fsSL "https://storage.googleapis.com/gvisor/releases/release/${GVISOR}/$(uname -m)/gvisor.tar.zstd.sha512" | sha512sum -c \
 && tar -C /usr/local/bin -xf gvisor.tar.zstd && rm gvisor.tar.zstd
RUN curl -fsSL https://claude.ai/install.sh | bash -s "${CLAUDE}" \
 && mv "$(realpath ~/.local/bin/claude)" /usr/local/bin/claude && rm -rf ~/.local ~/.claude*

RUN pip install --no-cache-dir 'fronta>=0.7,<0.8'
RUN useradd --uid 1000 worker && install -d -o worker /srv/chats
USER worker
WORKDIR /app
COPY agent.py .
CMD ["sh", "-c", "python agent.py init && exec fronta worker agent:worker"]
