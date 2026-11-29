FROM ubuntu:26.04

ARG TASKQ_USER=taskq
ARG TASKQ_UID=1000
ARG TASKQ_GID=1000
ARG PUEUE_VERSION=v4.0.4
ARG PUEUE_SHA256=c1b10d7e4e62211075ddd0e1dc3e8cbfc5a43d662cb3be7402a28504e23fcb51
ARG PUEUED_SHA256=5afeff6adbafb909e8d54e2caff158e6966c2adffa2c09e60fd631cc51b60390

ENV DEBIAN_FRONTEND=noninteractive PYTHONUNBUFFERED=1 LANG=C.UTF-8

RUN apt-get update \
 && apt-get install -y --no-install-recommends python3 python3-yaml git openssh-client rsync procps util-linux coreutils \
      tar curl ca-certificates tzdata \
 && rm -rf /var/lib/apt/lists/*

RUN set -eu; for b in pueue:$PUEUE_SHA256 pueued:$PUEUED_SHA256; do \
      n=${b%%:*}; curl -fsSL -o /usr/local/bin/$n \
        "https://github.com/Nukesor/pueue/releases/download/$PUEUE_VERSION/$n-x86_64-unknown-linux-musl"; \
      echo "${b#*:}  /usr/local/bin/$n" | sha256sum -c -; chmod 755 /usr/local/bin/$n; done

RUN set -eu; for u in $(getent passwd "$TASKQ_UID" | cut -d: -f1); do userdel -r "$u" 2>/dev/null || userdel "$u"; done; \
    for g in $(getent group "$TASKQ_GID" | cut -d: -f1); do groupdel "$g"; done; \
    groupadd -g "$TASKQ_GID" "$TASKQ_USER"; \
    useradd -u "$TASKQ_UID" -g "$TASKQ_GID" -d "/home/$TASKQ_USER" -m -s /bin/bash "$TASKQ_USER"

COPY entry.sh /usr/local/bin/taskq-hub
RUN chmod 755 /usr/local/bin/taskq-hub

USER $TASKQ_UID:$TASKQ_GID
WORKDIR /home/$TASKQ_USER
ENV PATH=/home/$TASKQ_USER/.local/bin:/usr/local/bin:/usr/bin:/bin

HEALTHCHECK --interval=60s --timeout=30s --start-period=15m --retries=3 CMD ["taskq-hub", "check"]
ENTRYPOINT ["taskq-hub"]
CMD ["run"]
