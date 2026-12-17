FROM ubuntu:26.04

ARG TASKQ_USER=taskq
ARG TASKQ_UID=1000
ARG TASKQ_GID=1000
ARG TASKQ_HOME_DIR=/home/taskq

ENV DEBIAN_FRONTEND=noninteractive PYTHONUNBUFFERED=1 LANG=C.UTF-8

RUN apt-get update \
 && apt-get install -y --no-install-recommends python3 python3-yaml git openssh-client rsync procps util-linux coreutils \
      tar curl ca-certificates tzdata \
 && rm -rf /var/lib/apt/lists/*

RUN set -eu; for u in $(getent passwd "$TASKQ_UID" | cut -d: -f1); do userdel -r "$u" 2>/dev/null || userdel "$u"; done; \
    for g in $(getent group "$TASKQ_GID" | cut -d: -f1); do groupdel "$g"; done; \
    groupadd -g "$TASKQ_GID" "$TASKQ_USER"; mkdir -p "$(dirname "$TASKQ_HOME_DIR")"; \
    useradd -u "$TASKQ_UID" -g "$TASKQ_GID" -d "$TASKQ_HOME_DIR" -m -s /bin/bash "$TASKQ_USER"

COPY entry.sh /usr/local/bin/taskq-hub
RUN chmod 755 /usr/local/bin/taskq-hub && ln -s taskq-hub /usr/local/bin/taskq

USER $TASKQ_UID:$TASKQ_GID
WORKDIR $TASKQ_HOME_DIR
ENV PATH=/usr/local/bin:$TASKQ_HOME_DIR/.local/bin:/usr/bin:/bin

HEALTHCHECK --interval=60s --timeout=30s --start-period=15m --retries=3 CMD ["taskq-hub", "check"]
ENTRYPOINT ["taskq-hub"]
CMD ["run"]
