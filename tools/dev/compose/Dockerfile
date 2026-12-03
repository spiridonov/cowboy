# The image of every service of compose.yaml: the cowboy binary and the Monstera admin CLI, both built by build.sh.
FROM alpine:3.22

RUN adduser -D -u 10001 cowboy \
 && mkdir -p /data /objects /config \
 && chown cowboy /data /objects /config

COPY bin/cowboy bin/monstera /usr/local/bin/
COPY cluster-config.sh bootstrap.sh /usr/local/bin/

USER cowboy
ENTRYPOINT ["cowboy"]
