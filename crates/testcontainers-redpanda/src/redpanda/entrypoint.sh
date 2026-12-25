#!/usr/bin/env bash
# Starts Redpanda once the module has delivered its configuration, and reports when it is ready.
#
# Redpanda has to advertise the port that Docker maps to it, and that is only known when the container runs. So the
# container waits here until the module has written the configuration to $delivered. That happens again on each start
# of a stopped container, because its port can be another one then.

delivered=/etc/redpanda/testcontainers.new
config=/etc/redpanda/testcontainers
users_created=/etc/redpanda/testcontainers.users-created

log() { echo "testcontainers: $*" >&2; }

# Prints the ready message when Redpanda answers Kafka requests and all users exist. If that fails, it stops the
# container, so that `start()` fails with the log instead of waiting for its timeout.
report_ready() {
    local port output attempt name password mechanism

    # rpk is slow to start, so look for open ports first.
    for port in $(<"$config/ports"); do
        until (: <"/dev/tcp/127.0.0.1/$port") 2>/dev/null; do sleep 0.05; done
    done

    for attempt in {1..50}; do
        output=$(rpk cluster info 2>&1) && break
        if [ "$attempt" = 50 ]; then
            log "Redpanda does not answer Kafka requests: $output"
            return 1
        fi
        sleep 0.1
    done

    if [ ! -e "$users_created" ]; then
        while IFS= read -r name && IFS= read -r password && IFS= read -r mechanism; do
            if ! output=$(rpk security user create --new-password "$password" --mechanism "$mechanism" -- "$name" 2>&1); then
                log "cannot create user $name: $output"
                return 1
            fi
        done <"$config/users"
        touch "$users_created"
    fi

    cat "$config/ready-message"
}

until [ -d "$delivered" ]; do sleep 0.05; done
rm -rf "$config"
mv "$delivered" "$config"
cp "$config/redpanda.yaml" "$config/.bootstrap.yaml" /etc/redpanda/

while IFS= read -r host; do
    if ! getent hosts "$host" >/dev/null; then
        log "the host '$host' of a network listener does not resolve. Attach the container to a network where" \
            "'$host' is its alias or its container name."
        exit 1
    fi
done <"$config/listener-hosts"

{ report_ready || kill $$; } &
exec /entrypoint.sh "$@"
