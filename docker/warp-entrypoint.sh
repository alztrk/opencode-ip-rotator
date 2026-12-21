#!/bin/bash
# Start WARP inside the rotator container, register/connect, then run the
# Rust rotator service (HTTP control API on port 8001 by default).
mkdir -p /app/data
service dbus start
warp-svc &
sleep 3
for _ in 1 2 3 4 5; do
    warp-cli --accept-tos registration new && break
    sleep 2
done
warp-cli --accept-tos mode warp
warp-cli --accept-tos connect
sleep 3
exec opencode-ip-rotator rotator
