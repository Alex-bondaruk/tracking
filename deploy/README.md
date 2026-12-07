# Deployment without Docker

Layout on a server: HAProxy (public) -> several `tracker` instances (localhost) -> RabbitMQ -> `worker` -> ClickHouse.

## Install

```sh
useradd --system --no-create-home --shell /usr/sbin/nologin clicktracker
install -d /opt/click-tracker/bin /etc/click-tracker
install -m 0755 bin/tracker bin/worker /opt/click-tracker/bin/
install -m 0600 deploy/systemd/tracker.env.example /etc/click-tracker/tracker.env   # then edit
install -m 0600 deploy/systemd/worker.env.example  /etc/click-tracker/worker.env    # then edit
install -m 0644 deploy/systemd/*.service /etc/systemd/system/
systemctl daemon-reload
systemctl enable --now click-worker click-tracker@1 click-tracker@2 click-tracker@3
```

The env files hold passwords: keep them `0600`, owned by root (systemd reads them as root).
HAProxy: copy `deploy/haproxy/haproxy.cfg` to `/etc/haproxy/`, put the certificate (certificate + key in one PEM) at `/etc/haproxy/certs/saas-example.pem`, then `haproxy -c -f /etc/haproxy/haproxy.cfg && systemctl reload haproxy`.

## How a restart stays invisible

1. systemd sends `SIGTERM`; the tracker answers `503` on `/readyz` but keeps serving.
2. HAProxy sees two failed checks (about 2 s) and stops sending new requests to that instance.
3. After `TRACKER_DRAIN_DELAY` (5 s) the tracker finishes running requests (up to `TRACKER_SHUTDOWN_TIMEOUT`, 15 s), flushes its buffer to RabbitMQ (clicks still unsent when the timeout ends are lost and logged).
4. `TimeoutStopSec=40s` is longer than the worst case of 5 s (drain) + 15 s (requests) + 15 s (buffer flush), so systemd never kills it mid-shutdown.

Roll out one instance at a time (`systemctl restart click-tracker@1`, then `@2`, ...).

## Instances and ports

`click-tracker@N` listens on `127.0.0.1:808N`. Instance numbers 1-9 only; HAProxy lists instances 1-3, add `server` lines for more. `/healthz` and `/readyz` are not exposed publicly: HAProxy forwards only `/click`.

## Not covered

TLS certificate issuance and renewal, log shipping (journald is used), alert rules, provisioning tools. Supervisor can replace systemd with the same environment variables and stop timeout.
