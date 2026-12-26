# Tracova agent

[![CI](https://github.com/tracova/tracova-agent/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/tracova/tracova-agent/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)

One Docker container that measures a server and sends the numbers to your Tracova project, once a minute.

- **The server:** CPU, memory, disks, network, load
- **Its containers:** CPU, memory, restarts, health
- **What runs in them, if you name it:** Postgres, Redis, Kafka, private health checks, and `/metrics` pages
- **What they write, if you turn it on:** the containers' logs

It sends a small, fixed set of numbers, opens no port, and takes no orders from Tracova. Inside is the [OpenTelemetry Collector](https://opentelemetry.io/docs/collector/) with only the parts this needs.

**Contents:** [Start](#start) · [Settings](#settings) · [What it sends](#what-it-sends) · [Your own metrics](#your-own-metrics) · [Logs](#logs) · [Alerts](#alerts) · [Safety](#safety) · [Troubleshooting](#troubleshooting)

## Start

Create a public key for the agent in Tracova (your project → Settings). Its own key can be revoked without touching your applications.

```bash
docker run -d --name tracova-agent --restart unless-stopped \
  --read-only --cap-drop ALL --security-opt no-new-privileges --memory 256m \
  -v /:/host:ro \
  -v /var/run/docker.sock:/var/run/docker.sock:ro \
  -e TRACOVA_URL=https://your-tracova-address \
  -e TRACOVA_KEY=your-public-key \
  ghcr.io/tracova/agent:0.1.0
```

Or with Compose:

```yaml
services:
  tracova-agent:
    image: ghcr.io/tracova/agent:0.1.0
    restart: unless-stopped
    read_only: true
    cap_drop: [ALL]
    security_opt: ["no-new-privileges:true"]
    mem_limit: 256m
    volumes:
      - /:/host:ro
      - /var/run/docker.sock:/var/run/docker.sock:ro
    environment:
      TRACOVA_URL: https://your-tracova-address
      TRACOVA_KEY: ${TRACOVA_KEY}
```

`docker logs tracova-agent` says what is on, what is off and why, and whether Tracova accepted the key. The numbers appear under **Metrics** within two minutes.

## Settings

Only the first two are required. Everything you don't name stays off.

| Setting | |
|---|---|
| `TRACOVA_URL` | Tracova's address |
| `TRACOVA_KEY` | A public key of the project |
| `TRACOVA_ENVIRONMENT` | `production` unless you say otherwise |
| `TRACOVA_HOST_NAME` | The server's name in Tracova. Default: its own |
| `DOCKER_HOST` | A [socket proxy](#safety), like `tcp://docker-proxy:2375`, in place of the mounted socket |
| `POSTGRES_URL` | `postgres://user:password@host:5432/database`. The user needs the role `pg_monitor`. `?sslmode=require` encrypts |
| `REDIS_URL` | `redis://:password@host:6379`, or `rediss://` with TLS |
| `KAFKA_BROKERS` | `host:9092, host:9092`. With sign-in: `KAFKA_USERNAME`, `KAFKA_PASSWORD`, `KAFKA_MECHANISM` (default `SCRAM-SHA-512`), `KAFKA_TLS=on` |
| `HEALTH_CHECKS` | `api=http://api:8080/health, web=http://web/`: private addresses, asked from inside |
| `SCRAPE_TARGETS`, `SCRAPE_KEEP` | [Your own metrics](#your-own-metrics) |
| `LOGS=on`, `LOGS_ONLY`, `LOGS_SKIP`, `LOGS_PER_MINUTE` | [Logs](#logs) |

- **Secrets from files:** `TRACOVA_KEY_FILE`, `POSTGRES_URL_FILE`, `REDIS_URL_FILE` and `KAFKA_PASSWORD_FILE` name a file that holds the value.
- **Special characters** in a password inside an address must be escaped: `@` is `%40`.
- To reach other containers by name, put the agent in their network (`--network`).
- An address that is open to the internet is better watched by an uptime monitor in Tracova: it also notices when the whole server is gone.

## What it sends

Every number has the `host.name` of the server and a `service`: `tracova-agent` for the server and its containers, `postgres`, `redis` and `kafka`, or the name you gave.

| Source | Metrics |
|---|---|
| Server | `system.cpu.utilization`, `system.memory.utilization`, `system.memory.limit`, `system.filesystem.utilization` by `mountpoint`, `system.disk.io` and `system.network.io` by `direction`, `system.cpu.load_average.1m`, `system.uptime` |
| Containers, by `container.name` | `container.cpu.utilization`, `container.memory.usage.total`, `container.memory.percent`, `container.restarts`, `container.uptime`, and `container.state.health.status` (1 when unhealthy) for those with a health check |
| Postgres | `postgresql.backends`, `postgresql.connection.max`, `postgresql.db_size`, `postgresql.deadlocks` |
| Redis | `redis.memory.used`, `redis.maxmemory`, `redis.keys.evicted`, `redis.clients.connected` |
| Kafka | `kafka.brokers`, `kafka.consumer_group.lag_sum` by `group` |
| Health checks | `httpcheck.status` (1 when the answer was 2xx, else 0), `httpcheck.duration` |

A server makes about 10 series and a container 5 or 6. One series is about 43,000 data points a month, so a server with ten containers uses about 3 million.

## Your own metrics

If your applications already have a `/metrics` page for Prometheus, the agent can read it. The name becomes the service.

```bash
-e SCRAPE_TARGETS="orders=orders:9090, billing=billing:9090" \
-e SCRAPE_KEEP="orders_placed, http_request_duration_seconds, queue_*"
```

- **`SCRAPE_KEEP` is required.** A page often has hundreds of series, and each one counts towards your quota. `*` at the end matches the rest of a name.
- Name a histogram once, without `_bucket`, `_sum` or `_count`.
- `up` is always sent: 1 when the page answered, else 0.
- **Start counters at zero.** A page in text form doesn't say when a counter began, so the first value of a new one is taken as its starting point. A counter that appears for the first time as 1 shows its first increase at 2.
- Summaries (`quantile="0.99"`) are left out, because they can't be added up across servers. Use histograms.

## Logs

Off unless you turn them on. The agent then sends what your containers write, except its own lines.

```bash
-e LOGS=on \
-e LOGS_ONLY="shop-*, billing" \
-e LOGS_SKIP="shop-db"
```

| Setting | |
|---|---|
| `LOGS_ONLY` | Only these. Names of containers, or of their services in Compose or Swarm. `*` at the end matches the rest of a name |
| `LOGS_SKIP` | Not these. It wins over `LOGS_ONLY` |
| `LOGS_PER_MINUTE` | At most this many entries a minute from one container. Default 300. One entry then says how many were left out |

> **Look at what your containers write before you turn this on.** Applications sometimes print passwords, tokens or personal data. Tracova removes what it recognises before it stores a line, but it can't recognise everything.

- **They use up a quota quickly.** A container that writes 300 lines of 200 bytes every minute makes about 2.6 GB a month. Begin with `LOGS_ONLY`.
- **Level, message and trace** are read from JSON lines, and the level and trace also from usual text formats. A line with a trace opens that trace in Tracova.
- **A stack trace is one entry**, with the line it follows.
- The service is the container's name in Compose or Swarm, else its own name.
- **Docker keeps the place.** While Tracova can't be reached the agent waits and then goes on where it was, as far as Docker still has the log. An entry that Tracova refuses for an hour is given up.
- When the agent itself starts, it begins with new lines: nothing is sent twice, and what was written while it was away is not sent.
- Containers with the log driver `none`, or one that Docker can't read back, are left out; the agent says so once.
- Docker needs no other mount for this. A [socket proxy](#safety) with `CONTAINERS: 1` is enough.

## Alerts

In Tracova: **Alert rules → New rule → A metric you send**. Good first rules:

| Watch | Rule |
|---|---|
| Disk filling up | `system.filesystem.utilization` (highest) of each `host.name` above 0.8 |
| Memory | `system.memory.utilization` (lowest) of each `host.name` above 0.9 over 10 min |
| A container that keeps restarting | `container.restarts` (increase) of each `container.name` above 2 over 15 min |
| An unhealthy container | `container.state.health.status` (lowest) of each `container.name` above 0 over 5 min |
| A container that is gone | **Something went silent**: `container.uptime` of each `container.name` for 5 min |
| A server that is gone | **Something went silent**: `system.uptime` of each `host.name` for 5 min |

## Safety

- **Docker's socket is close to root access, even mounted `:ro`.** Whoever takes over a program that holds it can start containers on the server. The agent only reads. To be sure, leave out the mount and use a socket proxy that allows reading only:

  ```yaml
    docker-proxy:
      image: tecnativa/docker-socket-proxy
      environment: { CONTAINERS: 1 }
      volumes: ["/var/run/docker.sock:/var/run/docker.sock:ro"]
    tracova-agent:
      environment: { DOCKER_HOST: tcp://docker-proxy:2375 }
  ```

- `/:/host:ro` lets the agent read the server's files. It uses the disks' sizes, `/proc` and the host name. Where disks come and go while it runs, write `/:/host:ro,rslave`, so that it sees new ones and lets go of old ones. Docker Desktop refuses that.
- The agent runs as root without any capability, because the socket and those files belong to root.
- Keys and passwords stay in memory and are never logged. An error names the setting, not its value.

## Troubleshooting

| You see | Do |
|---|---|
| `Tracova refused the key` | Take a public key of the project. A new one works after a few seconds |
| `Tracova can't be reached right now` | Check `TRACOVA_URL` from the server: `curl -I <address>`. The agent keeps trying, and holds up to 50,000 points |
| `off  server` although `/` is mounted | Mount it at `/host`, exactly |
| `Docker does not answer` | The agent waited 30 seconds and went on without the containers. Check the socket or `DOCKER_HOST`, then restart it |
| `off  applications` | Set `SCRAPE_KEEP` too |
| `the log of a container can't be read` | Its log driver keeps nothing for Docker to read back. `json-file`, `local` and `journald` do |
| Another container can't be reached | Put the agent in its network |
| `INGEST_QUOTA_EXCEEDED` | Your plan's data points or logs for this month are used up. Name fewer metrics in `SCRAPE_KEEP`, or fewer containers in `LOGS_ONLY` |

Docker Desktop on a Mac or Windows shows the numbers of its virtual machine, not of your computer.
