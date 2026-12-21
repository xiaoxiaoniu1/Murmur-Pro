"""Run only against a new, disposable local Compose project, never an existing installation."""

import concurrent.futures
import json
import math
import os
from pathlib import Path
import secrets
import subprocess
import time
import urllib.error
import urllib.request

project = "pulsefeed-drill-" + secrets.token_hex(6)
env = dict(os.environ, COMPOSE_PROJECT_NAME=project, PULSEFEED_IMAGE=project + ":local",
           API="2", WORKER="1", IP_BURST="500", USER_BURST="500",
           AI_ENDPOINT="", AI_MODEL="", AI_API_KEY="")
# Keep unrelated .env files, remote Compose projects and HTTP proxies out of the drill.
for key in ("COMPOSE_FILE", "COMPOSE_PROFILES", "COMPOSE_ENV_FILES"):
    env.pop(key, None)
env["COMPOSE_DISABLE_ENV_FILE"] = "1"
http = urllib.request.build_opener(urllib.request.ProxyHandler({}))


def compose(*args, capture=False):
    cmd = ["docker", "compose", "-p", project, "-f", "docker-compose.yml", *args]
    return subprocess.run(cmd, env=env, check=True, text=True,
                          stdout=subprocess.PIPE if capture else None).stdout


def sql(query, database="pulsefeed"):
    return compose("exec", "-T", "postgres", "psql", "-U", "pulsefeed", "-d", database,
                   "-v", "ON_ERROR_STOP=1", "-Atc", query, capture=True).strip()


def check(ok, message):
    if not ok:
        raise RuntimeError(message)


def wait_for(label, probe, seconds=45):
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        try:
            if probe():
                print("PASS", label, flush=True)
                return
        except (OSError, urllib.error.URLError):
            pass
        time.sleep(0.5)
    raise RuntimeError("timed out: " + label)


def api(path, token="", body=None, status=200):
    headers = {"Content-Type": "application/json"}
    if token:
        headers["Authorization"] = "Bearer " + token
    data = None if body is None else json.dumps(body).encode()
    request = urllib.request.Request("http://127.0.0.1:18088/api" + path, data, headers)
    with http.open(request, timeout=10) as response:
        check(response.status == status, f"{path} returned {response.status}")
        return json.loads(response.read() or b"{}"), response.headers.get("X-Trace-ID")


def trace_has(trace_id, operation):
    check(bool(trace_id), "no trace id on response")
    with http.open("http://127.0.0.1:26686/api/traces/" + trace_id, timeout=5) as response:
        data = json.load(response)["data"]
    for trace in data or []:
        spans = trace["spans"]
        parents = {s["spanID"] for s in spans
                   if trace["processes"][s["processID"]]["serviceName"] == "pulsefeed-api"}
        if any(s["operationName"] == operation and
               trace["processes"][s["processID"]]["serviceName"] == "pulsefeed-worker"
               and any(r["spanID"] in parents for r in s["references"] or [])
               for s in spans):
            return True
    return False


def exercise():
    with http.open("http://127.0.0.1:18088/studio", timeout=5) as response:
        check(b'id="root"' in response.read(), "Studio bundle missing")
    def signup(name):
        return api("/users", body={"handle": name, "password": secrets.token_urlsafe(24)}, status=201)[0]["token"]
    writer, reader = signup("writer"), signup("reader")
    api("/users/writer/follow", reader, {}, 204)
    api("/feed", reader)
    api("/posts", writer, {"body": "first"}, 201)
    draft = api("/drafts", writer, {"body": "second"}, 201)[0]
    path = "/drafts/%d/publish" % draft["id"]
    post, pub_trace = api(path, writer, {"version": 1}, 201)
    check(api(path, writer, {"version": 1})[0]["id"] == post["id"], "duplicate publish")
    def feed_ok():
        feed = api("/feed?limit=1", reader)[0]
        return [p["id"] for p in feed["posts"]] == [post["id"]] and feed["next_cursor"] == post["id"]
    wait_for("fanout and pagination", lambda: sql("select count(*) from jobs") == "0" and feed_ok())
    wait_for("HTTP -> PostgreSQL job -> worker", lambda: trace_has(pub_trace, "jobs.consume"))

    def request(_):
        start = time.perf_counter()
        try:
            if feed_ok():
                return 1000 * (time.perf_counter() - start)
        except OSError:
            pass
        return None

    start = time.perf_counter()
    with concurrent.futures.ThreadPoolExecutor(max_workers=8) as pool:
        samples = list(pool.map(request, range(200)))
    elapsed = time.perf_counter() - start
    times = sorted(t for t in samples if t is not None)
    stats = {"requests": len(samples), "concurrency": 8, "errors": len(samples)-len(times),
             "rps": round(len(times)/elapsed, 1)}
    for pct in (50, 95, 99):
        stats[f"p{pct}_ms"] = round(times[math.ceil(len(times)*pct/100)-1], 2) if times else None
    print("FEED", json.dumps(stats), flush=True)
    check(stats["errors"] == 0 and stats["p95_ms"] < 1000, "feed load check failed")

    compose("stop", "redis")
    check(feed_ok(), "unavailable Redis must fall back to PostgreSQL")
    compose("up", "-d", "--wait", "redis")
    wait_for("Redis restart and repopulation", lambda: feed_ok() and
             compose("exec", "-T", "redis", "redis-cli", "zcard", "pulsefeed:timeline:2", capture=True).strip() == "3")

    compose("stop", "rabbitmq")
    like = "/posts/%d/like" % post["id"]
    _, like_trace = api(like, reader, {}, 204)
    api(like, reader, {}, 204)
    check(sql("select count(*) from like_outbox where processed_at is null") == "1", "missing durable event")
    compose("restart", "worker")
    compose("up", "-d", "--wait", "rabbitmq")
    wait_for("outbox replay after broker outage and worker restart",
             lambda: sql("select count(*) from like_outbox where processed_at is not null") == "1", 90)
    notes = api("/notifications", writer)[0]["notifications"]
    check(len(notes) == 1 and notes[0]["post_id"] == post["id"], "notification not unique")
    wait_for("HTTP -> RabbitMQ -> worker", lambda: trace_has(like_trace, "rabbitmq.consume"))

    # The custom archive is produced and consumed inside the disposable server.
    compose("exec", "-T", "postgres", "sh", "-ec",
            "pg_dump -U pulsefeed -Fc -d pulsefeed -f /tmp/pulsefeed.dump && "
            "createdb -U pulsefeed restored && "
            "pg_restore --exit-on-error -U pulsefeed -d restored /tmp/pulsefeed.dump")
    counts = """select (select count(*) from posts), (select count(*) from notifications),
      (select count(*) from drafts d join posts p on d.published_post_id=p.id and d.body=p.body),
      (select count(*) from like_outbox where processed_at is not null)"""
    check(sql(counts) == sql(counts, "restored") == "2|1|1|1", "backup restore mismatch")
    print("PASS backup and restore", flush=True)


if __name__ == "__main__":
    check(Path("web/dist/index.html").is_file(), "Build the web client with make web first")
    endpoint = subprocess.check_output(["docker", "context", "inspect", "--format",
                                        "{{.Endpoints.docker.Host}}"], env=env, text=True).strip()
    check(env.get("DOCKER_HOST", endpoint).startswith("unix://"), "local Docker socket required")
    print("Temporary project:", project, flush=True)
    try:
        compose("build", "api")
        subprocess.run(["make", "lab"], env=env, check=True)
        compose("up", "-d", "--wait", "--wait-timeout", "240", "nginx", "worker", "rabbitmq", "jaeger")
        exercise()
    finally:
        compose("--profile", "lab", "down", "--volumes", "--remove-orphans")
