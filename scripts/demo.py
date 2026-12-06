import json
import subprocess
import sys
import time
import urllib.error
import urllib.request
from collections.abc import Callable
from typing import Any

API = "http://localhost:8000"
KEYS = {"acme": "demo-key-acme", "globex": "demo-key-globex", "initech": "demo-key-initech"}
PROJECT = "datastride"


def call(method: str, path: str, tenant: str = "acme", body: Any = None) -> tuple[int, Any]:
    data = None if body is None else json.dumps(body).encode()
    request = urllib.request.Request(
        API + path,
        data=data,
        method=method,
        headers={"X-API-Key": KEYS[tenant], "content-type": "application/json"},
    )
    try:
        with urllib.request.urlopen(request, timeout=10) as response:
            raw = response.read()
            return response.status, json.loads(raw) if raw else None
    except urllib.error.HTTPError as error:
        return error.code, json.loads(error.read() or b"null")


def submit(tenant: str = "acme", **job: Any) -> str:
    status, body = call("POST", "/jobs", tenant, job)
    assert status == 201, (status, body)
    job_id: str = body["id"]
    return job_id


def job(job_id: str, tenant: str = "acme") -> dict[str, Any]:
    status, body = call("GET", f"/jobs/{job_id}", tenant)
    assert status == 200, (status, body)
    found: dict[str, Any] = body
    return found


def wait(what: str, check: Callable[[], Any], timeout: float = 120) -> Any:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        value = check()
        if value:
            return value
        time.sleep(0.5)
    raise SystemExit(f"timed out waiting for {what}")


def show(title: str, value: Any) -> None:
    print(f"  {title}: {json.dumps(value, default=str)}")


def summary(doc: dict[str, Any]) -> dict[str, Any]:
    keys = ("id", "tenant_id", "type", "status", "attempts", "result", "error")
    return {key: doc.get(key) for key in keys}


def worker_holding(job_id: str, token: int = 1) -> str:
    def find() -> str | None:
        logs = subprocess.run(
            ["docker", "compose", "-p", PROJECT, "logs", "worker"],
            capture_output=True,
            text=True,
            check=True,
        ).stdout
        for line in logs.splitlines():
            if f"job {job_id} claimed token={token}" in line:
                return f"{PROJECT}-{line.split('|')[0].strip()}"
        return None

    container: str = wait(f"a worker to claim {job_id}", find, timeout=60)
    return container


def worker_log_lines(job_id: str) -> list[str]:
    logs = subprocess.run(
        ["docker", "compose", "-p", PROJECT, "logs", "worker"],
        capture_output=True,
        text=True,
        check=True,
    ).stdout
    return [line for line in logs.splitlines() if job_id in line]


def routes() -> set[str]:
    with urllib.request.urlopen(API + "/openapi.json", timeout=10) as response:
        paths: dict[str, Any] = json.loads(response.read())["paths"]
    return set(paths)


def normal_run() -> None:
    job_id = submit(type="echo", payload={"hello": "world"})
    print(f"  submitted echo job {job_id}")
    done = wait("success", lambda: (doc := job(job_id))["status"] == "succeeded" and doc)
    show("finished", summary(done))


def killed_worker() -> None:
    job_id = submit(type="sleep", payload={"seconds": 20})
    container = worker_holding(job_id)
    print(f"  {container} claimed {job_id}; sending SIGKILL")
    subprocess.run(["docker", "kill", "-s", "SIGKILL", container], check=True)
    print("  waiting for the lease to expire and another worker to finish it")
    done = wait("recovery", lambda: (doc := job(job_id))["status"] == "succeeded" and doc, 180)
    show("finished", summary(done))
    show("errors", done["errors"])
    subprocess.run(["docker", "start", container], check=True, capture_output=True)
    print(f"  restarted {container}")


def zombie_worker() -> None:
    job_id = submit(type="sleep", payload={"seconds": 10})
    container = worker_holding(job_id)
    print(f"  {container} claimed {job_id} with token 1; freezing it past the lease")
    subprocess.run(["docker", "pause", container], check=True)
    try:
        wait("another worker to take over", lambda: job(job_id)["attempts"] == 2, 120)
        print("  another worker claimed it with token 2")
        wait("success", lambda: job(job_id)["status"] == "succeeded", 120)
    finally:
        subprocess.run(["docker", "unpause", container], check=True)
    print(f"  unfroze {container}; it now tries to finish with token 1")
    wait(
        "the zombie's rejection",
        lambda: any("lease lost" in line for line in worker_log_lines(job_id)),
        60,
    )
    for line in worker_log_lines(job_id):
        print(f"    {line}")
    show("stored", summary(job(job_id)))


def fair_sharing() -> None:
    per_tenant = 150
    before = {tenant: call("GET", "/stats", tenant)[1]["succeeded"] for tenant in KEYS}
    for _ in range(per_tenant):
        for tenant in KEYS:
            submit(tenant, type="sleep", payload={"seconds": 0.2})
    print(f"  {per_tenant} jobs queued for each tenant, interleaved (weights 1, 1, 3)")
    time.sleep(10)
    done = {
        tenant: call("GET", "/stats", tenant)[1]["succeeded"] - before[tenant] for tenant in KEYS
    }
    total = sum(done.values()) or 1
    for tenant, count in done.items():
        print(f"  {tenant:8} {count:3} finished  {100 * count / total:5.1f} %")


def dead_letter_and_replay() -> None:
    job_id = submit(type="fail", payload={"message": "always fails"}, max_attempts=2)
    print(f"  submitted failing job {job_id} with max_attempts=2")
    dead = wait("dead", lambda: (doc := job(job_id))["status"] == "dead" and doc, 120)
    show("dead", summary(dead))
    show("errors", dead["errors"])
    _, dlq = call("GET", "/dlq")
    show("in /dlq", [item["id"] for item in dlq["items"]])
    replay = next((p for p in routes() if p.startswith("/dlq/") and p.endswith("/replay")), None)
    if replay is None:
        print("  replay endpoint not built yet")
        return
    path = replay.replace(replay[replay.index("{") : replay.index("}") + 1], job_id)
    first = call("POST", path)
    second = call("POST", path)
    show("first replay", [first[0], summary(first[1]) if first[0] == 200 else first[1]])
    show("second replay", [second[0], second[1]])


def failed_parent_workflow() -> None:
    if "/workflows" not in routes():
        print("  POST /workflows not built yet")
        return
    loop = {
        "jobs": [
            {"key": "a", "type": "echo", "depends_on": ["c"]},
            {"key": "b", "type": "echo", "depends_on": ["a"]},
            {"key": "c", "type": "echo", "depends_on": ["b"]},
        ]
    }
    status, body = call("POST", "/workflows", body=loop)
    show("workflow with a loop", [status, body])
    workflow = {
        "jobs": [
            {"key": "extract", "type": "fail", "payload": {"permanent": True}},
            {"key": "transform", "type": "echo", "depends_on": ["extract"]},
            {"key": "load", "type": "echo", "depends_on": ["transform"]},
            {"key": "audit", "type": "echo", "depends_on": ["extract"],
             "on_parent_failure": "continue"},
        ]
    }
    status, body = call("POST", "/workflows", body=workflow)
    assert status == 201, (status, body)
    ids = {item["key"]: item["id"] for item in body["jobs"]}
    print("  extract fails permanently; transform and load cancel, audit continues")
    finals = {"succeeded", "dead", "canceled"}
    wait("the workflow to settle", lambda: all(job(i)["status"] in finals for i in ids.values()))
    for key, job_id in ids.items():
        doc = job(job_id)
        show(key, {"status": doc["status"], "canceled_by": doc.get("canceled_by")})


SCENARIOS: dict[str, Callable[[], None]] = {
    "normal": normal_run,
    "kill": killed_worker,
    "zombie": zombie_worker,
    "dlq": dead_letter_and_replay,
    "workflow": failed_parent_workflow,
    "fairness": fair_sharing,
}


def main(names: list[str]) -> None:
    for name in names or list(SCENARIOS):
        print(f"\n== {name}")
        SCENARIOS[name]()


if __name__ == "__main__":
    main(sys.argv[1:])
