"""Inspect Raft peer election or safely demonstrate leader failover."""
import argparse
import subprocess
import time

import httpx


RAFT_NODES = {
    "raft1": "http://127.0.0.1:9001",
    "raft2": "http://127.0.0.1:9002",
    "raft3": "http://127.0.0.1:9003",
}


def fetch_statuses(client: httpx.Client) -> dict[str, dict]:
    """Return status for reachable Raft peers and report unavailable peers."""
    statuses = {}
    for node_id, base_url in RAFT_NODES.items():
        try:
            response = client.get(f"{base_url}/raft/status")
            response.raise_for_status()
            status = response.json()
        except httpx.HTTPError:
            continue
        if not isinstance(status, dict):
            raise RuntimeError(f"{node_id} returned an invalid status response")
        statuses[node_id] = status
    return statuses


def wait_for_leader(
    client: httpx.Client,
    timeout: float,
    previous_leader: str | None = None,
) -> tuple[dict[str, dict], str]:
    deadline = time.monotonic() + timeout
    latest: dict[str, dict] = {}
    while time.monotonic() < deadline:
        latest = fetch_statuses(client)
        leaders = [node_id for node_id, status in latest.items() if status.get("role") == "leader"]
        if len(leaders) > 1:
            raise RuntimeError(f"Multiple leaders reported: {', '.join(leaders)}")
        if len(leaders) == 1 and leaders[0] != previous_leader:
            quorum = int(latest[leaders[0]].get("quorum", 2))
            if len(latest) >= quorum:
                return latest, leaders[0]
        time.sleep(0.25)
    print_statuses(latest)
    raise RuntimeError(f"No new leader elected before timeout; last peer status: {latest}")


def print_statuses(statuses: dict[str, dict]) -> None:
    for node_id in RAFT_NODES:
        status = statuses.get(node_id)
        if status is None:
            print(f"{node_id}: unavailable")
            continue
        print(
            f"{node_id}: role={status.get('role')} term={status.get('term')} "
            f"leader={status.get('leader_id') or '-'}"
        )


def run_failover_demo(client: httpx.Client, timeout: float) -> None:
    statuses, leader_id = wait_for_leader(client, timeout)
    print_statuses(statuses)
    print(f"\nStopping current leader {leader_id}...")
    stopped = False
    try:
        subprocess.run(["docker", "stop", leader_id], check=True, capture_output=True, text=True)
        stopped = True
        statuses, new_leader = wait_for_leader(
            client,
            timeout,
            previous_leader=leader_id,
        )
        print(f"New leader elected: {new_leader}")
        print_statuses(statuses)
    finally:
        if stopped:
            subprocess.run(["docker", "start", leader_id], check=True, capture_output=True, text=True)
            print(f"\nRestarted {leader_id}.")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="CloudWeave Raft leader-election demo")
    parser.add_argument("--timeout", type=float, default=15.0, help="Seconds to wait for an election")
    parser.add_argument(
        "--failover",
        action="store_true",
        help="Stop the elected Raft peer, wait for a replacement leader, then restart it",
    )
    args = parser.parse_args(argv)
    if args.timeout <= 0:
        parser.error("--timeout must be greater than zero")
    try:
        with httpx.Client(timeout=1.0) as client:
            if args.failover:
                run_failover_demo(client, args.timeout)
            else:
                statuses, leader_id = wait_for_leader(client, args.timeout)
                print_statuses(statuses)
                print(f"\nCurrent leader: {leader_id}")
        return 0
    except (httpx.HTTPError, subprocess.CalledProcessError, RuntimeError) as exc:
        parser.exit(1, f"Raft demo failed: {exc}\n")


if __name__ == "__main__":
    raise SystemExit(main())
