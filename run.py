import argparse
import os
import random
import time
import json
from dataclasses import dataclass
from typing import List, Dict, Any
import pandas as pd
import ray

# ---------------------------------------------------
# Data Structures
# ---------------------------------------------------

@dataclass
class ZoneSnapshot:
    zone_id: int
    tick_id: int
    actual_demand: int
    baseline_avg: float


@dataclass
class ScoringResult:
    zone_id: int
    tick_id: int
    decision: str
    latency_s: float


# ---------------------------------------------------
# Ray Remote Task (Scoring Task)
# ---------------------------------------------------

@ray.remote(num_cpus=0.5, max_retries=3)
def run_scoring_task(snapshot: ZoneSnapshot,
                     is_async: bool,
                     actor_ref=None,
                     slow_zone_fraction: float = 0.0,
                     slow_zone_sleep_s: float = 0.0,
                     seed: int = 42):

    start_time = time.time()

    # Deterministic skew (important for reproducibility)
    rnd = random.Random(seed + snapshot.zone_id * 100000 + snapshot.tick_id)

    if slow_zone_fraction > 0 and rnd.random() < slow_zone_fraction:
        time.sleep(slow_zone_sleep_s)

    decision = "NEED" if snapshot.actual_demand > snapshot.baseline_avg else "OK"

    latency = time.time() - start_time

    if is_async:
        actor_ref.report_decision.remote(snapshot.tick_id, decision, latency)
        return None
    else:
        return ScoringResult(
            zone_id=snapshot.zone_id,
            tick_id=snapshot.tick_id,
            decision=decision,
            latency_s=latency
        )


# ---------------------------------------------------
# Ray Actor (ZoneActor)
# ---------------------------------------------------

@ray.remote
class ZoneActor:
    def __init__(self, zone_id: int, zone_df: pd.DataFrame, baseline_df: pd.DataFrame, fallback_policy: str):
        self.zone_id = zone_id
        self.fallback_policy = fallback_policy

        self.zone_df = zone_df.set_index("tick")["actual_demand"].to_dict()
        self.baseline_lookup = baseline_df.set_index(['day_of_week', 'hour'])['avg_demand'].to_dict()

        self.current_tick_id = -1
        self.closed_ticks = set()

        self.history = {}
        self.latencies = {}

        self.metrics = {
            "late_reports_ignored": 0,
            "duplicate_reports_ignored": 0,
            "fallbacks_used": 0
        }

    def next_snapshot(self, tick_id: int, tick_ts: str) -> ZoneSnapshot:
        ts = pd.to_datetime(tick_ts)

        demand = self.zone_df.get(ts, 0)
        baseline = self.baseline_lookup.get((ts.dayofweek, ts.hour), 0.0)

        return ZoneSnapshot(
            zone_id=self.zone_id,
            tick_id=tick_id,
            actual_demand=demand,
            baseline_avg=baseline
        )

    def set_active_tick(self, tick_id: int):
        self.current_tick_id = tick_id

    def report_decision(self, tick_id: int, decision: str, latency_s: float):

        if tick_id < self.current_tick_id or tick_id in self.closed_ticks:
            self.metrics["late_reports_ignored"] += 1
            return

        if tick_id in self.history:
            self.metrics["duplicate_reports_ignored"] += 1
            return

        self.history[tick_id] = decision
        self.latencies[tick_id] = latency_s

    def commit_blocking_decision(self, tick_id: int, decision: str, latency_s: float):
        if tick_id in self.history:
            return
        self.history[tick_id] = decision
        self.latencies[tick_id] = latency_s

    def has_decision(self, tick_id: int) -> bool:
        return tick_id in self.history

    def finalize_tick(self, tick_id: int):
        if tick_id in self.closed_ticks:
            return

        if tick_id not in self.history:
            self.metrics["fallbacks_used"] += 1

            if self.fallback_policy == "always_previous":
                prev = self.history.get(tick_id - 1, "OK")
                self.history[tick_id] = prev
                self.latencies[tick_id] = 0.0

        self.closed_ticks.add(tick_id)

    def get_state_and_metrics(self):
        return {
            "zone_id": self.zone_id,
            "history": self.history,
            "latencies": self.latencies,
            "metrics": self.metrics
        }


# ---------------------------------------------------
# Blocking execution
# ---------------------------------------------------

def run_blocking(actors, ticks, args):
    tick_latencies = []

    for tick_id, tick_ts in enumerate(ticks):
        start = time.time()

        ray.get([a.set_active_tick.remote(tick_id) for a in actors.values()])

        tasks = []

        for zone_id, actor in actors.items():
            snapshot = ray.get(actor.next_snapshot.remote(tick_id, str(tick_ts)))

            tasks.append(run_scoring_task.remote(
                snapshot,
                is_async=False,
                slow_zone_fraction=args.slow_zone_fraction,
                slow_zone_sleep_s=args.slow_zone_sleep_s,
                seed=args.seed
            ))

        results = ray.get(tasks)

        for res in results:
            actors[res.zone_id].commit_blocking_decision.remote(
                res.tick_id, res.decision, res.latency_s
            )

        ray.get([a.finalize_tick.remote(tick_id) for a in actors.values()])

        tick_latencies.append(time.time() - start)

    return tick_latencies


# ---------------------------------------------------
# Async execution
# ---------------------------------------------------

def run_async(actors, ticks, args):
    tick_latencies = []
    inflight = []

    total_zones = len(actors)

    for tick_id, tick_ts in enumerate(ticks):
        start = time.time()

        ray.get([a.set_active_tick.remote(tick_id) for a in actors.values()])

        for zone_id, actor in actors.items():

            if len(inflight) >= args.max_inflight_zones:
                ready, inflight = ray.wait(inflight, num_returns=1)

            snapshot = ray.get(actor.next_snapshot.remote(tick_id, str(tick_ts)))

            ref = run_scoring_task.remote(
                snapshot,
                is_async=True,
                actor_ref=actor,
                slow_zone_fraction=args.slow_zone_fraction,
                slow_zone_sleep_s=args.slow_zone_sleep_s,
                seed=args.seed
            )

            inflight.append(ref)

        # Partial readiness policy
        while True:
            elapsed = time.time() - start

            ready_flags = ray.get([
                actor.has_decision.remote(tick_id)
                for actor in actors.values()
            ])

            completed = sum(ready_flags)

            if completed / total_zones >= args.completion_fraction:
                print(f"[Tick {tick_id}] closed by completion_fraction: {completed}/{total_zones}")
                break

            if elapsed >= args.tick_timeout_s:
                print(f"[Tick {tick_id}] closed by timeout: {completed}/{total_zones}")
                break

            if inflight:
                ready, inflight = ray.wait(inflight, num_returns=1, timeout=0.1)

        ray.get([a.finalize_tick.remote(tick_id) for a in actors.values()])

        tick_latencies.append(time.time() - start)

    return tick_latencies


# ---------------------------------------------------
# Stress mode
# ---------------------------------------------------

def run_stress(actors, ticks, args):
    """
    Reuses the async path with harsher skew settings to demonstrate 
    system resilience under heavy load and stragglers.
    """
    print("\n===================================")
    print(" Running STRESS mode (Async Path) ")
    print("===================================")
    
    # Force extreme skew settings
    args.slow_zone_fraction = 0.5
    args.slow_zone_sleep_s = 2.0

    # To overcome the bottleneck of max_inflight_zones in async mode
    args.max_inflight_zones = 20
    
    return run_async(actors, ticks, args)


# ---------------------------------------------------
# Metrics
# ---------------------------------------------------

def generate_metrics(actors, tick_latencies, args):
    states = ray.get([a.get_state_and_metrics.remote() for a in actors.values()])

    all_lat = []
    fallback = late = dup = 0

    total_ticks = len(tick_latencies)
    total_zones = len(actors)
    zones_completed_on_time = 0

    latency_log = []

    for s in states:
        all_lat.extend(s["latencies"].values())
        fallback += s["metrics"]["fallbacks_used"]
        late += s["metrics"]["late_reports_ignored"]
        dup += s["metrics"]["duplicate_reports_ignored"]

        zones_completed_on_time += (total_ticks - s["metrics"]["fallbacks_used"])

        latency_log.append({
            "zone_id": s["zone_id"],
            "metrics": s["metrics"],
            "latencies": s["latencies"],
            "decisions": s["history"]
        })

    lat_series = pd.Series(all_lat) if all_lat else pd.Series([0])
    mean = lat_series.mean()
    max_ = lat_series.max()
    ratio = max_ / mean if mean > 0 else 1.0

    output_path = os.getenv("OUTPUT_DIR", "/workspace/output")
    os.makedirs(output_path, exist_ok=True)

    summary = {
        "mode": args.mode,
        "mean_zone_latency": float(mean),
        "max_zone_latency": float(max_),
        "max_mean_ratio": float(ratio),
        "zones_completed_on_time": int(zones_completed_on_time),
        "fallbacks_used": int(fallback),
        "total_tick_latency": float(sum(tick_latencies)),
        "late_ignored": int(late),
        "duplicates_ignored": int(dup)
    }

    pd.DataFrame([summary]).to_csv(f"{output_path}/{args.mode}_metrics.csv", index=False)

    with open(f"{output_path}/{args.mode}_latency_log.json", "w") as f:
        json.dump(latency_log, f, indent=4)

    tick_summary = {f"tick_{i}": lat for i, lat in enumerate(tick_latencies)}
    with open(f"{output_path}/{args.mode}_tick_summary.json", "w") as f:
        json.dump(tick_summary, f, indent=4)

    with open(f"{output_path}/{args.mode}_run_config.json", "w") as f:
        json.dump(vars(args), f, indent=4)

    # ---------------------------------------------------
    # PRINT SUMMARY (FOR DEMO)
    # ---------------------------------------------------
    total_time = sum(tick_latencies)
    avg_tick = total_time / len(tick_latencies) if tick_latencies else 0

    print("\n===================================")
    print(f" METRICS SUMMARY")
    print("===================================")
    print(f"Total runtime (all ticks): {total_time:.3f} sec")
    print(f"Average tick latency: {avg_tick:.3f} sec")
    print(f"Max tick latency: {max(tick_latencies) if tick_latencies else 0:.3f} sec")
    print(f"Fallbacks used: {fallback}")
    print("===================================\n")


# ---------------------------------------------------
# Main
# ---------------------------------------------------

def main():
    parser = argparse.ArgumentParser()

    parser.add_argument("--mode", choices=["blocking", "async", "stress"], required=True)
    parser.add_argument("--max_inflight_zones", type=int, default=10)
    parser.add_argument("--tick_timeout_s", type=float, default=1.0)
    parser.add_argument("--completion_fraction", type=float, default=0.75)
    parser.add_argument("--slow_zone_fraction", type=float, default=0.2)
    parser.add_argument("--slow_zone_sleep_s", type=float, default=2.0)
    parser.add_argument("--max_ticks", type=int, default=15)
    parser.add_argument("--seed", type=int, default=42)

    args = parser.parse_args()

    ray.init()

    base = "data/prepared_assets"

    zones = pd.read_csv(f"{base}/zones.csv")["zone_id"].tolist()
    baseline = pd.read_csv(f"{base}/baseline.csv")
    replay = pd.read_csv(f"{base}/replay.csv")

    ticks = sorted(replay["tick"].unique())[:args.max_ticks]

    actors = {}

    for z in zones:
        zone_df = replay[replay["PULocationID"] == z]
        base_df = baseline[baseline["PULocationID"] == z]

        actors[z] = ZoneActor.remote(z, zone_df, base_df, "always_previous")

    # Routing explicitly through the required functions
    if args.mode == "blocking":
        lat = run_blocking(actors, ticks, args)
    elif args.mode == "async":
        lat = run_async(actors, ticks, args)
    elif args.mode == "stress":
        lat = run_stress(actors, ticks, args)

    generate_metrics(actors, lat, args)

    ray.shutdown()


if __name__ == "__main__":
    main()