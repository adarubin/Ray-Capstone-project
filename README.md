# Ray Capstone Project: TLC Green Taxi Recommendation System

## 🎥 Demo Video
**Watch the full project walkthrough and live execution here:**
[Project Demo Video - YouTube](https://youtu.be/JezZ1P6DwbM)

## 📌 Project Overview
This project is a distributed recommendation system built with Ray. It analyzes NYC TLC Green Taxi pickup demand over fixed 15-minute windows (ticks) and generates zone-by-zone recommendations. The core focus of this project is demonstrating distributed systems behavior: managing actor-owned state, handling stragglers (skew), bounded concurrency, and deterministic partial-readiness policies.

---

## 🛠️ Setup Commands
To set up the environment and start the Ray cluster, run the following commands from the root directory of the project:

1. **Build the Docker images:**
   ```bash
   docker-compose build
Start the Ray cluster in detached mode:

Bash
docker-compose up -d
🚀 Running the Project
1. Data Preparation (Run Locally in Container)
Before running the replay, you must process the raw parquet files into prepared assets. Execute the prepare.py script inside the ray-head container:

Bash
docker-compose exec ray-head bash -lc "conda activate 22971-ray && python prepare.py"
2. Execution via Ray Job Submit
The system compares two execution strategies on the same replay window. Run these exact commands to reproduce the demo results:

A. Blocking Baseline:
(Demonstrates sensitivity to slow zones by waiting for all tasks to complete)

Bash
docker-compose exec ray-head bash -lc "conda activate 22971-ray && ray job submit --address http://localhost:8265 --working-dir /workspace -- python run.py --mode blocking --slow_zone_fraction 0.1 --slow_zone_sleep_s 1.0 --max_ticks 10"
B. Async Controller:
(Demonstrates resilience to stragglers via actor polling and partial-readiness)

Bash
docker-compose exec ray-head bash -lc "conda activate 22971-ray && ray job submit --address http://localhost:8265 --working-dir /workspace -- python run.py --mode async --slow_zone_fraction 0.1 --slow_zone_sleep_s 1.0 --tick_timeout_s 1.0 --max_ticks 10"
C. Blocking Under Stress:
(Shows severe degradation when skew increases to 50% with 2-second delays)

Bash
docker-compose exec ray-head bash -lc "conda activate 22971-ray && ray job submit --address http://localhost:8265 --working-dir /workspace -- python run.py --mode blocking --slow_zone_fraction 0.5 --slow_zone_sleep_s 2.0 --max_ticks 10"
D. Async Under Stress (Stress Mode):
(Proves the async controller progresses cleanly with explicit fallback usage under harsh conditions)

Bash
docker-compose exec ray-head bash -lc "conda activate 22971-ray && ray job submit --address http://localhost:8265 --working-dir /workspace -- python run.py --mode stress --max_ticks 10"
Note: Output artifacts (metrics, configs, logs) are saved directly to the host's ./output directory.

🧠 System Logic
Decision Rule
The scoring task applies a simple, deterministic rule to generate a recommendation for each zone:

NEED: If the actual_demand in the current tick is strictly greater than the baseline_avg (historical average) for that zone, time of day, and day of week.

OK: If the actual demand is less than or equal to the historical average.

Partial-Readiness Policy
To prevent the system from stalling due to slow tasks (stragglers), the async controller implements a deterministic partial-readiness policy with two cutoff conditions:

Completion Fraction: The tick is finalized immediately if 75% (--completion_fraction 0.75) of the zones successfully report their decisions to their respective ZoneActors.

Tick Timeout: The tick is finalized if 1.0 second (--tick_timeout_s 1.0) elapses, regardless of how many zones have finished.

Fallback Behavior: When a tick is closed, any zone that hasn't received a timely report falls back to the always_previous policy, utilizing the decision from the previous tick (or "OK" if it's the first tick). Late reports arriving after finalization are explicitly ignored by the Actor to ensure idempotent, safe state mutation.