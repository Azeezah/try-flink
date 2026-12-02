# Goal
Sep 23, 2026:  Will finally try out Flink.  Will simulate some load and tune a Flink instance.

# Setup
1. Install docker ([download the .dmg from the website](https://www.docker.com/products/docker-desktop/) because homebrew has dropped support for intel mac).
2. `python3 -m pip install -r requirements.txt` This installs Flask and the Kafka client.
3. Install Node.js and npm, then run `cd frontend && npm ci && npm run build` to compile the Svelte UI into `static/app`.

Docker will handle downloading the runtime services and Flink job dependencies.

# How to run it via the control panel

Start the flask app

```sh
python3 app.py
```

Then open http://localhost:5000, and click the play button.  This will run the docker and start the traffic.

Open [Fault injection](http://localhost:5000/fault-injection) during a run to try either experiment.

- Move **FakeDB write delay** all the way right to ∞ to hold writes indefinitely. Moving it back applies the selected delay to pending writes, counting time already spent waiting. At 0 ms they resume immediately on the same connection. Restarting FakeDB restores the startup value from `FAKE_DB_WRITE_DELAY_MS`.
- Use the **Stop TaskManager** / **Start TaskManager** toggle to stop and restart one worker in this Compose project. If the job has already failed, use Restart on the traffic controls to submit a fresh run.

# Architecture

click-simulator → kafka → flink → fakeDB

The Svelte frontend lives in `frontend/src`: `pages/` holds the three routed pages and `lib/` holds shared navigation, metrics, tables, charts, and topology components. Rebuild it with `cd frontend && npm run build` after changing frontend code.

For live frontend development, start `python3 app.py` in one terminal, then run `cd frontend && npm run dev` in another and open the Vite URL it prints. The dev server proxies `/api` requests to Flask.

# How to run it manually

## 1. Start the services
Start Docker Desktop, then run:

```sh
docker compose up -d
```
<br>
<br>To restart it: `docker compose down && docker compose up -d`
<br>And clean restart: `docker compose down --remove-orphans && docker compose up -d`

## 2. Generate the fake data
Run `python3 generate-fake-clicks-data.py` which creates `youtube-clicks.csv`.

## 3. Send the fake data to the kafka
Run `python3 run-sim.py`

## 4. Get flink to consume the data from Kafka

The aggregation query is in [`sql/clicks-per-minute.sql`](sql/clicks-per-minute.sql). Edit that file as needed, then run it with Flink's SQL Client:

```sh
docker compose exec jobmanager ./bin/sql-client.sh -f /opt/flink/sql/clicks-per-minute.sql
```

The SQL Client displays clicks **per video per simulated minute**.

For an interactive SQL prompt instead:

```sh
docker compose exec jobmanager ./bin/sql-client.sh
```

# How to monitor

Run this command to watch the events go through (they will each print in the terminal):
`docker compose exec kafka rpk topic consume youtube-clicks`

View Flink's web dashboard: http://localhost:8081

View Kafka's web dashboard: http://localhost:8080/overview

View FakeDB's metrics: http://localhost:8090/metrics

View the six read-only observability dashboards: http://localhost:5000/dashboards. They sample only the selected dashboard while its browser tab is visible, up to 10 times per second, and keep 30 seconds of high-resolution browser chart history. They add no monitoring containers or time-series database. Flink REST requests can take longer than 100 ms, so actual sampling is best-effort and can be slower. If the stack was already running when this port mapping was added, run `docker compose up -d` once to expose Redpanda metrics on the local-only dashboard port.

The traffic chart is available within the control panel: http://localhost:5000.

The traffic chart supports live 15-minute data, preset windows up to 7 days, and a custom start/end range. Historical requests are reduced on the server to min/max samples in a bounded number of time buckets, so a wide range does not send the full sample file to the browser.

| Dashboard | What it measures |
| --- | --- |
| Application | Generated click rate, delivered clicks and received click counts by video/minute, clicks in fired windows, generator-to-result latency and FakeDB write latency. |
| Kafka | Topic production by partition, broker ingress, partition high watermarks and committed offsets for `flink-analysis-group`. Group lag updates when offsets are committed. |
| Flink execution | Task topology, rates, parallelism, subtask activity, worker resources, and 30 seconds of queued input and output bytes per task. On one worker, a local input reads from its upstream output queue. |
| Windowing | Input/output watermarks, active video windows touched in the current task attempts, late clicks accepted or dropped, and event, firing and receipt timestamps. |
| Fault tolerance | Checkpoint history, restore and restart metrics. During an observed failure the tab times the first sample with all tasks running and the first with zero reported source backlog. Checkpointing is off by default. |
| Correctness | Per-video counts for a selected UTC minute. Shows missing, duplicate, unexpected and mismatched output, including equal-count groups with different event-ID checksums. |

Restart the Flask app and start a fresh run from the control panel after upgrading. Each run has its own ID. The instrumented job uses the SQL Kafka source and a Flink DataStream tumbling window with the same one-minute count and ten-second watermark delay as the SQL example. This gives access to window firings and late side outputs. The control-panel job no longer uses the SQL aggregation planner's mini-batch settings. The standalone SQL Client example still prints to its own result viewer.

The simulator batches acknowledged input counts into a local SQLite file. FakeDB separately batches aggregate receipts and late-drop counts into a SQLite file inside its container. Each keeps one summary per video/minute for the latest run. Raw click payloads are discarded. These summaries are experiment measurements, not a durable transactional sink. They add disk writes, a small amount of Flink state per active window, and a sink progress message for each advancing watermark. The browser requests one minute of audit data at a time. Flink's native metrics can update more slowly than the browser polls.

Correctness waits for all planned delivery callbacks for the selected minute and for the single sink's watermark to pass its end. An unbounded Kafka source may leave the last minute open after the simulator finishes. Expected counts exclude drops reported by the window operator. A 32-bit event-ID checksum flags possible membership or window-assignment errors, but cannot identify individual missing clicks or rule out collisions. The end-to-end latency starts at the first click generated for the latest received aggregate. Convergence starts at the last input's generation and ends when the matching result or final late-drop report arrives.

# How to run the tests
 - `python3 -m unittest discover`
 - `node test_traffic_chart.cjs`
 - `node --test test_task_buffers.mjs`

# Files
 - `sql/clicks-per-minute.sql` - This contains the clicks-per-minute aggregation query.
 - `docker-compose.yml` - This describes and configures Kafka, Flink, and FakeDB.
 - `flink-jobs/` - This contains the Java Flink job `clicks-per-minute-job.jar` that aggregates the clicks and writes them to FakeDB.
 - `fake-db/fake_db.py` - This simulates write latency, discards acknowledged records, and exposes metrics.
 - `generate-fake-clicks-data.py` - This creates `youtube-clicks.csv` with the columns `videoid` and `timestamp`.
 - `youtube-clicks.csv` - This contains the generated fake click data.
 - `run-sim.py` - This sends the clicks to the kafka, respecting the timestamps for each event.

# Debugging
 - Open docker desktop and confirm that all containers are green.  If not, review the logs in docker, fix it, then restart docker.

At the moment, I'm working on getting the Flink connected to the Kafka so here are some network related commands:
 - Confirm that the right ports are open with `nc`.  e.g. `nc -zv 127.0.0.1 9092`
 - Open a command line inside of the docker network to run `nc` inside as well: `docker run --rm -it --network try-flink_default alpine sh`
   - `alpine` in a kind of linux like `ubuntu` and `try-flink_default` is the name of the local network running inside of docker.
 - Run `docker network ls` to list the docker internal networks.
