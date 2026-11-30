# Goal
Sep 23, 2026:  Will finally try out Flink.  Will simulate some load and tune a Flink instance.

# Setup
1. Install docker ([download the .dmg from the website](https://www.docker.com/products/docker-desktop/) because homebrew has dropped support for intel mac).
2. `python3 -m pip install -r requirements.txt` This installs Flask and the Kafka client.
<br>
Docker will handle downloading everything else.

# How to run it via the control panel

Start the flask app

```sh
python3 app.py
```

Then open http://localhost:5000, and click the play button.  This will run the docker and start the traffic.

# Architecture

click-simulator → kafka → flink → fakeDB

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

Some experiment metrics are not emitted by the current pipeline. The windowing dashboard shows watermarks when Flink exports them and identifies unavailable active-window and late-event counters; the fault-tolerance dashboard reports that checkpointing is disabled; and the correctness dashboard distinguishes producer delivery counts from result correctness. FakeDB discards acknowledged output rows, so the current setup cannot compare expected and actual per-video window aggregates or audit event IDs.

# How to run the tests
 - `python3 -m unittest test_traffic_metrics test_simulation_clock test_simulator_producer`
 - `node test_traffic_chart.cjs`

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
