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

# How to run it manually

## 1. Build the Flink job and start the services
Start Docker Desktop. Build the job JAR and inspect the Maven output with:

```sh
docker compose --profile build run --rm job-builder
```

Then start the stock Flink image, Kafka, and fake sink:

```sh
docker compose up -d
```

The Maven dependency cache is kept in a Docker volume, so later builds avoid downloading dependencies again. The normal build is quiet; `app.py` runs it automatically before starting Docker. To see Maven's full build output while debugging, override the quiet command:

```sh
docker compose --profile build run --rm job-builder -B -DskipTests package
```
<br>
<br>To restart it: `docker compose down && docker compose up -d`
<br>And clean restart: `docker compose down --remove-orphans && docker compose up -d`

## 2. Generate the fake data
Run `python3 generate-fake-clicks-data.py` which creates `youtube-clicks.csv`.

## 3. Send the fake data to the kafka
Run `python3 run-sim.py`

## 4. Get flink to consume the data from Kafka

The aggregation query is in [`sql/clicks-per-minute.sql`](sql/clicks-per-minute.sql). The runnable Flink job uses the same query and writes each completed window directly to the fake sink:

```sh
docker compose exec jobmanager ./bin/flink run -d -c com.tryflink.ClicksPerMinuteJob /opt/flink/usrlib/try-flink-job.jar
```

The output is clicks **per video per simulated minute**.

The fake sink acknowledges each record after its configured delay, then discards it. Because the Flink sink waits for that acknowledgement, the delay slows the Flink sink operator and can propagate backpressure upstream. Its metrics are available at http://localhost:8090/metrics.

Set `SINK_DELAY_MS` in the environment before starting Docker Compose to simulate a slow sink, for example:

```sh
SINK_DELAY_MS=100 python3 app.py
```

The delay applies to each aggregate record. A value of `0` disables the artificial delay. The sink keeps counters and a fixed-size 60-second rate window; it does not retain records. Kafka is used only as the Flink source, not as an intermediate output buffer.

For an interactive SQL prompt instead:

```sh
docker compose exec jobmanager ./bin/sql-client.sh
```

# How to monitor

Run this command to watch the events go through (they will each print in the terminal):
`docker compose exec kafka rpk topic consume youtube-clicks`

View Flink's web dashboard: http://localhost:8081

View Kafka's web dashboard: http://localhost:8080/overview

The traffic chart is available within the control panel: http://localhost:5000.

# How to run the tests
 - `python3 -m unittest test_traffic_metrics test_simulation_clock test_simulator_producer`
 - `node test_traffic_chart.cjs`

# Files
 - `sql/clicks-per-minute.sql` - This contains the clicks-per-minute aggregation query.
 - `docker-compose.yml` - This describes and configures Kafka, Flink, and the fake sink.
 - `flink-job/` - This contains the small Java Flink job that connects the SQL aggregation to the synchronous fake sink.
 - `fake-sink/sink.py` - This simulates sink latency, discards acknowledged records, and exposes metrics.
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
