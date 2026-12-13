# GTFS Realtime for the PATH Train

This repository hosts a simple Go application
that reads PATH train realtime data from [Matt Razza's public API](https://github.com/mrazza/path-data)
and outputs a feed of the data in the GTFS Realtime format.
## Feeds

| Endpoint | IDs | Direction |
| --- | --- | --- |
| `/gtfsrt` | Legacy numeric route and stop IDs | `1` toward New York, `0` toward New Jersey |
| `/gtfsrt/panynj` | Official route IDs `RED`, `BLU`, `GRE`, `YEL`, and `ATW` and physical station IDs such as `place_WTC` | `0` toward New York, `1` toward New Jersey |
| `/gtfsrt/panynj/alerts` | GTFS Realtime service alerts using official route, station, and agency IDs | |
| `/gtfsstatic/panynj.zip` | Official schedule with scheduled stops linked to their physical stations | Same convention as `/gtfsrt/panynj` |

The public legacy feed is available at [path.transitdata.nyc/gtfsrt](https://path.transitdata.nyc/gtfsrt).
Use the PANYNJ endpoints together when importing the current PATH schedule, live arrivals, and service alerts.
The generator builds both arrival feeds from the same source poll. Each prediction becomes a
synthetic trip with one station-level stop time, the projected arrival, and the source's update
timestamp. The source provides neither a trip identity across stations nor a platform assignment.
In the static ZIP, for example, scheduled stops `781747` and `781750` both point to `place_WTC`,
where the realtime arrivals appear.

The service alerts endpoint polls the [official PATH alerts JSON](https://www.panynj.gov/bin/portauthority/alerts?agency=PATH)
on startup and every 60 seconds, independently of the arrival source. It publishes the latest
update for each applicable incident with the original PATH subject and message. Resolution clears
the incident. Recognized nightly and dated advisories use their published New York time windows.
For an open incident with unknown timing, the alert becomes visible at its publication time.
Route and station selectors reflect explicit disruptions, and systemwide notices use agency ID
`151`.

Every successful poll produces a GTFS Realtime 2.0 `FULL_DATASET`. An empty dataset means no
applicable alerts. A failed poll keeps the previous feed and its timestamp for up to five minutes
from the last successful poll. The endpoint returns HTTP 503 before its first success and when
that window expires. Transiter may retain previously imported alerts during a 503, so clients
should check the alerts feed's `lastSuccessfulUpdateMs` alongside the route's alert list.

## Running the application
    
The generator supports three realtime source clients.

1. The [path-data](https://github.com/mrazza/path-data) gRPC API, used by default.
2. The path-data HTTP API, enabled with `--use_http_source_api`.
3. The PANYNJ JSON API, enabled with `--use_panynj_api`, which powers the [PATH train schedules web page](https://www.panynj.gov/path/en/index.html).

In the background, the program periodically retrieves data from the selected API
    and updates the feed.
By default, this update occurs every 5 seconds for the path-data API and every 15 seconds for the PANYNJ JSON API.

There are a couple flags that can be passed to the binary:

- `--port <int>`: the port to bind the HTTP server to (default `8080`)

- `--timeout_period <duration>`:
        the maximum duration to wait for a response from the source API (default 5s)

- `--update_period <duration>`:
        how often to update the feed (default 5s for the path-data API, 15s for the PANYNJ API).
    Remember that the more frequently you update, the more stress you place
    on the source API, so be nice.

- `--use_http_source_api`
    use the HTTP path-data API instead of the default gRPC API.

- `--use_panynj_api`:
    use the PANYNJ JSON API instead of the path-data API.

### Running using Docker

The CI process (using Github actions) builds a Docker image and stores it
at the `jamespfennell/path-train-gtfs-realtime:latest`
[tag on Docker Hub](https://hub.docker.com/repository/docker/jamespfennell/path-train-gtfs-realtime).
You can also build the Docker image locally by running `docker build .` in the
root of the repo.

It is generally simplest to run the application using Docker.
The only thing you need to do is port forward the HTTP server's port outside of the container.
This is a functioning Docker compose configuration that does this:
```
version: '3.5'

services:
  path-train-gtfs-realtime:
    image: jamespfennell/path-train-gtfs-realtime:latest
    port: 8080:9001
    restart: always
```

### Running using `go run`

When doing dev work it is generally necessary to run the application on "bare metal",
which you can do simply with  `go run cmd/pathgtfsrt.go`.

The source gRPC API and the GTFS Realtime format are both built
on `proto` files.
Getting these `proto` files and compiling them to `go` files
is a bit of a pain, so they're kept in source control.
To regenerate them, it's probably just simplest to use the Docker build process.

### Transiter v1.0.0

Start the generator and Transiter on a shared network. Supply the generator's internal base URL,
without a trailing slash, as `path_feed_url`. Run the install command from this repository
against the Transiter admin API. If the CLI runs in a separate container, mount
[the configuration file](transiter/us-ny-path.yaml) in that container.

```sh
transiter install --file \
  --arg path_feed_url=http://path-train-gtfs-realtime:8080 \
  transiter/us-ny-path.yaml
```

To update an existing `us-ny-path` system in the same database, submit the configuration
to the Transiter HTTP admin API. In v1.0.0, the CLI's `--allow-update` flag can report success
while leaving the installed configuration unchanged. Run this from the repository root with
`jq` and `curl`. The default HTTP admin port is `8082`.

```sh
jq -n --rawfile config transiter/us-ny-path.yaml \
  --arg path_feed_url http://path-train-gtfs-realtime:8080 \
  '{installOnly: false, yamlConfig: {
    content: $config, isTemplate: true, templateArgs: {path_feed_url: $path_feed_url}
  }}' |
  curl --fail --silent --show-error --request PUT \
    --header 'Content-Type: application/json' --data-binary @- \
    http://127.0.0.1:8082/systems/us-ny-path
```

The update runs asynchronously. Verify the feed URLs at
`/systems/us-ny-path/config` on the admin API and the `ACTIVE` status at
`/systems/us-ny-path` on the public API. Check `lastSuccessfulUpdateMs` on `/systems/us-ny-path/feeds/gtfsstatic`
and `/systems/us-ny-path/feeds/gtfsrealtime` in the Transiter public API. The
`alltimes` service map on `/systems/us-ny-path/routes/RED` links to the physical stations.
Query `/systems/us-ny-path/stops/place_WTC` for World Trade Center arrivals.

Transiter fetches the `alerts` feed every 60 seconds. Set `PATH_FEED_URL` to a reachable
generator URL and use these commands for an on-demand import and route check. Query a route
named in a current alert to see an alert reference.

```sh
TRANSITER_ADMIN=http://127.0.0.1:8082
TRANSITER_PUBLIC=http://127.0.0.1:8080
curl -fsS -o /tmp/path-alerts.pb "$PATH_FEED_URL/gtfsrt/panynj/alerts"
curl -fsS -X POST "$TRANSITER_ADMIN/systems/us-ny-path/feeds/alerts" | jq '.feedUpdate.status'
curl -fsS "$TRANSITER_PUBLIC/systems/us-ny-path/feeds/alerts" | jq '.lastSuccessfulUpdateMs'
curl -fsS "$TRANSITER_PUBLIC/systems/us-ny-path/routes/RED" | jq '.alerts // []'
```

For a repeatable check, run the fixture test against a disposable Transiter v1.0.0 instance
with its scheduler disabled. The Transiter process must be able to reach the test server on
the test runner's loopback interface. The test verifies route association, stable update IDs,
text preservation, and the different effects of a 503 and a successful empty dataset.

```sh
PATH_ALERTS_TRANSITER_ADMIN=http://127.0.0.1:18082 \
PATH_ALERTS_TRANSITER_PUBLIC=http://127.0.0.1:18080 \
go test -count=1 -run '^TestPanynjAlertsTransiter$' -v .
```

NextTrain needs to register `alerts` under `us-ny-path` and enable PATH status using the
freshness of that feed. The current station-only mode displays **Status unavailable** even
after Transiter imports an alert. Keep station boards on `gtfsrealtime` and derive route status
from the alerts feed independently of live trip coverage. Systemwide alerts are available
through the PATH agency resource `/systems/us-ny-path/agencies/151`.

### Error handling and exit codes

A number of errors can prevent the application from running 100% correctly,
    with the main source of errors being network failures when hitting the source API.
The application exits if it cannot initialize the selected realtime source.

After start-up, any further errors encountered are handled gracefully,
    and the server will not exit until interrupted.
If, during a particular update, the realtime data for a specific stop cannot be retrieved, or is malformed,
then the previously retrieved data will be used.

The generator fetches the [official PATH GTFS ZIP](https://www.panynj.gov/content/dam/path/gtfs/PATH_GTFS.zip)
on startup and hourly. It updates the station hierarchy in `stops.txt` and preserves the
agency's IDs and the other files in the ZIP. The PANYNJ schedule and arrival endpoints return HTTP 503 until the
first ZIP passes validation. Failed refreshes are logged, and the generator continues serving
the last validated ZIP. The legacy `/gtfsrt` endpoint remains available through schedule failures.

### Monitoring

The application exports metrics in Prometheus format on the `/metrics` endpoint.
See `cmd/pathgtfsrt.go` for the metric definitions.
`path_train_gtfsrt_panynj_skipped_predictions_total` counts predictions skipped because
the PANYNJ feed could not map the route or station.
It counts predictions from successful source polls. For example, if the source sends
`NPT_HOB` for the Newport–Hoboken shuttle, that prediction is skipped because the
current official schedule has no matching route.

## Licence notes

- All the code in the root directory of the repo is
released under the MIT License (see `LICENSE`).

- The `proto` files in the `sourceapi` directory are sourced from the
[mrazza/path-data Github repo](https://github.com/mrazza/path-data),
are released under the MIT License and are copyright Matthew Razza.

- The `proto` files in the `gtfsrt` directory are sourced from the
[google/tranist Github repo](https://github.com/google/transit),
are released under the Apache License 2.0 and are copyright Google Inc.

- My understanding is that the `proto` copyrights extend
to the compiled `go` files.
