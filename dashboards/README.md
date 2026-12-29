# Dashboards

`kstreams.json` shows an application in Grafana: records and lag, checkpoints, state and memory, object storage, logs and
traces. There is nothing to change in it. The application is chosen at the top.

- **To try it:** `docker compose up -d` in the root of this repository, then <http://127.0.0.1:13000>. It is there already.
- **In your own Grafana:** Dashboards → New → Import, and upload the file.
- **In Kubernetes**, with the sidecar of the Grafana Helm chart:

  ```sh
  kubectl create configmap kstreams-dashboard --from-file=dashboards/kstreams.json
  kubectl label configmap kstreams-dashboard grafana_dashboard=1
  ```

It needs a Prometheus (or Mimir) that gets the metrics with OTLP, and Loki and Tempo for the last two panels. With several
data sources of a kind, it takes the default one. Another one can be chosen in the settings of the dashboard, under
Variables.

All metrics are in the [specification](../docs/spec/20-telemetry.md#metrics).
