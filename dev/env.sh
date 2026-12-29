# Environment for the stack in ../compose.yaml: `. dev/env.sh`
export KAFKA_BROKERS=127.0.0.1:${KAFKA_PORT:-19092}
export KSTREAMS_STATE=s3://state
export AWS_ENDPOINT_URL=http://127.0.0.1:19000
export AWS_ALLOW_HTTP=true
export AWS_ACCESS_KEY_ID=kstreams
export AWS_SECRET_ACCESS_KEY=kstreams-secret
export AWS_REGION=us-east-1
export OTEL_EXPORTER_OTLP_ENDPOINT=http://127.0.0.1:14318
export OTEL_METRIC_EXPORT_INTERVAL=5000
