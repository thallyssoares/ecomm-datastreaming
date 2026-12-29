# E-Commerce Data Streaming

An end-to-end data engineering portfolio project for synthetic e-commerce clickstream events. It illustrates event ingestion, warehouse transformations, data quality, and conversion analytics.

## Architecture

```text
Synthetic Python event producer
       ↓
Redpanda (Kafka-compatible broker)
       ↓
Bytewax consumer (Python)
       ↓
BigQuery Bronze → dbt Silver / intermediate → Gold analytics
       ↓
Soda quality checks and Dagster orchestration
```

The simulator generates events such as page views, product views, cart additions, and purchases for a fictional store. The consumer writes raw events into BigQuery; dbt models transform and enrich them with product data. Gold models are designed for daily revenue, conversion funnels, and cart abandonment. Dagster and Soda components support orchestration and validation.

## Stack

Redpanda, Bytewax, Python, BigQuery, dbt Core, Dagster, Soda Core, Docker Compose, Make.

## Local development

Prerequisites: Docker and Docker Compose, Google Cloud project with BigQuery enabled, appropriate permissions, and dbt with the BigQuery adapter if running it on the host. Choose a sandbox project; cloud usage can incur costs.

```bash
git clone https://github.com/thallyssoares/ecomm-datastreaming.git
cd ecomm-datastreaming
cp .env.example .env
```

Set `GCP_PROJECT_ID` and the dataset/location settings in `.env`. Configure ADC for your host with `gcloud auth application-default login` if using host-side tools. Ensure authentication is also available inside containers that contact BigQuery. The current root Compose file does not automatically mount host ADC into the Bytewax consumer; supply credentials through an approved local mechanism before expecting warehouse writes. Never place credential files in the repository.

```bash
make up
docker compose logs -f redpanda simulator bytewax-consumer
```

The root stack starts Redpanda, its console, the synthetic simulator and the consumer. The broker console is at `http://localhost:8080`. The service writes to the Bronze clickstream table when credentials and required dataset permissions are available. The stack is a development demo; do not expose its plaintext broker ports publicly.

To create datasets manually, use the correct project and location (US is the example configuration):

```bash
bq mk --dataset --location=US YOUR_PROJECT:bronze
bq mk --dataset --location=US YOUR_PROJECT:silver
bq mk --dataset --location=US YOUR_PROJECT:gold
```

For dbt, copy the provided profile template to your dbt profiles directory, set its required environment variables, and run from the project:

```bash
mkdir -p ~/.dbt
# Copy the template only if you don't already have a profile.
test -e ~/.dbt/profiles.yml || cp dbt_project/profiles.yml.example ~/.dbt/profiles.yml
export GCP_PROJECT_ID=your-sandbox-project
# Install the BigQuery dbt adapter in an isolated environment first.
make dbt-debug
make dbt-build
```

Do not overwrite an existing personal dbt profile; merge the `ecom_analytics` entry if you already use dbt. Run Dagster and Soda with `make dagster-up` and `make soda-scan` after reviewing their Compose configurations, credential mounts, and the external Docker network. Adjust project-specific paths locally. Their example configs are in `dagster/` and `soda/`.

## Design and validation

- Bronze: raw streaming events; Silver: cleaned records and product dimensions; intermediate: enriched clickstream; Gold: aggregate business metrics.
- dbt contains staging, intermediate and mart models, seeds and tests. Its quality checks include IDs, required fields and accepted values.
- Soda configuration describes freshness, volume and other warehouse checks.
- The Makefile exposes lint, dbt and Docker commands. The end-to-end stack requires live cloud configuration; this documentation review did not execute it or certify that every component works on a fresh environment.

## Project structure

```text
simulator/       synthetic event producer
consumer/        Bytewax Kafka-to-BigQuery consumer
dbt_project/    SQL models, seeds and tests
dagster/        orchestration components
soda/           warehouse quality checks
docker/         supporting configuration
docker-compose.yml
Makefile
.env.example
```

## License

MIT. See [LICENSE](LICENSE).
