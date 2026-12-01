# PartsCast demo

## Before the demo

Do these steps one time. The "Setup" section of README.md gives the full details.

1. Install the dependencies in `.venv`, as README.md Setup step 1 shows.
2. Set all values in `.env` for Kafka, Schema Registry, and the Lightning Tables SQL API. Do not commit `.env`.
3. Make sure that `anthropic.claude-sonnet-4-6` is available for Confluent managed inference in your region. If your
   compute pool lists a different supported text-generation model, set that model in `flink/04_model_agent.sql`.
4. Prepare the RTCE MCP connection in `flink/04_model_agent.sql`. The endpoint in the file is for the PartsCast demo
   account. Add the Global API key and secret only in your private Flink workspace. Do not commit them.
5. Run `flink/01_tables.sql` to `flink/05_run_agent.sql` in numerical order. The files create the Kafka topics, the
   Flink tables, the forecast job, and the agent job.
6. Enable Lightning Tables for the five topics with `bash lightning/enable.sh`.

## Run the demo

Run all commands from the repository root. If you do not activate the virtual environment, use `.venv/bin/python` and
`.venv/bin/streamlit` instead of `python` and `streamlit`.

1. Activate the virtual environment and start the producer with two demand spikes:

   ```bash
   source .venv/bin/activate
   python -m producer.producer --history-buckets 30 --spike-after 3 --spike-count 2
   ```

2. In a second terminal, activate the virtual environment and start the dashboard:

   ```bash
   source .venv/bin/activate
   streamlit run dashboard/app.py
   ```

3. Open the URL that Streamlit shows. By default, it is http://localhost:8501.

## Expected results

The producer first writes 30 one-minute buckets of synthetic demand history for three parts. It also writes the initial
inventory and supplier records. Then it sends one live usage event for each part every minute. Each usage event lowers
the `on_hand` stock of its part, so the inventory table shows the stock go down. After the third live event, it adds two
brake-pad demand spikes, one each minute.

Flink adds up the usage in one-minute windows. `ML_FORECAST` (ARIMA) forecasts the demand for the next window. Each
spike event (`quantity >= 8`) starts the Streaming Agent. The agent trigger applies to all parts, but this producer only
adds spikes to brake pads. The agent uses the RTCE `queryData` tool to read the `demand_forecast`, `inventory`, and
`suppliers` Lightning Tables. It returns a JSON recommendation with `decision` (`REORDER` or `MONITOR`),
`recommended_quantity`, and `rationale`.

The first agent recommendation shows in the dashboard about one minute after the first spike. The dashboard reads the
inventory, forecast, and decision Lightning Tables again every 5 seconds. `DASHBOARD_REFRESH_SECONDS` in `.env` sets
this interval.

## After the demo

Stop the continuous forecast and agent Flink statements. They have compute and inference charges while they run. The "
Stop the demo" section of README.md gives the command.

The demo data and the recommendations are examples only. PartsCast does not create purchase orders, and the demo does
not measure business impact or savings.
