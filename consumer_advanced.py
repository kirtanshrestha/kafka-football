import json
import os
from collections import defaultdict
from kafka import KafkaConsumer
from google.cloud import bigquery

os.environ["GOOGLE_APPLICATION_CREDENTIALS"] = r"C:\Users\Kirtan\Desktop\football-pipeline\gcp_key.json"

client = bigquery.Client(project="football-pipeline-498616")

# create table if not exists
table_id = "football-pipeline-498616.dev.kafka_events"

schema = [
    bigquery.SchemaField("match_id", "INTEGER"),
    bigquery.SchemaField("minute", "INTEGER"),
    bigquery.SchemaField("home_team", "STRING"),
    bigquery.SchemaField("away_team", "STRING"),
    bigquery.SchemaField("event_type", "STRING"),
    bigquery.SchemaField("player", "STRING"),
]

try:
    client.get_table(table_id)
    print("Table exists")
except Exception:
    table = bigquery.Table(table_id, schema=schema)
    client.create_table(table)
    print("Table created")

consumer = KafkaConsumer(
    'football-events',
    bootstrap_servers='localhost:9092',
    auto_offset_reset='latest',
    value_deserializer=lambda v: json.loads(v.decode('utf-8'))
)

goal_counts = defaultdict(int)
event_buffer = []

print("Live match tracker running...")
print("-" * 40)

for message in consumer:
    event = message.value
    event_buffer.append(event)

    if event['event_type'] == 'goal':
        goal_counts[event['home_team']] += 1
        print(f"⚽ GOAL! {event['home_team']} scores! Total: {goal_counts[event['home_team']]}")
        print(f"   Leaderboard:")
        for team, goals in sorted(goal_counts.items(), key=lambda x: x[1], reverse=True)[:3]:
            print(f"   {team}: {goals} goals")
        print("-" * 40)
    elif event['event_type'] == 'red_card':
        print(f"🟥 RED CARD! {event['home_team']} - Minute {event['minute']}")
    elif event['event_type'] == 'yellow_card':
        print(f"🟨 YELLOW CARD! {event['home_team']} - Minute {event['minute']}")

    # insert to json every 10 events
    if len(event_buffer) >= 10:
            job = client.load_table_from_json(
                event_buffer,
                table_id,
                job_config=bigquery.LoadJobConfig(
                    write_disposition="WRITE_APPEND",
                    schema=schema
                )
            )
            job.result()
            print(f"✅ Inserted {len(event_buffer)} events to BigQuery")
            event_buffer = []