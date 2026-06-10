import json
from kafka import KafkaConsumer

consumer = KafkaConsumer(
    'football-events',
    bootstrap_servers='localhost:9092',
    auto_offset_reset='earliest',
    value_deserializer=lambda v: json.loads(v.decode('utf-8'))
)

print("Listening for match events...")

for message in consumer:
    event = message.value
    
    if event['event_type'] == 'goal':
        print(f"⚽ GOAL! {event['home_team']} vs {event['away_team']} - Minute {event['minute']}")
    elif event['event_type'] == 'red_card':
        print(f"🟥 RED CARD! {event['home_team']} vs {event['away_team']} - Minute {event['minute']}")
    else:
        print(f"📋 {event['event_type'].upper()} - {event['home_team']} vs {event['away_team']}")