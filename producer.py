import json
import time
import random
from kafka import KafkaProducer

producer = KafkaProducer(
    bootstrap_servers='localhost:9092',
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

teams = ['Arsenal', 'Chelsea', 'Liverpool', 'Man City', 'Man United', 'Barcelona', 'Real Madrid']
events = ['goal', 'yellow_card', 'red_card', 'substitution', 'corner', 'foul']

print("Sending match events...")

while True:
    event = {
        'match_id': random.randint(1, 5),
        'minute': random.randint(1, 90),
        'home_team': random.choice(teams),
        'away_team': random.choice(teams),
        'event_type': random.choice(events),
        'player': f"Player_{random.randint(1, 30)}"
    }
    producer.send('football-events', event)
    print(f"Sent: {event}")
    time.sleep(2)