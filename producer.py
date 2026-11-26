
from kafka import KafkaProducer
import json
import time
from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo

producer = KafkaProducer(
    bootstrap_servers="localhost:9094",
    value_serializer=lambda v: json.dumps(v).encode("utf-8")
)

campus_time = datetime.now(ZoneInfo("Africa/Algiers")).replace(
    hour=8,
    minute=10,
    second=0,
    microsecond=0
)

base_time = campus_time.astimezone(timezone.utc).replace(tzinfo=None)

events = [
    {
        "eventId": 1,
        "studentId": "S501",
        "eventType": "check-in",
        "department": "Computer Science",
        "eventTime": (base_time + timedelta(seconds=5)).strftime("%Y-%m-%dT%H:%M:%S")
    },
    {
        "eventId": 2,
        "studentId": "S502",
        "eventType": "check-in",
        "department": "Mathematics",
        "eventTime": (base_time + timedelta(seconds=15)).strftime("%Y-%m-%dT%H:%M:%S")
    },
    {
        "eventId": 3,
        "studentId": "S503",
        "eventType": "open-course",
        "department": "Computer Science",
        "eventTime": (base_time + timedelta(seconds=25)).strftime("%Y-%m-%dT%H:%M:%S")
    },
    {
        "eventId": 4,
        "studentId": "S504",
        "eventType": "check-in",
        "department": "Computer Science",
        "eventTime": (base_time + timedelta(seconds=45)).strftime("%Y-%m-%dT%H:%M:%S")
    },
    {
        "eventId": 5,
        "studentId": "S512",
        "eventType": "check-in",
        "department": "Mathematics",
        "eventTime": (base_time + timedelta(seconds=20)).strftime("%Y-%m-%dT%H:%M:%S")
    },
    {
        "eventId": 6,
        "studentId": "S505",
        "eventType": "check-in",
        "department": "Physics",
        "eventTime": (base_time + timedelta(minutes=15)).strftime("%Y-%m-%dT%H:%M:%S")
    },
    {
        "eventId": 7,
        "studentId": "S506",
        "eventType": "check-in",
        "department": "Computer Science",
        "eventTime": (base_time + timedelta(minutes=20)).strftime("%Y-%m-%dT%H:%M:%S")
    },
    {
        "eventId": 8,
        "studentId": "S507",
        "eventType": "library-entry",
        "department": "Computer Science",
        "eventTime": (base_time + timedelta(seconds=75)).strftime("%Y-%m-%dT%H:%M:%S")
    },
    {
        "eventId": 9,
        "studentId": "S509",
        "eventType": "check-in",
        "department": "Computer Science",
        "eventTime": (base_time - timedelta(seconds=30)).strftime("%Y-%m-%dT%H:%M:%S")
    }
]

for event in events[:8]:
    producer.send("campus-events", value=event)
    print("Sent:", event)
    time.sleep(1)

producer.flush()
producer.close()

print("All events sent successfully!")
