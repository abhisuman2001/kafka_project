from confluent_kafka import Producer
import json
import time
from config import get_kafka_config

def delivery_report(err, msg):
    """ Called once for each message produced to indicate delivery result. """
    if err is not None:
        print(f'Message delivery failed: {err}')
    else:
        print(f'Message delivered to {msg.topic()} [{msg.partition()}]')

def main():
    # 1. Get the config
    conf = get_kafka_config()
    
    # 2. Create Producer
    producer = Producer(conf)
    topic = "users"  # Make sure this topic exists in Confluent Cloud

    print("Starting Producer... Press Ctrl+C to stop.")

    try:
        # Simulate sending data in a loop
        user_id = 1
        while True:
            # Create a dummy data packet (JSON)
            data = {
                "user_id": user_id,
                "action": "login",
                "timestamp": time.time()
            }
            
            # Send message
            # We serialize the JSON to a string because Kafka sends bytes
            producer.produce(
                topic, 
                key=str(user_id), 
                value=json.dumps(data), 
                callback=delivery_report
            )
            
            # Force sending immediately
            producer.poll(0)
            
            print(f"Sent: {data}")
            user_id += 1
            time.sleep(2) # Wait 2 seconds before sending the next one

    except KeyboardInterrupt:
        print("Stopping producer...")
    finally:
        producer.flush()

if __name__ == "__main__":
    main()