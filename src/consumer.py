from confluent_kafka import Consumer
import json
from config import get_kafka_config

def main():
    # 1. Get Config
    conf = get_kafka_config()
    conf['group.id'] = 'python-consumer-group-1' 
    conf['auto.offset.reset'] = 'earliest'       

    # 2. Create Consumer
    consumer = Consumer(conf)
    
    # 3. Subscribe
    consumer.subscribe(['users'])

    print("Listening for messages... Press Ctrl+C to stop.")

    try:
        while True:
            msg = consumer.poll(1.0)

            if msg is None:
                continue
            if msg.error():
                print(f"Consumer error: {msg.error()}")
                continue

            # Decode the message
            try:
                # Attempt to decode keys and values
                key = msg.key().decode('utf-8') if msg.key() else None
                value_str = msg.value().decode('utf-8')
                
                # TRY to convert to JSON
                data = json.loads(value_str)
                print(f"✅ Received JSON -> Key: {key}, Data: {data}")

            except json.JSONDecodeError:
                # If it fails, just print the plain text string and keep going!
                print(f"⚠️  Received non-JSON text: {value_str}")
            except Exception as e:
                print(f"❌ Error processing message: {e}")

    except KeyboardInterrupt:
        print("Stopping consumer...")
    finally:
        consumer.close()

if __name__ == "__main__":
    main()