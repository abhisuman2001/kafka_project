from confluent_kafka import Producer
import socket

conf = {
    'bootstrap.servers': 'pkc-921jm.us-east-2.aws.confluent.cloud:9092', # Replace this!
    'security.protocol': 'SASL_SSL',
    'sasl.mechanism': 'PLAIN',
    'sasl.username': 'LMQLUSD65TCQVR4B',
    'sasl.password': 'cflt+WC84RrSnqepJ6WIFAuUg9FySgopi0STzdGz+3gckekNFYIMO3APv3F4PTfA',
    'client.id': socket.gethostname()
}

producer = Producer(conf)

# Send a test message
producer.produce('users', key="key1", value="Hello Confluent Cloud!")
producer.flush()

print("Message sent!")