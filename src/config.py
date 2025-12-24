import os
from dotenv import load_dotenv
import socket

# Load secrets from the .env file
load_dotenv()

def get_kafka_config():
    return {
        'bootstrap.servers': os.getenv('BOOTSTRAP_SERVERS'),
        'security.protocol': 'SASL_SSL',
        'sasl.mechanism': 'PLAIN',
        'sasl.username': os.getenv('SASL_USERNAME'),
        'sasl.password': os.getenv('SASL_PASSWORD'),
        'client.id': socket.gethostname(),
    }