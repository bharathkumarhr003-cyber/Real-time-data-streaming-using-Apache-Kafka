from kafka import KafkaProducer

bootstrap_servers = 'localhost:9092'
topic = 'firstTopic'

# Create a Kafka producer instance connected to your Kafka server
producer = KafkaProducer(bootstrap_servers=bootstrap_servers)


def send_message(message):
    try:
        # Send a UTF-8 encoded message to the Kafka topic
        producer.send(topic, value=message.encode('utf-8'))
        print(f"Produced: {message} to Kafka topic: {topic}")
    except Exception as error:
        print(f"Error: {error}")
