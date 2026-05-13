def start(self):
    """Start consuming messages from Kafka topic."""
    logger.info(f"Subscribed to topic: {self.topic}")
    logger.info("Consumer started. Waiting for messages...")
    
    try:
        while self.running:
            msg = self.consumer.poll(timeout=1.0)
            
            if msg is None:
                continue
            
            if msg.error():
                if msg.error().code() == KafkaError._PARTITION_EOF:
                    logger.debug(f"Reached end of partition {msg.partition()}")
                elif msg.error().code() == KafkaError.UNKNOWN_TOPIC_OR_PART:
                    logger.error(f"Topic '{self.topic}' does not exist or is not available. Please ensure the topic is created on the Kafka broker.")
                    logger.info("Waiting for topic to become available...")
                    time.sleep(5)
                    continue
                else:
                    logger.error(f"Kafka error: {msg.error()}")
                    raise KafkaException(msg.error())
            else:
                self.process_message(msg)
    
    except KeyboardInterrupt:
        logger.info("Stopping consumer...")
    finally:
        self.stop()