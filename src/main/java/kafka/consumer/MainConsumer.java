package kafka.consumer;

import kafka.entity.avro.Order;
import kafka.entity.avroConfig.OrderAvroDeserialization;
import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.common.serialization.VoidDeserializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.List;
import java.util.Properties;

public class MainConsumer {
    public static void main(String[] args) {
        final Logger log = LoggerFactory.getLogger(MainConsumer.class);
        Properties consumerConfig = new Properties();
        consumerConfig.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        consumerConfig.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        consumerConfig.put(ConsumerConfig.GROUP_ID_CONFIG, "test-group");
        consumerConfig.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, VoidDeserializer.class);
        consumerConfig.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, OrderAvroDeserialization.class);

        try (Consumer<Void, Order> consumer = new KafkaConsumer<>(consumerConfig)) {
            String topic = "study-topic";
            consumer.subscribe(List.of(topic));
            while (true) {
                ConsumerRecords<Void, Order> records = consumer.poll(Duration.ofMillis(100));
                for (ConsumerRecord<Void, Order> record : records) {
                    System.out.printf("Received message: topic - %s, offset - %s, message - %s\n", record.topic(), record.offset(), record.value());
                    Order order = record.value();

                    log.info("получени заказ {}", order);

                    if (order.getCustomerName().equals("exit")) {
                        return;
                    }
                }
            }
        } catch (Exception e) {
            log.error("Ошибка чтения из кафки", e);
        }
    }
}
