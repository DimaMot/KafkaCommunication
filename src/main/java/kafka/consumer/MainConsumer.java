package kafka.consumer;

import org.apache.kafka.clients.consumer.*;

import java.time.Duration;
import java.util.List;
import java.util.Properties;

public class MainConsumer {
    public static void main(String[] args) {
        Properties consumerConfig = new Properties();
        consumerConfig.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        consumerConfig.put(ConsumerConfig.GROUP_ID_CONFIG, "test-group");
        consumerConfig.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, "org.apache.kafka.common.serialization.VoidDeserializer");
        consumerConfig.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, "org.apache.kafka.common.serialization.StringDeserializer");

        try (Consumer<Void, String> consumer = new KafkaConsumer<>(consumerConfig)) {
            String topic = "study-topic";
            consumer.subscribe(List.of(topic));
            while (true) {
                ConsumerRecords<Void, String> records = consumer.poll(Duration.ofMillis(100));
                for (ConsumerRecord<Void, String> record : records) {
                    System.out.printf("Recevied message: topic - %s, offset - %s, message - %s", record.topic(), record.offset(), record.value());

                    if (record.value().equals("exit")) {
                        consumer.close();
                        return;
                    }
                }
            }
        } catch (Exception e) {
            System.out.println(e.getMessage());
        }
    }
}
