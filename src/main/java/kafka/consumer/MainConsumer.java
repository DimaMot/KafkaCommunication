package kafka.consumer;

import kafka.entity.User;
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
        consumerConfig.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, "kafka.entity.UserDeserializer");

        try (Consumer<Void, User> consumer = new KafkaConsumer<>(consumerConfig)) {
            String topic = "study-topic";
            consumer.subscribe(List.of(topic));
            while (true) {
                ConsumerRecords<Void, User> records = consumer.poll(Duration.ofMillis(100));
                for (ConsumerRecord<Void, User> record : records) {
                    System.out.printf("Recevied message: topic - %s, offset - %s, message - %s\n", record.topic(), record.offset(), record.value());
                    User user = record.value();

                    System.out.println(user);

                    if (user.getName().equals("exit")) {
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
