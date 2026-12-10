package kafka.producer;

import kafka.entity.User;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;

import java.time.LocalDate;
import java.util.Properties;

public class MainProducer {
    public static void main(String[] args) {
        Properties producerConfig = new Properties();
        producerConfig.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        producerConfig.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, "kafka.entity.UserSerializer");
        producerConfig.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, "org.apache.kafka.common.serialization.VoidSerializer");


        try (Producer<Void, User> producer = new KafkaProducer<>(producerConfig)) {
            String topic = "study-topic";
            User message = new User(
                    "exit",
                    "Motorin",
                    "good@mail.ru",
                    80.8,
                    LocalDate.of(2005, 8, 11)
            );

            ProducerRecord<Void, User> record = new ProducerRecord<>(topic, message);

            producer.send(record);
        } catch (Exception e) {
            System.out.println(e.getMessage());
        }
    }
}
