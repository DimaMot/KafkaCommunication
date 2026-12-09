package kafka.producer;

import org.apache.kafka.clients.producer.*;

import java.util.Properties;

public class MainProducer {
    public static void main(String[] args) {
        Properties producerConfig = new Properties();
        producerConfig.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        producerConfig.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, "org.apache.kafka.common.serialization.StringSerializer");
        producerConfig.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, "org.apache.kafka.common.serialization.VoidSerializer");


        try(Producer<Void, String> producer = new KafkaProducer<>(producerConfig)) {
            String topic = "study-topic";
            String message = "Hello World!";

            ProducerRecord<Void, String> record = new ProducerRecord<>(topic, message);

            producer.send(record);
        } catch (Exception e) {
            System.out.println(e.getMessage());
        }
    }
}
