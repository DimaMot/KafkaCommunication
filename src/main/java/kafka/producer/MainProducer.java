package kafka.producer;

import kafka.entity.avro.Order;
import kafka.entity.avro.Product;
import kafka.entity.avroConfig.OrderAvroSerialization;
import org.apache.kafka.clients.producer.*;
import org.apache.kafka.common.serialization.VoidSerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Instant;
import java.util.List;
import java.util.Properties;


public class MainProducer {
    public static void main(String[] args) {
        final Logger log = LoggerFactory.getLogger(MainProducer.class);
        Properties producerConfig = new Properties();
        producerConfig.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        producerConfig.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, OrderAvroSerialization.class);
        producerConfig.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, VoidSerializer.class);


        try (Producer<Void, Order> producer = new KafkaProducer<>(producerConfig)) {
            String topic = "study-topic";
            Order message = Order.newBuilder()
                    .setOrderId("100L")
                    .setCustomerName("Dima")
                    .setComment("great service")
                    .setTimestamp(Instant.now())
                    .setTotal(1205.4f)
                    .setProducts(List.of(
                            new Product("12L", "coca cola", 205.4f),
                            new Product("15L", "combo_box", 1000.0f)
                    ))
                    .build();

            ProducerRecord<Void, Order> record = new ProducerRecord<>(topic, message);
            RecordMetadata result = producer.send(record).get();
            log.info("topic ={} partition ={} offset ={} valueSize ={}", result.topic(), result.partition(), result.offset(), result.serializedValueSize());

        } catch (Exception e) {
            log.error("Не удалось отправить сообщение в Kafka", e);
        }
    }
}
