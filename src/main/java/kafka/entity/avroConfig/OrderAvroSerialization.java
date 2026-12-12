package kafka.entity.avroConfig;

import kafka.entity.avro.Order;
import org.apache.avro.io.BinaryEncoder;
import org.apache.avro.io.DatumWriter;
import org.apache.avro.io.EncoderFactory;
import org.apache.avro.specific.SpecificDatumWriter;
import org.apache.kafka.common.errors.SerializationException;
import org.apache.kafka.common.serialization.Serializer;

import java.io.ByteArrayOutputStream;
import java.io.IOException;

public class OrderAvroSerialization implements Serializer<Order> {
    private final DatumWriter<Order> writer = new SpecificDatumWriter<>(Order.getClassSchema());

    @Override
    public byte[] serialize(String topic, Order data) {
        try (ByteArrayOutputStream out = new ByteArrayOutputStream()) {
            if (data == null) {
                return null;
            }
            BinaryEncoder encoder = EncoderFactory.get().binaryEncoder(out, null);
            writer.write(data, encoder);
            encoder.flush();
            return out.toByteArray();
        } catch (IOException e) {
            throw new SerializationException("Ошибка сериализации", e);
        }
    }
}
