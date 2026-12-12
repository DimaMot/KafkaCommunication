package kafka.entity.avroConfig;

import kafka.entity.avro.Order;
import org.apache.avro.io.BinaryDecoder;
import org.apache.avro.io.DatumReader;
import org.apache.avro.io.DecoderFactory;
import org.apache.avro.specific.SpecificDatumReader;
import org.apache.kafka.common.errors.SerializationException;
import org.apache.kafka.common.serialization.Deserializer;

import java.io.ByteArrayInputStream;
import java.io.IOException;

public class OrderAvroDeserialization implements Deserializer<Order> {
    private final DatumReader<Order> reader = new SpecificDatumReader<>(Order.getClassSchema());

    @Override
    public Order deserialize(String topic, byte[] data) {
        if (data == null || data.length == 0)
            return null;

        try (ByteArrayInputStream input = new ByteArrayInputStream(data)) {
            BinaryDecoder decoder = DecoderFactory.get().binaryDecoder(input, null);

            return reader.read(null, decoder);
        } catch (IOException e) {
            throw new SerializationException("Ошибка десериализации", e);
        }
    }
}
