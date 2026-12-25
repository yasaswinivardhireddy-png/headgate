package io.github.yasaswinivardhireddy.headgate.service.aws;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.MapperFeature;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.databind.json.JsonMapper;
import com.fasterxml.jackson.databind.module.SimpleModule;
import com.fasterxml.jackson.databind.deser.std.FromStringDeserializer;
import com.fasterxml.jackson.databind.ser.std.ToStringSerializer;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import io.github.yasaswinivardhireddy.headgate.model.PartitionId;
import io.github.yasaswinivardhireddy.headgate.model.Period;
import java.util.function.Function;

/** How records are stored in DynamoDB. */
final class Json {

    private static final JsonMapper MAPPER = JsonMapper.builder()
            .addModule(new JavaTimeModule())
            .addModule(new SimpleModule()
                    .addSerializer(PartitionId.class, ToStringSerializer.instance)
                    .addDeserializer(PartitionId.class, fromString(PartitionId.class, PartitionId::parse))
                    .addSerializer(Period.class, ToStringSerializer.instance)
                    .addDeserializer(Period.class, fromString(Period.class, Period::parse)))
            .disable(MapperFeature.AUTO_DETECT_IS_GETTERS)
            .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS)
            // Lets an old version of the service read what a new one wrote, while both run during a deployment.
            .disable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES)
            .build();

    private Json() {
    }

    static String write(Object value) {
        try {
            return MAPPER.writeValueAsString(value);
        } catch (JsonProcessingException e) {
            throw new IllegalStateException(e);
        }
    }

    static <T> T read(String json, Class<T> type) {
        try {
            return MAPPER.readValue(json, type);
        } catch (JsonProcessingException e) {
            throw new IllegalStateException(e);
        }
    }

    private static <T> FromStringDeserializer<T> fromString(Class<T> type, Function<String, T> parser) {
        return new FromStringDeserializer<>(type) {
            @Override
            protected T _deserialize(String text, com.fasterxml.jackson.databind.DeserializationContext context) {
                return parser.apply(text);
            }
        };
    }
}
