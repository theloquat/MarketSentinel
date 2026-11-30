package io.quantos;

import java.nio.charset.StandardCharsets;
import java.util.function.Consumer;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.connector.kafka.source.reader.deserializer.KafkaRecordDeserializationSchema;
import org.apache.flink.util.Collector;
import org.apache.kafka.clients.consumer.ConsumerRecord;

/** Unpack a transport envelope before per-event timestamps and normal processing. */
public final class ObservationRecords implements KafkaRecordDeserializationSchema<String> {
  static final String PREFIX = "marketlab-observations-v1\n";

  @Override
  public TypeInformation<String> getProducedType() {
    return Types.STRING;
  }

  @Override
  public void deserialize(ConsumerRecord<byte[], byte[]> record, Collector<String> out) {
    emit(record.value() == null ? "" : new String(record.value(), StandardCharsets.UTF_8), out::collect);
  }

  static void emit(String value, Consumer<String> out) {
    if (!value.startsWith(PREFIX)) {
      out.accept(value);
      return;
    }
    int start = PREFIX.length();
    int end;
    while ((end = value.indexOf('\n', start)) >= 0) {
      out.accept(value.substring(start, end));
      start = end + 1;
    }
    out.accept(value.substring(start));
  }
}
