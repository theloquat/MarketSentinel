package io.quantos;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;

final class ObservationRecordsTest {
  @Test
  void preservesLegacyRecordsAndEmitsEachBatchedObservationInOrder() {
    var records = new ArrayList<String>();
    var control = "{\"kind\":\"run_config\"}";
    var first = "{\"event_id\":\"first\",\"note\":\"one\\ntwo\"}";
    var second = "{\"event_id\":\"second\"}";
    ObservationRecords.emit(control, records::add);
    ObservationRecords.emit(ObservationRecords.PREFIX + first + "\n" + second, records::add);
    assertEquals(List.of(control, first, second), records);
  }
}
