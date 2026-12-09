package io.quantos;

import static org.junit.jupiter.api.Assertions.*;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.util.*;
import org.junit.jupiter.api.Test;

class FeatureTest {
  @Test
  void packedFeaturesUseUtf8ByteLengthsAndLittleEndianDate() throws Exception {
    var rows = (ArrayNode) MarketFeatures.parse("[{\"event_id\":\"甲\",\"value\":1.5}]");
    byte[] packed = MarketFeatures.encodeFeatureRows("run", "1970-09-02", rows);
    assertEquals(3, packed[0]);
    assertEquals(3, packed[4]);
    assertEquals(244, Byte.toUnsignedInt(packed[8]));
    assertEquals(0, packed[9]);
    assertEquals(rows.get(0), MarketFeatures.JSON.readTree(Arrays.copyOfRange(packed, 11, packed.length)));
  }

  @Test
  void frozenProjectionKeepsAllArchivedFeaturesAndOnlySelectedModelInputs() {
    var window = (ObjectNode) MarketFeatures.parse(
        """
        {"stream_run_id":"r","day":"2020-01-01","features":[
          {"series_id":"core","_model_input":true},
          {"series_id":"research","_model_input":false}
        ]}
        """);
    var features = (ArrayNode) window.path("features");
    var projected = MarketFeatures.projectModelInput(window, features);
    assertEquals("r", MarketFeatures.featureRunKey(projected.toString()));
    assertEquals(2, window.path("features").size());
    assertEquals(1, projected.path("features").size());
    assertEquals("core", projected.path("features").get(0).path("series_id").asText());
    assertFalse(features.get(0).has("_model_input"));
    assertFalse(features.get(1).has("_model_input"));
  }

  @Test
  void duplicatesAndRevisionsAreHandledBeforeWindowBuffering() {
    var a = MarketFeatures.parse("{\"available_date\":\"2020-01-02\",\"event_id\":\"a\"}");
    var old = MarketFeatures.parse("{\"available_date\":\"2020-01-01\",\"event_id\":\"old\"}");
    var revision = MarketFeatures.parse("{\"available_date\":\"2020-01-02\",\"event_id\":\"new\"}");
    assertEquals("duplicate", MarketFeatures.disposition(a, a));
    assertEquals("late", MarketFeatures.disposition(a, old));
    assertEquals("accept", MarketFeatures.disposition(old, a));
    assertEquals("conflicting_revision", MarketFeatures.disposition(a, revision));
  }

  @Test
  void rejectedRevisionCannotReplaceTheRestorableObservationGuard() {
    JsonNode a = MarketFeatures.parse(
        "{\"available_date\":\"2020-02-04\",\"observation_date\":\"2020-02-02\",\"event_id\":\"a\"}");
    JsonNode revision = MarketFeatures.parse(
        "{\"available_date\":\"2020-02-10\",\"observation_date\":\"2020-02-02\",\"event_id\":\"b\"}");
    JsonNode next = MarketFeatures.parse(
        "{\"available_date\":\"2020-02-05\",\"observation_date\":\"2020-02-03\",\"event_id\":\"c\"}");
    var restored = MarketFeatures.parse(MarketFeatures.guardRecord(a, true).toString());
    assertEquals("historical_revision_requires_new_run", MarketFeatures.disposition(restored, revision));
    assertEquals("accept", MarketFeatures.disposition(restored, next));
    assertEquals("duplicate", MarketFeatures.disposition(restored, a));
  }

  @Test
  void invalidRecordsDoNotAdvanceWatermarksOrPoisonTheJob() {
    assertEquals(Long.MIN_VALUE, MarketFeatures.timestamp("broken json"));
    assertEquals("_invalid", MarketFeatures.routingKey("broken json"));
    assertEquals("missing_identity", MarketFeatures.invalidReason(MarketFeatures.parse("{}")));
    var rejected = MarketFeatures.parse(MarketFeatures.quarantine("broken json", "invalid_json"));
    assertEquals("invalid_json", rejected.path("rejection_reason").asText());
    assertEquals("broken json", rejected.path("rejected_payload").asText());
  }

  @Test
  void replayClockIsNotBrokerTimestamp() {
    assertNull(MarketFeatures.transportRecord("topic", "{}").timestamp());
    assertTrue(
        MarketFeatures.timestamp(
                "{\"kind\":\"watermark_control\",\"series_id\":\"_control\",\"event_id\":\"clock\",\"stream_run_id\":\"fixture\",\"available_date\":\"2020-01-01\",\"watermark_date\":\"2030-01-01\"}")
            > MarketFeatures.timestamp(
                "{\"kind\":\"watermark_control\",\"series_id\":\"_control\",\"event_id\":\"clock\",\"stream_run_id\":\"fixture\",\"available_date\":\"2020-01-01\"}"));
  }

  @Test
  void cachedDatesKeepUtcMidnightAndRejectInvalidObservations() {
    String row = """
        {"stream_run_id":"r","series_id":"s","event_id":"e","available_date":"2020-02-29",
         "observation_date":"2020-02-28","value":3.0,"quote_kind":"close"}
        """;
    assertEquals(1_582_934_400_000L, MarketFeatures.timestamp(row));
    assertEquals(1_582_934_400_000L, MarketFeatures.timestamp(row));
    assertEquals(Long.MIN_VALUE, MarketFeatures.timestamp(row.replace("02-28", "02-30")));
  }

  @Test
  void yieldBpsAndNegativePrice() {
    var a =
        MarketFeatures.calculate(
            List.of(
                MarketFeatures.parse("{\"value\":4.25,\"quote_kind\":\"yield\"}"),
                MarketFeatures.parse("{\"value\":4.30,\"quote_kind\":\"yield\"}")));
    assertEquals(5, a.path("change1").asDouble(), 1e-9);
    var b =
        MarketFeatures.calculate(
            List.of(
                MarketFeatures.parse("{\"value\":20,\"quote_kind\":\"close\"}"),
                MarketFeatures.parse("{\"value\":-13.1,\"quote_kind\":\"close\"}")));
    assertTrue(b.path("change1").isNull());
  }

  @Test
  void completeWindowRequired() {
    List<JsonNode> rows = new ArrayList<>();
    for (int i = 0; i < 21; i++)
      rows.add(MarketFeatures.parse("{\"value\":" + (100 + i) + ",\"quote_kind\":\"close\"}"));
    assertTrue(MarketFeatures.calculate(rows).path("vol20").isNumber());
    assertTrue(MarketFeatures.calculate(rows.subList(0, 20)).path("vol20").isNull());
  }

  @Test
  void compactCheckpointStatePreservesCalculationsAndDeduplication() {
    List<JsonNode> rows = new ArrayList<>();
    for (int i = 0; i < 21; i++)
      rows.add(
          MarketFeatures.parse(
              "{\"value\":"
                  + (100 + i)
                  + ",\"quote_kind\":\"close\",\"event_id\":\"e"
                  + i
                  + "\",\"observation_date\":\"2020-01-"
                  + String.format("%02d", i + 1)
                  + "\",\"available_date\":\"2020-01-22\",\"source_file\":\"fixture.csv\"}"));
    var expected = MarketFeatures.calculate(rows);
    var state = MarketFeatures.rollingRecord(rows);
    List<JsonNode> restored = new ArrayList<>();
    state.forEach(restored::add);
    restored.set(20, rows.get(20)); // today's full observation carries source/evidence
    assertEquals(expected, MarketFeatures.calculate(restored));
    assertFalse(state.get(0).has("source_file"));
    var restoredTail = MarketFeatures.AssetTail.read(state.toString());
    var decodedTail = MarketFeatures.AssetTail.read(restoredTail.encode());
    assertEquals(restoredTail.day(), decodedTail.day());
    assertArrayEquals(restoredTail.values(), decodedTail.values());
    var current = rows.get(20);
    assertEquals(
        "duplicate", MarketFeatures.disposition(MarketFeatures.guardRecord(current, false), current));
    assertEquals("r|s", MarketFeatures.routingKey("{\"stream_run_id\":\"r\",\"series_id\":\"s\"}"));
  }
}
