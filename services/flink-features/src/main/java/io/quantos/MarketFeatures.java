package io.quantos;

import com.fasterxml.jackson.core.JsonToken;
import com.fasterxml.jackson.databind.*;
import com.fasterxml.jackson.databind.node.*;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.*;
import java.util.*;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.state.*;
import org.apache.flink.connector.base.DeliveryGuarantee;
import org.apache.flink.connector.kafka.sink.*;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.streaming.api.functions.windowing.ProcessWindowFunction;
import org.apache.flink.streaming.api.windowing.assigners.TumblingEventTimeWindows;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;
import org.apache.flink.util.*;
import org.apache.kafka.clients.producer.ProducerRecord;

public class MarketFeatures {
  static final ObjectMapper JSON = new ObjectMapper();
  static final OutputTag<String> LATE = new OutputTag<String>("late-observations") {};
  static final OutputTag<String> MODEL_INPUT = new OutputTag<String>("window-model-input") {};
  private record ParsedObservation(String raw, JsonNode node) {}
  private record RoutedObservation(String raw, JsonNode node) {}
  private static final ThreadLocal<ParsedObservation> LAST_PARSED = new ThreadLocal<>();
  private static final ThreadLocal<RoutedObservation> LAST_ROUTED = new ThreadLocal<>();
  private static final ThreadLocal<Map<String, LocalDate>> RECENT_DATES =
      ThreadLocal.withInitial(() -> new LinkedHashMap<>(32, 0.75f, true) {
        @Override
        protected boolean removeEldestEntry(Map.Entry<String, LocalDate> oldest) {
          return size() > 128;
        }
      });

  static JsonNode parse(String s) {
    try {
      return JSON.readTree(s);
    } catch (Exception e) {
      throw new IllegalArgumentException("Invalid event", e);
    }
  }

  static JsonNode parseObservation(String raw) {
    // Timestamp assignment and outgoing key selection normally share a task
    // thread. Keep only the current immutable observation on that thread.
    var previous = LAST_PARSED.get();
    if (previous != null && previous.raw() == raw) return previous.node();
    JsonNode event = parse(raw);
    LAST_PARSED.set(new ParsedObservation(raw, event));
    return event;
  }

  static String routingKey(String raw) {
    JsonNode event;
    try {
      event = parseObservation(raw);
    } catch (IllegalArgumentException invalid) {
      return "_invalid";
    }
    return event.path("stream_run_id").asText() + "|" + event.path("series_id").asText("_control");
  }

  static String windowKey(String raw, boolean parallelDays) {
    var routed = LAST_ROUTED.get();
    JsonNode event = routed != null && routed.raw() == raw ? routed.node() : parse(raw);
    String run = event.path("stream_run_id").asText();
    return parallelDays
        ? run + "|" + event.path("watermark_date").asText(event.path("available_date").asText())
        : run;
  }

  static String featureRunKey(String raw) {
    try (var parser = JSON.getFactory().createParser(raw)) {
      if (parser.nextToken() == JsonToken.START_OBJECT
          && "stream_run_id".equals(parser.nextFieldName())
          && parser.nextToken() == JsonToken.VALUE_STRING) {
        return parser.getText();
      }
    } catch (IOException invalid) {
      throw new IllegalArgumentException("Invalid feature envelope", invalid);
    }
    return windowKey(raw, false);
  }

  static ObjectNode guardRecord(JsonNode event, boolean includeObservationDate) {
    ObjectNode out = JSON.createObjectNode();
    for (String key : List.of("event_id", "kind", "available_date"))
      if (event.has(key)) out.set(key, event.get(key));
    if (includeObservationDate && event.has("observation_date"))
      out.set("observation_date", event.get("observation_date"));
    return out;
  }

  static ArrayNode rollingRecord(List<JsonNode> observations) {
    ArrayNode out = JSON.createArrayNode();
    for (JsonNode event : observations) {
      ObjectNode row = JSON.createObjectNode();
      for (String key : List.of("event_id", "observation_date", "value"))
        row.set(key, event.get(key));
      out.add(row);
    }
    return out;
  }

  record AssetTail(String day, double[] values) {
    static AssetTail read(String stored) {
      if (stored == null) return new AssetTail("", new double[0]);
      if (stored.startsWith("[")) {
        JsonNode rows = parse(stored);
        double[] values = new double[rows.size()];
        for (int i = 0; i < values.length; i++) values[i] = rows.get(i).path("value").asDouble();
        return new AssetTail(rows.get(rows.size() - 1).path("observation_date").asText(), values);
      }
      int separator = stored.indexOf(':');
      ByteBuffer buffer = ByteBuffer.wrap(Base64.getDecoder().decode(stored.substring(separator + 1)));
      double[] values = new double[buffer.remaining() / Double.BYTES];
      buffer.asDoubleBuffer().get(values);
      return new AssetTail(stored.substring(0, separator), values);
    }

    AssetTail append(String day, double value) {
      int kept = Math.min(values.length, 20);
      double[] next = new double[kept + 1];
      System.arraycopy(values, values.length - kept, next, 0, kept);
      next[kept] = value;
      return new AssetTail(day, next);
    }

    String encode() {
      ByteBuffer buffer = ByteBuffer.allocate(values.length * Double.BYTES);
      buffer.asDoubleBuffer().put(values);
      return day + ":" + Base64.getEncoder().encodeToString(buffer.array());
    }
  }

  static long timestamp(String s) {
    try {
      JsonNode e = parseObservation(s);
      if (invalidReason(e) != null) return Long.MIN_VALUE;
      LocalDate watermark = parseDate(e.path("watermark_date").asText(e.path("available_date").asText()));
      return Math.multiplyExact(watermark.toEpochDay(), 86_400_000L);
    } catch (Exception invalid) {
      return Long.MIN_VALUE;
    }
  }

  static LocalDate parseDate(String value) {
    // A replay normally uses the same few dates for many successive assets.
    return RECENT_DATES.get().computeIfAbsent(value, LocalDate::parse);
  }

  static String invalidReason(JsonNode e) {
    if (e == null || !e.isObject()) return "invalid_object";
    if (e.path("stream_run_id").asText().isBlank()) return "missing_identity";
    try {
      String available = e.path("available_date").asText();
      parseDate(available);
      parseDate(e.path("watermark_date").asText(available));
    } catch (Exception invalid) {
      return "invalid_date";
    }
    String kind = e.path("kind").asText();
    if (!kind.isEmpty()
        && !kind.equals("observation")
        && !kind.equals("watermark_control")
        && !kind.equals("run_config")) return "unknown_kind";
    if (kind.equals("run_config"))
      return e.path("run_config").isObject() ? null : "missing_configuration";
    if (kind.equals("watermark_control")) return null;
    if (e.path("series_id").asText().isBlank() || e.path("event_id").asText().isBlank())
      return "missing_identity";
    try {
      parseDate(e.path("observation_date").asText());
    } catch (Exception invalid) {
      return "invalid_observation_date";
    }
    if (!e.path("value").isNumber() || !Double.isFinite(e.path("value").asDouble()))
      return "invalid_value";
    String quote = e.path("quote_kind").asText();
    if (!"close".equals(quote) && !"yield".equals(quote)) return "invalid_quote_kind";
    return null;
  }

  static String quarantine(String raw, String reason) {
    ObjectNode e;
    try {
      JsonNode parsed = parse(raw);
      e = parsed.isObject() ? (ObjectNode) parsed : JSON.createObjectNode();
    } catch (Exception invalid) {
      e = JSON.createObjectNode();
    }
    if (!e.has("stream_run_id")) e.put("stream_run_id", "_invalid");
    e.put("rejection_reason", reason);
    e.put("rejected_payload", raw);
    return e.toString();
  }

  public static void main(String[] args) throws Exception {
    var env = StreamExecutionEnvironment.getExecutionEnvironment();
    int partitions = Integer.parseInt(System.getenv().getOrDefault("CONTEST_OBSERVATION_PARTITIONS", "1"));
    if (partitions < 1 || partitions > 8) throw new IllegalArgumentException("Invalid partition count");
    int keyedParallelism = Integer.parseInt(
        System.getenv().getOrDefault("CONTEST_FLINK_KEYED_PARALLELISM", Integer.toString(partitions)));
    if (keyedParallelism < partitions || keyedParallelism > 32) {
      throw new IllegalArgumentException("Keyed parallelism must be between source partitions and 32");
    }
    boolean shardAssets = partitions > 1;
    boolean parallelDays = "1".equals(System.getenv("CONTEST_FLINK_PARALLEL_DAYS"));
    boolean splitInference = "1".equals(System.getenv("CONTEST_SPLIT_COMPILED_INFERENCE"));
    boolean packedFeatures = "1".equals(System.getenv("CONTEST_FLINK_FEATURE_ROWBINARY"));
    if (packedFeatures && !splitInference) {
      throw new IllegalArgumentException("Packed features require split compiled inference");
    }
    if (parallelDays && !shardAssets) {
      throw new IllegalArgumentException("Parallel daily windows need sharded asset features");
    }
    if (splitInference && !parallelDays) {
      throw new IllegalArgumentException("Split inference needs parallel daily windows");
    }
    env.setParallelism(keyedParallelism);
    // Low-latency profile: do not leave sparse inter-operator records in
    // the default 100ms network buffer. This trades some peak throughput.
    int bufferTimeout = Integer.parseInt(
        System.getenv().getOrDefault("CONTEST_FLINK_BUFFER_TIMEOUT_MS", "1"));
    if (bufferTimeout < 1 || bufferTimeout > 100) {
      throw new IllegalArgumentException("Invalid network buffer timeout");
    }
    env.setBufferTimeout(bufferTimeout);
    env.enableCheckpointing(5000);
    env.getConfig().setAutoWatermarkInterval(20);
    env.getCheckpointConfig().setMinPauseBetweenCheckpoints(1000);
    var source =
        KafkaSource.<String>builder()
            .setBootstrapServers("kafka:9092")
            .setTopics("quantos.observations.v1")
            .setGroupId("quantos-flink-features-v1")
            .setStartingOffsets(OffsetsInitializer.earliest())
            .setDeserializer(new ObservationRecords())
            .build();
    var deduplicated =
        env.fromSource(
                source,
                WatermarkStrategy.<String>forBoundedOutOfOrderness(Duration.ZERO)
                    .withTimestampAssigner((value, ts) -> timestamp(value)),
                "official-observations")
            .setParallelism(partitions)
            .uid("observations-source-v1")
            .keyBy(MarketFeatures::routingKey)
            .process(new InputGuard(shardAssets))
            .uid(shardAssets ? "asset-dedup-and-features-v1" : "observation-dedup-v1");
    String dailyUid = shardAssets ? "asset-feature-day-merge-v1" : "daily-features-v1";
    if (parallelDays) dailyUid = "parallel-daily-features-v1";
    if (splitInference) dailyUid = "split-daily-features-v1";
    var output =
        deduplicated
            .keyBy(s -> windowKey(s, parallelDays))
            .window(TumblingEventTimeWindows.of(Duration.ofDays(1)))
            .sideOutputLateData(LATE)
            .process(new DailyFeatures(shardAssets, parallelDays, splitInference, packedFeatures))
            .uid(dailyUid);
    var modelInput = splitInference ? output.getSideOutput(MODEL_INPUT) : output;
    // The first window stamps each output at end - 1 and forwards the watermark
    // after its output. Rewindowing by run orders days from independent subtasks.
    var ordered = parallelDays
        ? modelInput.keyBy(MarketFeatures::featureRunKey)
            .window(TumblingEventTimeWindows.of(Duration.ofDays(1)))
            .process(new OrderDailyFeatures())
            .setParallelism(partitions)
            .uid(splitInference ? "order-projected-features-v1" : "order-daily-features-v1")
        : modelInput;
    var scored =
        ordered
            .keyBy(MarketFeatures::featureRunKey)
            .process(new RunInference(splitInference))
            .setParallelism(partitions)
            .uid(splitInference ? "projected-run-inference-v1" : "run-inference-v1");
    var durable = splitInference ? output : scored;
    String featureCompression = "1".equals(System.getenv("CONTEST_FEATURE_LZ4")) ? "lz4" : "none";
    durable.sinkTo(sink("quantos.features.v1", featureCompression)).uid("features-kafka-v1");
    scored
        .getSideOutput(RunInference.STATES)
        .sinkTo(sink("quantos.states.v1", "none"))
        // Keep each inference task attached to one Kafka producer so its
        // ordered days cannot be interleaved by producer rebalancing.
        .setParallelism(partitions)
        .uid("compiled-states-kafka-v1");
    output
        .getSideOutput(LATE)
        .union(deduplicated.getSideOutput(LATE))
        .sinkTo(sink("quantos.late.v1", "none"))
        .uid("late-kafka-v1");
    env.execute("QuantOS official daily feature pipeline v1");
  }

  static KafkaSink<String> sink(String topic, String compression) {
    return KafkaSink.<String>builder()
        .setBootstrapServers("kafka:9092")
        .setProperty("compression.type", compression)
        .setRecordSerializer((value, context, timestamp) -> transportRecord(topic, value))
        .setDeliveryGuarantee(DeliveryGuarantee.AT_LEAST_ONCE)
        .build();
  }

  static ProducerRecord<byte[], byte[]> transportRecord(String topic, String value) {
    // Logical replay dates belong in payload, not Kafka transport timestamps.
    // Let the producer use its actual wall clock for retention and validation.
    return new ProducerRecord<byte[], byte[]>(topic, value.getBytes(StandardCharsets.UTF_8));
  }

  static String disposition(JsonNode previous, JsonNode event) {
    if (previous == null) return "accept";
    String id =
        event
            .path("event_id")
            .asText(event.path("kind").asText() + ":" + event.path("available_date").asText());
    String oldId =
        previous
            .path("event_id")
            .asText(
                previous.path("kind").asText() + ":" + previous.path("available_date").asText());
    if (id.equals(oldId)) return "duplicate";
    int cmp =
        event.path("available_date").asText().compareTo(previous.path("available_date").asText());
    if (cmp < 0) return "late";
    if (cmp == 0) return "conflicting_revision";
    if (previous.hasNonNull("observation_date") && event.hasNonNull("observation_date")
        && event.path("observation_date").asText()
            .compareTo(previous.path("observation_date").asText()) <= 0)
      return "historical_revision_requires_new_run";
    return "accept";
  }

  public static class InputGuard extends KeyedProcessFunction<String, String, String> {
    private final boolean shardAssets;
    private transient ValueState<String> last;
    private transient ValueState<String> assetHistory;
    private transient Map<String, JsonNode> recentGuards;
    private transient Map<String, AssetTail> recentTails;

    public InputGuard(boolean shardAssets) {
      this.shardAssets = shardAssets;
    }

    @Override
    public void open(OpenContext ctx) {
      last =
          getRuntimeContext()
              .getState(new ValueStateDescriptor<>("latest-observation-v1", String.class));
      recentGuards = new LinkedHashMap<>(512, 0.75f, true) {
        @Override
        protected boolean removeEldestEntry(Map.Entry<String, JsonNode> oldest) {
          return size() > 2_048;
        }
      };
      if (shardAssets) {
        assetHistory = getRuntimeContext()
            .getState(new ValueStateDescriptor<>("asset-observation-history-v1", String.class));
        recentTails = new LinkedHashMap<>(128, 0.75f, true) {
          @Override
          protected boolean removeEldestEntry(Map.Entry<String, AssetTail> oldest) {
            return size() > 1_024;
          }
        };
      }
    }

    @Override
    public void processElement(String raw, Context ctx, Collector<String> out) throws Exception {
      JsonNode event;
      try {
        event = parseObservation(raw);
      } catch (IllegalArgumentException invalid) {
        ctx.output(LATE, quarantine(raw, "invalid_json"));
        return;
      }
      String invalid = invalidReason(event);
      if (invalid != null) {
        ctx.output(LATE, quarantine(raw, invalid));
        return;
      }
      String previous = last.value();
      JsonNode prior = previous == null ? null
          : recentGuards.computeIfAbsent(previous, MarketFeatures::parse);
      String action = disposition(prior, event);
      if ("duplicate".equals(action)) return;
      if (!"accept".equals(action)) {
        ctx.output(LATE, quarantine(raw, action));
        return;
      }
      String kind = event.path("kind").asText();
      if (shardAssets && (kind.isEmpty() || kind.equals("observation"))) {
        String stored = assetHistory.value();
        AssetTail recent = stored == null ? AssetTail.read(null)
            : recentTails.computeIfAbsent(stored, AssetTail::read);
        String day = event.path("observation_date").asText();
        if (day.compareTo(recent.day()) <= 0) {
          ctx.output(LATE, quarantine(raw, "historical_revision_requires_new_run"));
          return;
        }
        recent = recent.append(day, event.path("value").asDouble());
        String encodedTail = recent.encode();
        String feature = calculate(event, recent.values()).toString();
        remember(event);
        assetHistory.update(encodedTail);
        recentTails.put(encodedTail, recent);
        // The outgoing KeyBy can reuse routing fields from the current event
        // before the shuffle. A different record reference is decoded normally.
        LAST_ROUTED.set(new RoutedObservation(feature, event));
        out.collect(feature);
        return;
      }
      remember(event);
      out.collect(raw);
    }

    private void remember(JsonNode event) throws Exception {
      ObjectNode guard = guardRecord(event, !shardAssets);
      String encoded = guard.toString();
      last.update(encoded);
      recentGuards.put(encoded, guard);
    }
  }

  public static ObjectNode calculate(List<JsonNode> observations) {
    JsonNode latest = observations.get(observations.size() - 1);
    double[] values = new double[observations.size()];
    for (int i = 0; i < values.length; i++) values[i] = observations.get(i).path("value").asDouble();
    return calculate(latest, values);
  }

  static ObjectNode calculate(JsonNode latest, double[] values) {
    ObjectNode out = latest.deepCopy();
    out.putNull("mean20");
    out.putNull("vol20");
    out.putNull("momentum20");
    out.putNull("change1");
    double[] tail = new double[20];
    int count = 0;
    boolean isYield = "yield".equals(latest.path("quote_kind").asText());
    for (int i = 1; i < values.length; i++) {
      double previous = values[i - 1];
      double value = values[i];
      if (!isYield && !(value > 0 && previous > 0)) {
        count = 0;
        continue;
      }
      double delta = isYield ? (value - previous) * 100 : value / previous - 1;
      if (i == values.length - 1) out.put("change1", delta);
      tail[count % tail.length] = delta;
      count++;
    }
    if (count >= tail.length) {
      double mean = Arrays.stream(tail).average().orElseThrow();
      double var = Arrays.stream(tail).map(v -> (v - mean) * (v - mean)).sum() / tail.length;
      out.put("mean20", mean);
      out.put("vol20", Math.sqrt(var));
      out.put("momentum20", mean * tail.length);
    }
    out.put("feature_version", "observed-changes-20-v1");
    return out;
  }

  public static class DailyFeatures
      extends ProcessWindowFunction<String, String, String, TimeWindow> {
    private final boolean shardAssets;
    private final boolean parallelDays;
    private final boolean splitInference;
    private final boolean packedFeatures;

    public DailyFeatures(
        boolean shardAssets, boolean parallelDays, boolean splitInference, boolean packedFeatures) {
      this.shardAssets = shardAssets;
      this.parallelDays = parallelDays;
      this.splitInference = splitInference;
      this.packedFeatures = packedFeatures;
    }

    @Override
    public void process(
        String key, Context ctx, Iterable<String> input, Collector<String> collector)
        throws Exception {
      String run = parallelDays ? key.substring(0, key.lastIndexOf('|')) : key;
      long triggeredAt = System.currentTimeMillis() * 1000000L;
      MapState<String, String> history = shardAssets ? null :
          ctx.globalState()
              .getMapState(
                  new MapStateDescriptor<>("rolling-observations-v1", String.class, String.class));
      var grouped = shardAssets ? null : new TreeMap<String, List<JsonNode>>();
      var firstFeatures = shardAssets ? new TreeMap<String, JsonNode>() : null;
      for (String raw : input) {
        JsonNode event = parse(raw);
        if ("run_config".equals(event.path("kind").asText())) {
          ObjectNode configuration = JSON.createObjectNode();
          configuration.put("stream_run_id", run);
          configuration.put("kind", "run_config");
          configuration.set("run_config", event.path("run_config"));
          if (splitInference) ctx.output(MODEL_INPUT, configuration.toString());
          else collector.collect(configuration.toString());
          continue;
        }
        if ("watermark_control".equals(event.path("kind").asText())) continue;
        String series = event.path("series_id").asText();
        if (shardAssets) firstFeatures.putIfAbsent(series, event);
        else grouped.computeIfAbsent(series, ignored -> new ArrayList<>()).add(event);
      }
      ArrayNode features = JSON.createArrayNode();
      String day;
      if (shardAssets) {
        if (firstFeatures.isEmpty()) return;
        day = firstFeatures.firstEntry().getValue().path("available_date").asText();
        firstFeatures.values().forEach(features::add);
      } else {
        if (grouped.isEmpty()) return;
        day = grouped.firstEntry().getValue().get(0).path("available_date").asText();
        for (var group : grouped.entrySet()) {
          List<JsonNode> observations = new ArrayList<>();
          String old = history.get(group.getKey());
          if (old != null) parse(old).forEach(observations::add);
          group.getValue().sort(Comparator.comparing(v -> v.path("observation_date").asText()));
          boolean accepted = false;
          for (JsonNode event : group.getValue()) {
            if (!observations.isEmpty()) {
              JsonNode last = observations.get(observations.size() - 1);
              int cmp =
                  event
                      .path("observation_date")
                      .asText()
                      .compareTo(last.path("observation_date").asText());
              if (cmp == 0 && event.path("event_id").equals(last.path("event_id"))) continue;
              if (cmp <= 0) {
                ctx.output(
                    LATE, quarantine(event.toString(), "historical_revision_requires_new_run"));
                continue;
              }
            }
            observations.add(event);
            accepted = true;
            if (observations.size() > 21) observations.remove(0);
          }
          if (accepted) {
            history.put(group.getKey(), rollingRecord(observations).toString());
            features.add(calculate(observations));
          }
        }
      }
      if (features.isEmpty()) return;
      ObjectNode result = JSON.createObjectNode();
      result.put("stream_run_id", run);
      result.put("day", day);
      result.put(
          "watermark_date",
          Instant.ofEpochMilli(ctx.window().getStart())
              .atOffset(ZoneOffset.UTC)
              .toLocalDate()
              .toString());
      result.put("feature_version", "observed-changes-20-v1");
      result.set("features", features);
      result.put("window", "1d UTC availability date; observed transitions rolling window");
      result.put("window_triggered_at_ns", triggeredAt);
      result.put("features_completed_at_ns", System.currentTimeMillis() * 1000000L);
      if (splitInference) {
        ObjectNode modelInput = projectModelInput(result, features);
        result.put("scored_in_flink", true);
        ctx.output(MODEL_INPUT, modelInput.toString());
      }
      if (packedFeatures) {
        byte[] rows = encodeFeatureRows(run, day, features);
        ArrayNode ids = JSON.createArrayNode();
        // Base64 expands the raw rows. Keep room below Kafka's 1 MiB
        // message limit and preserve the legacy representation for wide days.
        long packedBytes = ((rows.length + 2L) / 3) * 4 + 2;
        for (JsonNode feature : features) {
          String id = feature.path("event_id").asText();
          ids.add(id);
          packedBytes += 6L * id.length() + 3; // upper bound including JSON escapes
        }
        if (packedBytes <= 960 * 1024) {
          result.remove("features");
          result.put("feature_count", features.size());
          result.set("feature_ids_v1", ids);
          result.put("feature_rowbinary_v1", rows);
        }
      }
      collector.collect(result.toString());
    }
  }

  static byte[] encodeFeatureRows(String run, String day, ArrayNode features) throws IOException {
    int days = Math.toIntExact(parseDate(day).toEpochDay());
    if (days < 0 || days > 0xffff) throw new IllegalArgumentException("ClickHouse Date is out of range");
    byte[] runBytes = run.getBytes(StandardCharsets.UTF_8);
    ByteArrayOutputStream output = new ByteArrayOutputStream(features.size() * 512);
    for (JsonNode feature : features) {
      String event = feature.path("event_id").asText();
      if (event.isEmpty()) throw new IllegalArgumentException("Compiled feature needs an event ID");
      writeColumnarString(output, event.getBytes(StandardCharsets.UTF_8));
      writeColumnarString(output, runBytes);
      output.write(days & 0xff);
      output.write(days >>> 8);
      writeColumnarString(output, JSON.writeValueAsBytes(feature));
    }
    return output.toByteArray();
  }

  private static void writeColumnarString(ByteArrayOutputStream output, byte[] value) {
    int length = value.length;
    while (length >= 0x80) {
      output.write((length & 0x7f) | 0x80);
      length >>>= 7;
    }
    output.write(length);
    output.writeBytes(value);
  }

  static ObjectNode projectModelInput(ObjectNode window, ArrayNode features) {
    ArrayNode selected = JSON.createArrayNode();
    for (JsonNode feature : features) {
      JsonNode marker = ((ObjectNode) feature).remove("_model_input");
      if (marker == null || !marker.isBoolean()) {
        throw new IllegalArgumentException("Split inference needs a frozen model input projection");
      }
      if (marker.asBoolean()) selected.add(feature);
    }
    ObjectNode projected = JSON.createObjectNode();
    List.of("stream_run_id", "day", "window_triggered_at_ns", "features_completed_at_ns")
        .forEach(field -> projected.set(field, window.get(field)));
    projected.set("features", selected);
    return projected;
  }

  public static class OrderDailyFeatures
      extends ProcessWindowFunction<String, String, String, TimeWindow> {
    @Override
    public void process(String run, Context ctx, Iterable<String> input, Collector<String> out) {
      input.forEach(out::collect);
    }
  }
}
