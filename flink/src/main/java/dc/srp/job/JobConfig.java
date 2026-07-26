package dc.srp.job;

import java.io.Serializable;
import java.util.HashMap;
import java.util.Map;
import java.util.TreeMap;

/** Job settings from `--key value` arguments; scenario values come from scenarios/config (KTD6). */
public final class JobConfig implements Serializable {
  private static final long serialVersionUID = 1L;

  public final String bootstrap;
  public final String topic;
  public final String groupId;
  public final String jdbcUrl;
  public final String jdbcUser;
  public final String jdbcPassword;
  public final long windowSizeMs;
  public final long watermarkDelayMs;
  public final long allowedLatenessMs;
  public final long idleTimeoutMs;
  public final long checkpointIntervalMs;

  private JobConfig(Map<String, String> a) {
    bootstrap = a.getOrDefault("bootstrap", "kafka:9092");
    topic = required(a, "topic");
    groupId = required(a, "group");
    jdbcUrl = required(a, "jdbc-url");
    jdbcUser = a.getOrDefault("jdbc-user", "ingest_writer");
    jdbcPassword = a.getOrDefault("jdbc-password", "ingest_writer-local");
    windowSizeMs = Long.parseLong(a.getOrDefault("window-size-ms", "60000"));
    watermarkDelayMs = Long.parseLong(a.getOrDefault("watermark-delay-ms", "10000"));
    allowedLatenessMs = Long.parseLong(a.getOrDefault("allowed-lateness-ms", "30000"));
    idleTimeoutMs = Long.parseLong(a.getOrDefault("idle-timeout-ms", "30000"));
    checkpointIntervalMs = Long.parseLong(a.getOrDefault("checkpoint-interval-ms", "10000"));
  }

  private static String required(Map<String, String> a, String key) {
    String value = a.get(key);
    if (value == null || value.isEmpty()) {
      throw new IllegalArgumentException("missing --" + key);
    }
    return value;
  }

  public static JobConfig parse(String[] args) {
    Map<String, String> values = new HashMap<>();
    for (int i = 0; i < args.length; i += 2) {
      if (!args[i].startsWith("--") || i + 1 >= args.length) {
        throw new IllegalArgumentException("expected --key value pairs, got " + args[i]);
      }
      values.put(args[i].substring(2), args[i + 1]);
    }
    return new JobConfig(values);
  }

  /** The settings worth logging at job start; the password is left out. */
  public Map<String, Object> describe() {
    Map<String, Object> out = new TreeMap<>();
    out.put("bootstrap", bootstrap);
    out.put("topic", topic);
    out.put("group", groupId);
    out.put("jdbc-url", jdbcUrl);
    out.put("jdbc-user", jdbcUser);
    out.put("window-size-ms", windowSizeMs);
    out.put("watermark-delay-ms", watermarkDelayMs);
    out.put("allowed-lateness-ms", allowedLatenessMs);
    out.put("idle-timeout-ms", idleTimeoutMs);
    out.put("checkpoint-interval-ms", checkpointIntervalMs);
    return out;
  }
}
