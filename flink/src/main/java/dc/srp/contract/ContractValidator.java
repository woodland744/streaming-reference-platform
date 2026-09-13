package dc.srp.contract;

import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeParseException;
import java.time.format.ResolverStyle;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.regex.Pattern;

/**
 * Booking envelope validation (R2, R42). Same order as producer/contract.py: safe parse,
 * schema_version, the JSON Schema in contracts/booking-envelope/, the calendar check of every
 * timestamp, then status against event type. The schema is evaluated by a small evaluator for
 * the keywords the contract uses; a schema with any other keyword fails when it is loaded, so
 * Java can never silently ignore a rule that Python's jsonschema enforces.
 */
public final class ContractValidator {

  /** reason is null when the contract accepts the event. */
  public record Outcome(String reason, Map<String, Object> event, String envelopeHash, String businessHash) {
    static Outcome rejected(String reason) {
      return new Outcome(reason, null, null, null);
    }
  }

  private static final Set<String> KEYWORDS = Set.of(
      "$ref", "type", "enum", "const", "pattern", "minimum", "maximum", "required", "properties",
      "additionalProperties");
  private static final Set<String> ANNOTATIONS = Set.of(
      "$schema", "$id", "title", "description", "$defs", "x-status-by-event-type");
  private static final Map<Long, Map<String, Object>> SCHEMAS =
      Map.of(1L, checkKeywords(load("/contracts/booking-envelope/v1.schema.json")));
  private static final List<String> TIMESTAMP_FIELDS = List.of("event_time", "emitted_at", "booked_at");
  private static final DateTimeFormatter TIMESTAMP =
      DateTimeFormatter.ofPattern("uuuu-MM-dd'T'HH:mm:ss.SSSSSS'Z'").withResolverStyle(ResolverStyle.STRICT);
  private static final Map<String, Pattern> PATTERNS = new ConcurrentHashMap<>();

  private ContractValidator() {}

  /** Fails on any keyword the evaluator does not implement, anywhere in the schema. */
  @SuppressWarnings("unchecked")
  static Map<String, Object> checkKeywords(Map<String, Object> schema) {
    for (Map.Entry<String, Object> entry : schema.entrySet()) {
      String keyword = entry.getKey();
      if (!KEYWORDS.contains(keyword) && !ANNOTATIONS.contains(keyword)) {
        throw new IllegalStateException("unsupported schema keyword " + keyword);
      }
      if (keyword.equals("properties") || keyword.equals("$defs")) {
        ((Map<String, Object>) entry.getValue()).values().forEach(sub -> checkKeywords((Map<String, Object>) sub));
      }
    }
    return schema;
  }

  @SuppressWarnings("unchecked")
  private static Map<String, Object> load(String resource) {
    try (InputStream in = ContractValidator.class.getResourceAsStream(resource)) {
      if (in == null) {
        throw new IllegalStateException("missing contract resource " + resource);
      }
      return (Map<String, Object>) SafeJson.parse(in.readAllBytes(), SafeJson.MAX_FILE_BYTES);
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    } catch (SafeJson.InvalidJsonException e) {
      throw new IllegalStateException("contract " + resource + " is not safe JSON: " + e.getMessage(), e);
    }
  }

  @SuppressWarnings("unchecked")
  public static Outcome validate(byte[] raw) {
    Object parsed;
    try {
      parsed = SafeJson.parse(raw);
    } catch (SafeJson.InvalidJsonException e) {
      return Outcome.rejected("invalid_contract");
    }
    if (!(parsed instanceof Map)) {
      return Outcome.rejected("invalid_contract");
    }
    Map<String, Object> event = (Map<String, Object>) parsed;
    if (!(event.get("schema_version") instanceof Long version)) {
      return Outcome.rejected("invalid_contract");
    }
    Map<String, Object> schema = SCHEMAS.get(version);
    if (schema == null) {
      return Outcome.rejected("unknown_schema_version");
    }
    if (!valid(schema, schema, event)) {
      return Outcome.rejected("invalid_contract");
    }
    for (String field : TIMESTAMP_FIELDS) {
      if (!calendarOk((String) event.get(field))) {
        return Outcome.rejected("invalid_contract");
      }
    }
    Map<String, Object> statusByType = (Map<String, Object>) schema.get("x-status-by-event-type");
    if (!statusByType.get(event.get("event_type")).equals(event.get("status"))) {
      return Outcome.rejected("status_type_mismatch");
    }
    return new Outcome(null, event, Canonical.envelopeHash(event), Canonical.businessHash(event));
  }

  private static boolean calendarOk(String value) {
    try {
      return LocalDateTime.parse(value, TIMESTAMP).getYear() >= 1;  // Python's datetime has no year 0
    } catch (DateTimeParseException e) {
      return false;
    }
  }

  @SuppressWarnings("unchecked")
  private static boolean valid(Map<String, Object> root, Map<String, Object> schema, Object value) {
    for (Map.Entry<String, Object> keyword : schema.entrySet()) {
      Object arg = keyword.getValue();
      boolean ok = switch (keyword.getKey()) {
        case "$ref" -> valid(root, resolve(root, (String) arg), value);
        case "type" -> switch ((String) arg) {
          case "object" -> value instanceof Map;
          case "string" -> value instanceof String;
          case "integer" -> value instanceof Long;
          default -> throw new IllegalStateException("unsupported type " + arg);
        };
        case "enum" -> ((List<Object>) arg).contains(value);
        case "const" -> arg.equals(value);
        case "pattern" -> !(value instanceof String s) || PATTERNS.computeIfAbsent((String) arg, Pattern::compile).matcher(s).find();
        case "minimum" -> !(value instanceof Long n) || n >= (Long) arg;
        case "maximum" -> !(value instanceof Long n) || n <= (Long) arg;
        case "required" -> !(value instanceof Map<?, ?> m) || m.keySet().containsAll((List<Object>) arg);
        case "properties" -> !(value instanceof Map<?, ?> m) || ((Map<String, Object>) arg).entrySet().stream()
            .allMatch(p -> !m.containsKey(p.getKey())
                || valid(root, (Map<String, Object>) p.getValue(), m.get(p.getKey())));
        case "additionalProperties" -> {
          if (!Boolean.FALSE.equals(arg)) {
            throw new IllegalStateException("only additionalProperties: false is supported");
          }
          yield !(value instanceof Map<?, ?> m)
              || ((Map<String, Object>) schema.get("properties")).keySet().containsAll(m.keySet());
        }
        default -> true;  // annotations; checkKeywords rejected everything else at load
      };
      if (!ok) {
        return false;
      }
    }
    return true;
  }

  @SuppressWarnings("unchecked")
  private static Map<String, Object> resolve(Map<String, Object> root, String ref) {
    if (!ref.startsWith("#/$defs/")) {
      throw new IllegalStateException("unsupported $ref " + ref);
    }
    return (Map<String, Object>) ((Map<String, Object>) root.get("$defs")).get(ref.substring("#/$defs/".length()));
  }
}
