package dc.srp.contract;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

/**
 * RFC 8785 (JCS) serialisation of the safe JSON subset that {@link SafeJson} produces. Vendored
 * because the published Java JCS library is unmaintained (KTD4). Numbers are integers only, so
 * the RFC's ECMAScript number formatting reduces to Long.toString. Keys sort by UTF-16 code
 * units, which is String.compareTo. Strings escape quote, backslash, the five short control
 * forms and other code points below 0x20 as lowercase \\u00xx; everything else is raw UTF-8.
 */
public final class Canonical {

  private static final List<String> BUSINESS_EXCLUDED = List.of("event_id", "emitted_at");

  private Canonical() {}

  public static String serialize(Object value) {
    StringBuilder out = new StringBuilder();
    write(out, value);
    return out.toString();
  }

  public static byte[] bytes(Object value) {
    return serialize(value).getBytes(StandardCharsets.UTF_8);
  }

  public static String sha256Hex(byte[] data) {
    try {
      return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(data));
    } catch (NoSuchAlgorithmException e) {
      throw new IllegalStateException("SHA-256 is unavailable", e);
    }
  }

  /** Identity of the full envelope (R3). */
  public static String envelopeHash(Map<String, Object> event) {
    return sha256Hex(bytes(event));
  }

  /** Identity of the business content: the envelope without event_id and emitted_at. */
  public static String businessHash(Map<String, Object> event) {
    Map<String, Object> business = new TreeMap<>(event);
    BUSINESS_EXCLUDED.forEach(business::remove);
    return sha256Hex(bytes(business));
  }

  @SuppressWarnings("unchecked")
  private static void write(StringBuilder out, Object value) {
    if (value == null) {
      out.append("null");
    } else if (value instanceof Boolean || value instanceof Long || value instanceof Integer) {
      out.append(value);
    } else if (value instanceof String s) {
      writeString(out, s);
    } else if (value instanceof Map<?, ?> map) {
      out.append('{');
      boolean first = true;
      for (Map.Entry<String, Object> e : new TreeMap<>((Map<String, Object>) map).entrySet()) {
        if (!first) {
          out.append(',');
        }
        first = false;
        writeString(out, e.getKey());
        out.append(':');
        write(out, e.getValue());
      }
      out.append('}');
    } else if (value instanceof List<?> list) {
      out.append('[');
      for (int i = 0; i < list.size(); i++) {
        if (i > 0) {
          out.append(',');
        }
        write(out, list.get(i));
      }
      out.append(']');
    } else {
      throw new IllegalArgumentException("not in the safe JSON subset: " + value.getClass());
    }
  }

  private static void writeString(StringBuilder out, String s) {
    out.append('"');
    for (int i = 0; i < s.length(); i++) {
      char c = s.charAt(i);
      switch (c) {
        case '"' -> out.append("\\\"");
        case '\\' -> out.append("\\\\");
        case '\b' -> out.append("\\b");
        case '\f' -> out.append("\\f");
        case '\n' -> out.append("\\n");
        case '\r' -> out.append("\\r");
        case '\t' -> out.append("\\t");
        default -> {
          if (c < 0x20) {
            out.append(String.format("\\u%04x", (int) c));
          } else {
            out.append(c);
          }
        }
      }
    }
    out.append('"');
  }
}
