package dc.srp.contract;

import com.fasterxml.jackson.core.JsonFactory;
import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.core.JsonToken;
import com.fasterxml.jackson.core.StreamReadFeature;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Parses JSON into the safe subset both languages can hash identically (KTD4): strict UTF-8
 * without a byte order mark, integers in [-(2^53-1), 2^53-1] as Long, no floats, exponents or
 * NaN, no duplicate keys, no lone surrogates and nesting depth at most 32. Mirrors
 * producer/canonical.py parse(); contracts/vectors/canonical-hash.json keeps them equal.
 */
public final class SafeJson {

  public static final int MAX_EVENT_BYTES = 16 * 1024;
  /** Limit for contract and fixture files. */
  public static final int MAX_FILE_BYTES = 1 << 20;
  public static final int MAX_DEPTH = 32;
  public static final long MAX_SAFE_INTEGER = (1L << 53) - 1;
  private static final char BYTE_ORDER_MARK = (char) 0xFEFF;

  private static final JsonFactory FACTORY =
      JsonFactory.builder().enable(StreamReadFeature.STRICT_DUPLICATE_DETECTION).build();

  /** Input outside the safe JSON subset. */
  public static final class InvalidJsonException extends Exception {
    private static final long serialVersionUID = 1L;

    InvalidJsonException(String message) {
      super(message);
    }
  }

  private SafeJson() {}

  public static Object parse(byte[] raw) throws InvalidJsonException {
    return parse(raw, MAX_EVENT_BYTES);
  }

  /** Returns a LinkedHashMap, ArrayList, String, Long, Boolean or null. */
  public static Object parse(byte[] raw, int maxBytes) throws InvalidJsonException {
    if (raw.length > maxBytes) {
      throw new InvalidJsonException("input of " + raw.length + " bytes exceeds " + maxBytes);
    }
    String text = decodeUtf8(raw);
    if (!text.isEmpty() && text.charAt(0) == BYTE_ORDER_MARK) {
      throw new InvalidJsonException("byte order mark");
    }
    try (JsonParser parser = FACTORY.createParser(text)) {
      JsonToken first = parser.nextToken();
      if (first == null) {
        throw new InvalidJsonException("empty input");
      }
      Object value = read(parser, first, 1);
      if (parser.nextToken() != null) {
        throw new InvalidJsonException("trailing data");
      }
      return value;
    } catch (IOException e) {
      throw new InvalidJsonException(String.valueOf(e.getMessage()));
    }
  }

  private static String decodeUtf8(byte[] raw) throws InvalidJsonException {
    try {
      return StandardCharsets.UTF_8.newDecoder()
          .onMalformedInput(CodingErrorAction.REPORT)
          .onUnmappableCharacter(CodingErrorAction.REPORT)
          .decode(ByteBuffer.wrap(raw))
          .toString();
    } catch (CharacterCodingException e) {
      throw new InvalidJsonException("invalid UTF-8");
    }
  }

  private static Object read(JsonParser parser, JsonToken token, int depth)
      throws IOException, InvalidJsonException {
    switch (token) {
      case START_OBJECT: {
        checkDepth(depth);
        Map<String, Object> object = new LinkedHashMap<>();
        while (parser.nextToken() == JsonToken.FIELD_NAME) {
          String key = checkString(parser.currentName());
          object.put(key, read(parser, parser.nextToken(), depth + 1));
        }
        return object;
      }
      case START_ARRAY: {
        checkDepth(depth);
        List<Object> array = new ArrayList<>();
        JsonToken next;
        while ((next = parser.nextToken()) != JsonToken.END_ARRAY) {
          array.add(read(parser, next, depth + 1));
        }
        return array;
      }
      case VALUE_STRING:
        return checkString(parser.getText());
      case VALUE_NUMBER_INT: {
        if (parser.getNumberType() == JsonParser.NumberType.BIG_INTEGER) {
          throw new InvalidJsonException("integer out of range");
        }
        long value = parser.getLongValue();
        if (value > MAX_SAFE_INTEGER || value < -MAX_SAFE_INTEGER) {
          throw new InvalidJsonException("integer " + value + " out of range");
        }
        return value;
      }
      case VALUE_NUMBER_FLOAT:
        throw new InvalidJsonException("non-integer number " + parser.getText());
      case VALUE_TRUE:
        return Boolean.TRUE;
      case VALUE_FALSE:
        return Boolean.FALSE;
      case VALUE_NULL:
        return null;
      default:
        throw new InvalidJsonException("unexpected token " + token);
    }
  }

  private static void checkDepth(int depth) throws InvalidJsonException {
    if (depth > MAX_DEPTH) {
      throw new InvalidJsonException("nesting deeper than " + MAX_DEPTH);
    }
  }

  private static String checkString(String s) throws InvalidJsonException {
    for (int i = 0; i < s.length(); i++) {
      char c = s.charAt(i);
      if (Character.isHighSurrogate(c)) {
        if (i + 1 < s.length() && Character.isLowSurrogate(s.charAt(i + 1))) {
          i++;
          continue;
        }
        throw new InvalidJsonException("lone surrogate");
      }
      if (Character.isLowSurrogate(c)) {
        throw new InvalidJsonException("lone surrogate");
      }
    }
    return s;
  }
}
