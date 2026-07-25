package dc.srp.contract;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;
import org.junit.jupiter.api.DynamicTest;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestFactory;

/** The shared vectors in contracts/vectors/, also run by tests/python/test_contract.py. */
class ContractVectorsTest {

  static Map<String, Object> resource(String name) throws Exception {
    return resourceFile("/contracts/vectors/" + name);
  }

  @SuppressWarnings("unchecked")
  static Map<String, Object> resourceFile(String path) throws Exception {
    try (InputStream in = ContractVectorsTest.class.getResourceAsStream(path)) {
      if (in == null) {
        throw new IOException("missing resource " + path);
      }
      return (Map<String, Object>) SafeJson.parse(in.readAllBytes(), SafeJson.MAX_FILE_BYTES);
    }
  }

  @SuppressWarnings("unchecked")
  static List<Map<String, Object>> list(Map<String, Object> doc, String key) {
    return (List<Map<String, Object>>) doc.get(key);
  }

  static byte[] rawInput(Map<String, Object> c) {
    if (c.containsKey("input_base64")) {
      return Base64.getDecoder().decode((String) c.get("input_base64"));
    }
    if (c.containsKey("input_template")) {
      String pad = ((String) c.get("pad_char")).repeat(((Long) c.get("pad_count")).intValue());
      return ((String) c.get("input_template")).replace("@PAD@", pad).getBytes(StandardCharsets.UTF_8);
    }
    return ((String) c.get("input")).getBytes(StandardCharsets.UTF_8);
  }

  static byte[] utf8(Object s) {
    return ((String) s).getBytes(StandardCharsets.UTF_8);
  }

  @TestFactory
  Stream<DynamicTest> canonicalVectors() throws Exception {
    return list(resource("canonical-hash.json"), "canonical").stream()
        .map(v -> DynamicTest.dynamicTest((String) v.get("name"), () -> {
          byte[] out = Canonical.bytes(SafeJson.parse(rawInput(v)));
          assertArrayEquals(utf8(v.get("canonical")), out);
          assertEquals(v.get("sha256"), Canonical.sha256Hex(out));
        }));
  }

  @TestFactory
  Stream<DynamicTest> envelopeHashVectors() throws Exception {
    return list(resource("canonical-hash.json"), "envelopes").stream()
        .map(v -> DynamicTest.dynamicTest((String) v.get("name"), () -> {
          ContractValidator.Outcome outcome = ContractValidator.validate(rawInput(v));
          assertNull(outcome.reason());
          assertArrayEquals(utf8(v.get("canonical")), Canonical.bytes(outcome.event()));
          assertEquals(v.get("envelope_hash"), outcome.envelopeHash());
          assertEquals(v.get("business_hash"), outcome.businessHash());
        }));
  }

  @TestFactory
  Stream<DynamicTest> parserRefusesJsonOutsideTheSafeSubset() throws Exception {
    return list(resource("canonical-hash.json"), "rejected").stream()
        .map(v -> DynamicTest.dynamicTest((String) v.get("name"),
            () -> assertThrows(SafeJson.InvalidJsonException.class, () -> SafeJson.parse(rawInput(v)))));
  }

  @TestFactory
  Stream<DynamicTest> schemaCases() throws Exception {
    return list(resource("schema-cases.json"), "cases").stream()
        .map(c -> DynamicTest.dynamicTest((String) c.get("name"), () -> {
          ContractValidator.Outcome outcome = ContractValidator.validate(rawInput(c));
          assertEquals(c.get("outcome"), outcome.reason() == null ? "accepted" : outcome.reason());
          if (outcome.reason() != null) {
            assertNull(outcome.event());
            assertNull(outcome.envelopeHash());
          }
        }));
  }

  @Test
  void unsupportedSchemaKeywordsFailAtLoadEvenWhenNeverReached() {
    Map<String, Object> nested = new java.util.LinkedHashMap<>(Map.of("type", "string", "minLength", 1L));
    Map<String, Object> schema = new java.util.LinkedHashMap<>();
    schema.put("type", "object");
    schema.put("$defs", Map.of("unused", nested));
    IllegalStateException e = assertThrows(IllegalStateException.class, () -> ContractValidator.checkKeywords(schema));
    assertEquals("unsupported schema keyword minLength", e.getMessage());
  }

  @Test
  void rawSizeLimitIsInclusive() throws Exception {
    String body = "x".repeat(SafeJson.MAX_EVENT_BYTES - 8);
    byte[] padded = ("{\"a\":\"" + body + "\"}").getBytes(StandardCharsets.UTF_8);
    assertEquals(SafeJson.MAX_EVENT_BYTES, padded.length);
    assertEquals(Map.of("a", body), SafeJson.parse(padded));
    byte[] over = ("{\"a\":\"" + body + "x\"}").getBytes(StandardCharsets.UTF_8);
    assertThrows(SafeJson.InvalidJsonException.class, () -> SafeJson.parse(over));
  }
}
