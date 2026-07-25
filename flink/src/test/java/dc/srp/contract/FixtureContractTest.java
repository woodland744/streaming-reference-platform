package dc.srp.contract;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;
import org.junit.jupiter.api.DynamicTest;
import org.junit.jupiter.api.TestFactory;

/**
 * Every scenario emission validates to the outcome its fixture declares (U4), the Java half of
 * tests/python/test_fixtures.py::test_every_emission_validates_to_its_declared_outcome.
 */
class FixtureContractTest {

  private static final Path SCENARIOS = Path.of(System.getProperty("user.dir"), "..", "scenarios");

  @SuppressWarnings("unchecked")
  private static Map<String, Object> read(Path path) throws IOException, SafeJson.InvalidJsonException {
    return (Map<String, Object>) SafeJson.parse(Files.readAllBytes(path), SafeJson.MAX_FILE_BYTES);
  }

  @SuppressWarnings("unchecked")
  private static List<Map<String, Object>> list(Object value) {
    return (List<Map<String, Object>>) value;
  }

  @SuppressWarnings("unchecked")
  private static String declared(Map<String, Object> scenario, String ref, List<Object> contractReasons) {
    Map<String, Object> expected = (Map<String, Object>) scenario.get("expected");
    for (Map<String, Object> r : list(expected.get("rejected"))) {
      if (ref.equals(r.get("ref")) && contractReasons.contains(r.get("reason"))) {
        return (String) r.get("reason");
      }
    }
    for (Map<String, Object> r : list(expected.get("retries"))) {
      if (ref.equals(r.get("ref"))) {
        return declared(scenario, (String) r.get("of"), contractReasons);
      }
    }
    return "accepted";
  }

  static byte[] emissionBytes(Map<String, Object> emission) {
    if (emission.containsKey("raw")) {
      return ((String) emission.get("raw")).getBytes(StandardCharsets.UTF_8);
    }
    return Canonical.bytes(emission.get("event"));
  }

  @SuppressWarnings("unchecked")
  @TestFactory
  Stream<DynamicTest> everyEmissionValidatesToItsDeclaredOutcome() throws Exception {
    List<Object> contractReasons = (List<Object>) ContractVectorsTest
        .resourceFile("/contracts/reason-codes.json").get("contract");
    List<Path> files;
    try (Stream<Path> paths = Files.list(SCENARIOS)) {
      files = paths.filter(p -> p.toString().endsWith(".json")).sorted().toList();
    }
    assertEquals(15, files.size(), "scenario files under " + SCENARIOS);
    List<DynamicTest> tests = new ArrayList<>();
    for (Path file : files) {
      Map<String, Object> scenario = read(file);
      for (Map<String, Object> emission : list(scenario.get("emissions"))) {
        String ref = (String) emission.get("ref");
        tests.add(DynamicTest.dynamicTest(scenario.get("scenario") + ":" + ref, () -> {
          ContractValidator.Outcome outcome = ContractValidator.validate(emissionBytes(emission));
          String got = outcome.reason() == null ? "accepted" : outcome.reason();
          assertEquals(declared(scenario, ref, contractReasons), got);
        }));
      }
    }
    assertTrue(tests.size() > 100);
    return tests.stream();
  }
}
