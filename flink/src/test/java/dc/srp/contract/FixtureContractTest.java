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
import java.util.TreeMap;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Stream;
import org.junit.jupiter.api.DynamicTest;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestFactory;

/**
 * Every scenario emission validates to the outcome its fixture declares (U4), the Java half of
 * tests/python/test_fixtures.py::test_every_emission_validates_to_its_declared_outcome.
 */
class FixtureContractTest {

  private static final Path REPO = Path.of(System.getProperty("user.dir")).resolve("..").normalize();
  private static final Path SCENARIOS = REPO.resolve("scenarios");
  private static final List<String> HASHED_ROOTS = List.of("contracts", "scenarios", "booking-analytics/fixtures");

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
    assertEquals(21, files.size(), "scenario files under " + SCENARIOS);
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

  /**
   * The same manifest as scripts/fixture_hash.py, computed in Java: the canonical SHA-256 of every
   * JSON file under the hashed roots, keyed by repo-relative path in code-unit order, hashed
   * again in canonical form. It must equal the hash Python wrote into docs/fixtures.md.
   */
  @Test
  void fixtureManifestHashMatchesPython() throws Exception {
    Map<String, Object> files = new TreeMap<>();
    for (String root : HASHED_ROOTS) {
      try (Stream<Path> paths = Files.walk(REPO.resolve(root))) {
        for (Path path : paths.filter(p -> p.toString().endsWith(".json")).toList()) {
          String relative = REPO.relativize(path).toString().replace('\\', '/');
          files.put(relative, Canonical.sha256Hex(Canonical.bytes(SafeJson.parse(Files.readAllBytes(path),
              SafeJson.MAX_FILE_BYTES))));
        }
      }
    }
    String doc = Files.readString(REPO.resolve("docs/fixtures.md"), StandardCharsets.UTF_8);
    Matcher m = Pattern.compile("Fixture manifest hash \\(`scripts/fixture_hash.py`\\): `([0-9a-f]{64})`").matcher(doc);
    assertTrue(m.find(), "docs/fixtures.md names the manifest hash");
    assertTrue(files.size() >= 38, "hashed " + files.size() + " files");
    assertEquals(m.group(1), Canonical.sha256Hex(Canonical.bytes(files)));
  }
}
