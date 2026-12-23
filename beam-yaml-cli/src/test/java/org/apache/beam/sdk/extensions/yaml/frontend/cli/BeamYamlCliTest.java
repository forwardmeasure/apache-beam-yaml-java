package org.apache.beam.sdk.extensions.yaml.frontend.cli;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import org.junit.jupiter.api.Test;

class BeamYamlCliTest {

  @Test
  void validatesExplainsAndTestsRenameExample() {
    String path = "../examples/rename.yaml";

    Result val = exec("validate", path);
    assertEquals(BeamYamlCli.EXIT_OK, val.code, val.stderr);
    assertTrue(val.stdout.contains("VALID"));

    Result exp = exec("explain", path, "--format", "json");
    assertEquals(BeamYamlCli.EXIT_OK, exp.code, exp.stderr);
    assertTrue(exp.stdout.contains("\"Project\"") && exp.stdout.contains("\"jurisdiction\""));

    Result tst = exec("test", path);
    assertEquals(BeamYamlCli.EXIT_OK, tst.code, tst.stderr);
    assertTrue(tst.stdout.contains("PASS  PreserveIdsAndDuplicates"));

    Result prov = exec("providers");
    assertEquals(BeamYamlCli.EXIT_OK, prov.code, prov.stderr);
    assertTrue(prov.stdout.contains("MapToFields") && prov.stdout.contains("ReadFromText"));

    Result valSpark = exec("validate", path, "--runner", "spark");
    assertEquals(BeamYamlCli.EXIT_OK, valSpark.code, valSpark.stderr);
    assertTrue(valSpark.stdout.contains("runner=SparkRunner"));

    Result valUnknown = exec("validate", path, "--runner", "samza");
    assertEquals(BeamYamlCli.EXIT_USAGE, valUnknown.code, valUnknown.stderr);
    assertTrue(valUnknown.stderr.contains("samza"));

    Result runFlink = exec("run", path, "--runner", "flink");
    assertEquals(BeamYamlCli.EXIT_UNSUPPORTED, runFlink.code, runFlink.stderr);
  }

  private record Result(int code, String stdout, String stderr) {}

  private static Result exec(String... args) {
    ByteArrayOutputStream outBuf = new ByteArrayOutputStream();
    ByteArrayOutputStream errBuf = new ByteArrayOutputStream();
    int code =
        BeamYamlCli.run(
            args,
            new PrintStream(outBuf, true, StandardCharsets.UTF_8),
            new PrintStream(errBuf, true, StandardCharsets.UTF_8));
    return new Result(
        code, outBuf.toString(StandardCharsets.UTF_8), errBuf.toString(StandardCharsets.UTF_8));
  }
}
