package org.apache.beam.sdk.extensions.yaml.frontend.sql;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.io.IOException;
import java.io.Serializable;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.extensions.sql.BeamSqlUdf;
import org.apache.beam.sdk.extensions.sql.SqlTransform;
import org.apache.beam.sdk.io.TextIO;
import org.apache.beam.sdk.options.PipelineOptions;
import org.apache.beam.sdk.schemas.Schema;
import org.apache.beam.sdk.schemas.Schema.FieldType;
import org.apache.beam.sdk.transforms.Combine;
import org.apache.beam.sdk.transforms.Create;
import org.apache.beam.sdk.transforms.MapElements;
import org.apache.beam.sdk.transforms.PTransform;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.PCollectionTuple;
import org.apache.beam.sdk.values.PDone;
import org.apache.beam.sdk.values.Row;
import org.apache.beam.sdk.values.TupleTag;
import org.apache.beam.sdk.values.TypeDescriptors;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInfo;

/**
 * What FDP's declarative ingestion needs from Beam SQL (Calcite), checked on a real runner. Each
 * runner module extends this class and supplies its runner's options; every case then runs on that
 * runner. A case writes its output (and, where it has one, its error output) to files under {@code
 * target/sql-conformance/<runner>/<case>/}, and the test compares the files' records with the
 * expected records, so a case cannot pass without the runner having produced its output.
 *
 * <p>The cases are the shapes the ingestion design uses: column names with spaces and slashes (as
 * World-Check's {@code LAST NAME} and {@code E/I}), scalar functions, functions returning arrays,
 * maps and structured results, one-to-many through {@code UNNEST}, many-to-one through {@code GROUP
 * BY} with an aggregate function and through {@code ROW_NUMBER}, many-to-many through joins, {@code
 * UNION ALL}, null arguments reaching a function, and rows a function refuses going to the error
 * output.
 */
public abstract class SqlConformanceCases {

  /** The runner's pipeline options, new for each call. */
  protected abstract PipelineOptions newOptions();

  /** The runner's name: the directory the cases write under. */
  protected abstract String runnerName();

  // ---------------------------------------------------------------- inputs

  static final Schema WORLD_CHECK =
      Schema.builder()
          .addStringField("UID")
          .addNullableField("LAST NAME", FieldType.STRING)
          .addNullableField("E/I", FieldType.STRING)
          .addNullableField("KEYWORDS", FieldType.STRING)
          .addNullableField("CITIZENSHIP", FieldType.STRING)
          .addInt64Field("SEQ")
          .build();

  static final Schema SDN =
      Schema.builder().addInt64Field("ent_num").addStringField("name").build();

  static final Schema ALT =
      Schema.builder().addInt64Field("ent_num").addStringField("alt_name").build();

  static final Schema KEYWORD_ROWS =
      Schema.builder().addStringField("uid").addStringField("keyword").build();

  static final Schema RAW_COUNTS =
      Schema.builder().addStringField("uid").addNullableField("count", FieldType.STRING).build();

  private static List<Row> worldCheckRows() {
    return List.of(
        Row.withSchema(WORLD_CHECK)
            .addValues("1", "  smith ", "I", "A;B;A", "France;Atlantis;France", 1L)
            .build(),
        Row.withSchema(WORLD_CHECK).addValues("2", null, "E", null, null, 1L).build());
  }

  private static List<Row> deltaRows() {
    return List.of(
        Row.withSchema(WORLD_CHECK).addValues("1", "A", "I", null, null, 1L).build(),
        Row.withSchema(WORLD_CHECK).addValues("1", "C", "I", null, null, 3L).build(),
        Row.withSchema(WORLD_CHECK).addValues("1", "B", "I", null, null, 2L).build(),
        Row.withSchema(WORLD_CHECK).addValues("2", "X", "E", null, null, 1L).build());
  }

  private static List<Row> sdnRows() {
    return List.of(
        Row.withSchema(SDN).addValues(10L, "ACME").build(),
        Row.withSchema(SDN).addValues(11L, "BETA").build(),
        Row.withSchema(SDN).addValues(12L, "GAMMA").build());
  }

  private static List<Row> altRows() {
    return List.of(
        Row.withSchema(ALT).addValues(10L, "ACME LTD").build(),
        Row.withSchema(ALT).addValues(10L, "ACME CO").build(),
        Row.withSchema(ALT).addValues(11L, "BETA SA").build(),
        Row.withSchema(ALT).addValues(99L, "ORPHAN").build());
  }

  // ---------------------------------------------------------------- functions

  /** Trims and upper-cases; null stays null. */
  public static final class TrimUpper implements BeamSqlUdf {
    public static String eval(String value) {
      return value == null ? null : value.strip().toUpperCase(java.util.Locale.ROOT);
    }
  }

  /** Says whether the function was called with a null argument. */
  public static final class NullMarker implements BeamSqlUdf {
    public static String eval(String value) {
      return value == null ? "<null reached function>" : value;
    }
  }

  /** Splits on a separator, keeping every entry and its order (duplicates included). */
  public static final class SplitList implements BeamSqlUdf {
    public static List<String> eval(String value, String separator) {
      if (value == null) return List.of();
      List<String> out = new ArrayList<>();
      for (String part : value.split(java.util.regex.Pattern.quote(separator), -1)) {
        String trimmed = part.strip();
        if (!trimmed.isEmpty()) out.add(trimmed);
      }
      return out;
    }
  }

  private static final Map<String, String> COUNTRIES = Map.of("France", "FR", "Germany", "DE");

  /** Converted and unconverted parts as a map of arrays. */
  public static final class CountriesMap implements BeamSqlUdf {
    public static Map<String, List<String>> eval(String value) {
      List<String> codes = new ArrayList<>();
      List<String> unresolved = new ArrayList<>();
      for (String name : SplitList.eval(value, ";")) {
        String code = COUNTRIES.get(name);
        if (code == null) unresolved.add(name);
        else codes.add(code);
      }
      Map<String, List<String>> out = new LinkedHashMap<>();
      out.put("codes", codes);
      out.put("unresolved", unresolved);
      return out;
    }
  }

  /** Converted and unconverted parts as a Java class with public fields. */
  public static final class CountriesStruct implements BeamSqlUdf {
    public static CountryParts eval(String value) {
      Map<String, List<String>> parts = CountriesMap.eval(value);
      return new CountryParts(parts.get("codes"), parts.get("unresolved"));
    }
  }

  /** The structured result {@link CountriesStruct} returns. */
  public static final class CountryParts implements Serializable {
    public final List<String> codes;
    public final List<String> unresolved;

    public CountryParts(List<String> codes, List<String> unresolved) {
      this.codes = codes;
      this.unresolved = unresolved;
    }
  }

  /** Each entry with its position, as an array of maps. */
  public static final class Labelled implements BeamSqlUdf {
    public static List<Map<String, String>> eval(String value) {
      List<Map<String, String>> out = new ArrayList<>();
      List<String> entries = SplitList.eval(value, ";");
      for (int i = 0; i < entries.size(); i++) {
        Map<String, String> entry = new LinkedHashMap<>();
        entry.put("position", String.valueOf(i + 1));
        entry.put("value", entries.get(i));
        out.add(entry);
      }
      return out;
    }
  }

  /** One property of one entity fragment. */
  public static final class Fragment implements BeamSqlUdf {
    public static Map<String, List<String>> eval(String property, String value) {
      Map<String, List<String>> out = new TreeMap<>();
      out.put(property, value == null ? List.of() : List.of(value));
      return out;
    }
  }

  /** Merges fragments' property maps: values appended, sorted for a stable comparison. */
  public static final class MergeFragments
      extends Combine.CombineFn<
          Map<String, List<String>>, Map<String, List<String>>, Map<String, List<String>>> {
    @Override
    public Map<String, List<String>> createAccumulator() {
      return new TreeMap<>();
    }

    @Override
    public Map<String, List<String>> addInput(
        Map<String, List<String>> acc, Map<String, List<String>> input) {
      input.forEach((k, v) -> acc.computeIfAbsent(k, x -> new ArrayList<>()).addAll(v));
      return acc;
    }

    @Override
    public Map<String, List<String>> mergeAccumulators(Iterable<Map<String, List<String>>> accs) {
      Map<String, List<String>> out = new TreeMap<>();
      for (Map<String, List<String>> acc : accs) addInput(out, acc);
      return out;
    }

    @Override
    public Map<String, List<String>> extractOutput(Map<String, List<String>> acc) {
      Map<String, List<String>> out = new TreeMap<>();
      acc.forEach((k, v) -> out.put(k, v.stream().sorted().toList()));
      return out;
    }
  }

  /** Joins a key literal and key values: stands in for a hashed entity id. */
  public static final class EntityKey implements BeamSqlUdf {
    public static String eval(String literal, List<String> keys) {
      return literal + ":" + String.join("|", keys);
    }
  }

  /** Parses a non-negative integer; anything else is refused with an exception. */
  public static final class StrictCount implements BeamSqlUdf {
    public static Long eval(String value) {
      if (value == null) return null;
      long parsed = Long.parseLong(value.strip());
      if (parsed < 0) throw new IllegalArgumentException("negative_count: " + value);
      return parsed;
    }
  }

  /** Aggregate: every input, sorted, duplicates kept. */
  public static final class CollectSorted
      extends Combine.CombineFn<String, List<String>, List<String>> {
    @Override
    public List<String> createAccumulator() {
      return new ArrayList<>();
    }

    @Override
    public List<String> addInput(List<String> acc, String input) {
      acc.add(input);
      return acc;
    }

    @Override
    public List<String> mergeAccumulators(Iterable<List<String>> accs) {
      List<String> out = new ArrayList<>();
      for (List<String> acc : accs) out.addAll(acc);
      return out;
    }

    @Override
    public List<String> extractOutput(List<String> acc) {
      List<String> out = new ArrayList<>(acc);
      out.sort(Comparator.naturalOrder());
      return out;
    }
  }

  // ---------------------------------------------------------------- cases

  @Test
  void quotedColumnNamesAndScalarFunction(TestInfo test) throws IOException {
    assertCase(
        test,
        p ->
            input(p, WORLD_CHECK, worldCheckRows())
                .apply(
                    SqlTransform.query(
                            "SELECT `UID` AS uid, trim_upper(`LAST NAME`) AS last_name,"
                                + " `E/I` AS ei FROM PCOLLECTION")
                        .registerUdf("trim_upper", TrimUpper.class)),
        List.of("{uid=1, last_name=SMITH, ei=I}", "{uid=2, last_name=null, ei=E}"));
  }

  @Test
  void nullArgumentReachesFunction(TestInfo test) throws IOException {
    assertCase(
        test,
        p ->
            input(p, WORLD_CHECK, worldCheckRows())
                .apply(
                    SqlTransform.query(
                            "SELECT `UID` AS uid, null_marker(`LAST NAME`) AS marked"
                                + " FROM PCOLLECTION")
                        .registerUdf("null_marker", NullMarker.class)),
        List.of("{uid=1, marked=  smith }", "{uid=2, marked=<null reached function>}"));
  }

  @Test
  void functionReturningArrayKeepsDuplicates(TestInfo test) throws IOException {
    assertCase(
        test,
        p ->
            input(p, WORLD_CHECK, worldCheckRows())
                .apply(
                    SqlTransform.query(
                            "SELECT `UID` AS uid, split_list(KEYWORDS, ';') AS keywords"
                                + " FROM PCOLLECTION")
                        .registerUdf("split_list", SplitList.class)),
        List.of("{uid=1, keywords=[A, B, A]}", "{uid=2, keywords=[]}"));
  }

  @Test
  void oneToManyThroughUnnest(TestInfo test) throws IOException {
    assertCase(
        test,
        p ->
            input(p, WORLD_CHECK, worldCheckRows())
                .apply(
                    SqlTransform.query(
                            "SELECT w.`UID` AS uid, k.keyword AS keyword FROM PCOLLECTION AS w"
                                + " CROSS JOIN UNNEST(split_list(w.KEYWORDS, ';')) AS k(keyword)")
                        .registerUdf("split_list", SplitList.class)),
        List.of("{uid=1, keyword=A}", "{uid=1, keyword=A}", "{uid=1, keyword=B}"));
  }

  @Test
  void functionReturningMapOfConvertedAndUnconverted(TestInfo test) throws IOException {
    assertCase(
        test,
        p ->
            input(p, WORLD_CHECK, worldCheckRows())
                .apply(
                    SqlTransform.query(
                            "SELECT t.uid AS uid, t.c['codes'] AS codes,"
                                + " t.c['unresolved'] AS unresolved FROM (SELECT `UID` AS uid,"
                                + " countries_map(CITIZENSHIP) AS c FROM PCOLLECTION) AS t")
                        .registerUdf("countries_map", CountriesMap.class)),
        List.of(
            "{uid=1, codes=[FR, FR], unresolved=[Atlantis]}", "{uid=2, codes=[], unresolved=[]}"));
  }

  /**
   * A function returning a Java class is opaque to Calcite (Beam maps only primitives, strings,
   * dates, byte arrays, {@code List} and {@code Map} to SQL types; checked in 2.78.0's {@code
   * CalciteUtils.sqlTypeWithAutoCast}), so its fields cannot be selected. Structured results are
   * built with arrays, maps, or SQL's row constructor instead. This case fails when Beam starts
   * supporting it, which is the signal to revisit that rule.
   */
  @Test
  void functionReturningJavaClassIsOpaqueToSql(TestInfo test) throws IOException {
    Pipeline p = Pipeline.create(newOptions());
    PCollection<Row> rows = input(p, WORLD_CHECK, worldCheckRows());
    Exception refused =
        org.junit.jupiter.api.Assertions.assertThrows(
            Exception.class,
            () ->
                rows.apply(
                    SqlTransform.query(
                            "SELECT t.uid AS uid, t.c.codes AS codes FROM (SELECT `UID` AS uid,"
                                + " countries_struct(CITIZENSHIP) AS c FROM PCOLLECTION) AS t")
                        .registerUdf("countries_struct", CountriesStruct.class)));
    org.junit.jupiter.api.Assertions.assertTrue(
        String.valueOf(refused.getCause()).contains("Column 'c.codes' not found"),
        () -> String.valueOf(refused.getCause()));
  }

  @Test
  void functionReturningArrayOfMaps(TestInfo test) throws IOException {
    assertCase(
        test,
        p ->
            input(p, WORLD_CHECK, worldCheckRows())
                .apply(
                    SqlTransform.query(
                            "SELECT `UID` AS uid, labelled(KEYWORDS) AS entries FROM PCOLLECTION")
                        .registerUdf("labelled", Labelled.class)),
        List.of(
            "{uid=1, entries=[{position=1, value=A}, {position=2, value=B}, {position=3,"
                + " value=A}]}",
            "{uid=2, entries=[]}"));
  }

  @Test
  void rowConstructorBuildsNestedRecords(TestInfo test) throws IOException {
    assertCase(
        test,
        p ->
            input(p, WORLD_CHECK, worldCheckRows())
                .apply(
                    SqlTransform.query(
                        "SELECT `UID` AS uid, ROW(`E/I`, `LAST NAME`) AS profile"
                            + " FROM PCOLLECTION")),
        List.of(
            "{uid=1, profile={EXPR$0=I, EXPR$1=  smith }}",
            "{uid=2, profile={EXPR$0=E, EXPR$1=null}}"));
  }

  /**
   * Beam's SQL parser accepts no row type in {@code CAST}, neither standard {@code ROW(name type,
   * ...)} nor {@code ROW<name type, ...>} (2.78.0), so SQL cannot name a nested record's fields.
   * Nested records of the target layout come from functions (maps, arrays of maps) and are made
   * into the layout's typed rows after the query. This case fails when Beam accepts it.
   */
  @Test
  void rowCastIsNotInBeamsDialect(TestInfo test) {
    Pipeline p = Pipeline.create(newOptions());
    PCollection<Row> rows = input(p, WORLD_CHECK, worldCheckRows());
    Exception refused =
        org.junit.jupiter.api.Assertions.assertThrows(
            Exception.class,
            () ->
                rows.apply(
                    SqlTransform.query(
                        "SELECT `UID` AS uid, CAST(ROW(`E/I`, `LAST NAME`) AS"
                            + " ROW(indicator VARCHAR, last_name VARCHAR)) AS profile"
                            + " FROM PCOLLECTION")));
    org.junit.jupiter.api.Assertions.assertTrue(
        String.valueOf(refused.getCause()).contains("indicator"),
        () -> String.valueOf(refused.getCause()));
  }

  /**
   * Beam's Calcite dialect has no {@code ARRAY_AGG} (2.78.0: "No match found for function signature
   * ARRAY_AGG"), so arrays are built by functions (an aggregate function returning a {@code List},
   * or a scalar function returning one). This case fails when Beam adds it.
   */
  @Test
  void arrayAggIsNotInBeamsDialect(TestInfo test) {
    Pipeline p = Pipeline.create(newOptions());
    PCollection<Row> rows =
        input(p, KEYWORD_ROWS, List.of(Row.withSchema(KEYWORD_ROWS).addValues("1", "a").build()));
    Exception refused =
        org.junit.jupiter.api.Assertions.assertThrows(
            Exception.class,
            () ->
                rows.apply(
                    SqlTransform.query(
                        "SELECT uid, ARRAY_AGG(keyword) AS k FROM PCOLLECTION GROUP BY uid")));
    org.junit.jupiter.api.Assertions.assertTrue(
        String.valueOf(refused.getCause()).contains("ARRAY_AGG"),
        () -> String.valueOf(refused.getCause()));
  }

  /** FollowTheMoney-style {@code columns:} (several columns into one multi-valued property). */
  @Test
  void arrayConstructorFromColumns(TestInfo test) throws IOException {
    assertCase(
        test,
        p ->
            input(p, WORLD_CHECK, worldCheckRows())
                .apply(
                    SqlTransform.query(
                        "SELECT `UID` AS uid, ARRAY[`LAST NAME`, `E/I`] AS names FROM"
                            + " PCOLLECTION")),
        List.of("{uid=1, names=[  smith , I]}", "{uid=2, names=[null, E]}"));
  }

  /** FollowTheMoney-style {@code join:} (columns concatenated) and {@code literal:}. */
  @Test
  void concatenationAndLiterals(TestInfo test) throws IOException {
    assertCase(
        test,
        p ->
            input(p, WORLD_CHECK, worldCheckRows())
                .apply(
                    SqlTransform.query(
                        "SELECT `UID` AS uid, `E/I` || ' ' || `UID` AS joined,"
                            + " 'GB' AS jurisdiction FROM PCOLLECTION")),
        List.of("{uid=1, joined=I 1, jurisdiction=GB}", "{uid=2, joined=E 2, jurisdiction=GB}"));
  }

  /**
   * FollowTheMoney-style entity keys: a function over a key literal and a list of key columns, so
   * one function serves any number of keys, and an entity reference is the same call.
   */
  @Test
  void functionTakingAnArrayOfKeys(TestInfo test) throws IOException {
    assertCase(
        test,
        p ->
            input(p, WORLD_CHECK, worldCheckRows())
                .apply(
                    SqlTransform.query(
                            "SELECT entity_key('Person', ARRAY[`UID`, `E/I`]) AS person,"
                                + " entity_key('Membership', ARRAY[`UID`]) AS membership"
                                + " FROM PCOLLECTION")
                        .registerUdf("entity_key", EntityKey.class)),
        List.of(
            "{person=Person:1|I, membership=Membership:1}",
            "{person=Person:2|E, membership=Membership:2}"));
  }

  @Test
  void manyToOneThroughAggregateFunction(TestInfo test) throws IOException {
    List<Row> rows =
        Stream.of(new String[][] {{"1", "b"}, {"1", "a"}, {"1", "b"}, {"2", "z"}})
            .map(r -> Row.withSchema(KEYWORD_ROWS).addValues(r[0], r[1]).build())
            .toList();
    assertCase(
        test,
        p ->
            input(p, KEYWORD_ROWS, rows)
                .apply(
                    SqlTransform.query(
                            "SELECT uid, collect_sorted(keyword) AS keywords FROM PCOLLECTION"
                                + " GROUP BY uid")
                        .registerUdaf("collect_sorted", new CollectSorted())),
        List.of("{uid=1, keywords=[a, b, b]}", "{uid=2, keywords=[z]}"));
  }

  /**
   * FollowTheMoney-style fragment merging: several entity blocks (here two queries in a UNION ALL)
   * emit partial property maps for the same entity id, and an aggregate function merges them,
   * keeping every value (duplicates included).
   */
  @Test
  void mergingEntityFragmentsThroughAggregateOverMaps(TestInfo test) throws IOException {
    List<Row> rows =
        Stream.of(new String[][] {{"1", "b"}, {"1", "a"}, {"2", "z"}})
            .map(r -> Row.withSchema(KEYWORD_ROWS).addValues(r[0], r[1]).build())
            .toList();
    assertCase(
        test,
        p ->
            input(p, KEYWORD_ROWS, rows)
                .apply(
                    SqlTransform.query(
                            "SELECT id, merge_fragments(props) AS props FROM ("
                                + " SELECT uid AS id, fragment('keyword', keyword) AS props"
                                + " FROM PCOLLECTION"
                                + " UNION ALL"
                                + " SELECT uid AS id, fragment('source', 'wc:' || uid) AS props"
                                + " FROM PCOLLECTION) AS f GROUP BY id")
                        .registerUdf("fragment", Fragment.class)
                        .registerUdaf("merge_fragments", new MergeFragments())),
        List.of(
            "{id=1, props={keyword=[a, b], source=[wc:1, wc:1]}}",
            "{id=2, props={keyword=[z], source=[wc:2]}}"));
  }

  @Test
  void lastChangePerKeyThroughRowNumber(TestInfo test) throws IOException {
    assertCase(
        test,
        p ->
            input(p, WORLD_CHECK, deltaRows())
                .apply(
                    SqlTransform.query(
                        "SELECT uid, name FROM (SELECT `UID` AS uid, `LAST NAME` AS name,"
                            + " ROW_NUMBER() OVER (PARTITION BY `UID` ORDER BY SEQ DESC) AS rn"
                            + " FROM PCOLLECTION) AS t WHERE rn = 1")),
        List.of("{uid=1, name=C}", "{uid=2, name=X}"));
  }

  @Test
  void lastChangePerKeyThroughGroupByAndJoin(TestInfo test) throws IOException {
    assertCase(
        test,
        p ->
            input(p, WORLD_CHECK, deltaRows())
                .apply(
                    SqlTransform.query(
                        "SELECT d.`UID` AS uid, d.`LAST NAME` AS name FROM PCOLLECTION AS d"
                            + " JOIN (SELECT `UID` AS u, MAX(SEQ) AS s FROM PCOLLECTION"
                            + " GROUP BY `UID`) AS m ON d.`UID` = m.u AND d.SEQ = m.s")),
        List.of("{uid=1, name=C}", "{uid=2, name=X}"));
  }

  @Test
  void manyToManyThroughInnerJoin(TestInfo test) throws IOException {
    assertCase(
        test,
        p ->
            sdnAndAlt(p)
                .apply(
                    SqlTransform.query(
                        "SELECT s.ent_num, s.name, a.alt_name FROM sdn AS s"
                            + " JOIN alt AS a ON s.ent_num = a.ent_num")),
        List.of(
            "{ent_num=10, name=ACME, alt_name=ACME CO}",
            "{ent_num=10, name=ACME, alt_name=ACME LTD}",
            "{ent_num=11, name=BETA, alt_name=BETA SA}"));
  }

  @Test
  void leftJoinKeepsUnmatchedRecords(TestInfo test) throws IOException {
    assertCase(
        test,
        p ->
            sdnAndAlt(p)
                .apply(
                    SqlTransform.query(
                        "SELECT s.ent_num, s.name, a.alt_name FROM sdn AS s"
                            + " LEFT JOIN alt AS a ON s.ent_num = a.ent_num")),
        List.of(
            "{ent_num=10, name=ACME, alt_name=ACME CO}",
            "{ent_num=10, name=ACME, alt_name=ACME LTD}",
            "{ent_num=11, name=BETA, alt_name=BETA SA}",
            "{ent_num=12, name=GAMMA, alt_name=null}"));
  }

  @Test
  void unionAllKeepsDuplicates(TestInfo test) throws IOException {
    assertCase(
        test,
        p ->
            sdnAndAlt(p)
                .apply(
                    SqlTransform.query(
                        "SELECT ent_num FROM sdn UNION ALL SELECT ent_num FROM alt")),
        List.of(
            "{ent_num=10}",
            "{ent_num=10}",
            "{ent_num=10}",
            "{ent_num=11}",
            "{ent_num=11}",
            "{ent_num=12}",
            "{ent_num=99}"));
  }

  @Test
  void refusedRowsGoToErrorOutput(TestInfo test) throws IOException {
    List<Row> rows =
        Stream.of(new String[][] {{"1", "3"}, {"2", "-1"}, {"3", "x"}, {"4", null}})
            .map(r -> Row.withSchema(RAW_COUNTS).addValues(r[0], r[1]).build())
            .toList();
    Path dir = caseDir(test);
    Pipeline p = Pipeline.create(newOptions());
    input(p, RAW_COUNTS, rows)
        .apply(
            SqlTransform.query("SELECT uid, strict_count(`count`) AS n FROM PCOLLECTION")
                .registerUdf("strict_count", StrictCount.class)
                .withErrorsTransformer(new WriteRows(dir.resolve("errors").toString())))
        .apply(new WriteRows(dir.resolve("out").toString()));
    p.run().waitUntilFinish();

    assertEquals(
        List.of("{uid=1, n=3}", "{uid=4, n=null}"), readRecords(dir, "out"), "main output");
    List<String> errors = readRecords(dir, "errors");
    assertEquals(2, errors.size(), () -> "error output: " + errors);
    assertEquals(
        2,
        errors.stream().filter(e -> e.contains("uid=2") || e.contains("uid=3")).count(),
        () -> "error output names the refused rows: " + errors);
  }

  // ---------------------------------------------------------------- harness

  private interface CaseBody {
    PCollection<Row> build(Pipeline p);
  }

  private void assertCase(TestInfo test, CaseBody body, List<String> expected) throws IOException {
    Path dir = caseDir(test);
    Pipeline p = Pipeline.create(newOptions());
    body.build(p).apply(new WriteRows(dir.resolve("out").toString()));
    p.run().waitUntilFinish();
    List<String> sortedExpected = new ArrayList<>(expected);
    sortedExpected.sort(Comparator.naturalOrder());
    assertEquals(sortedExpected, readRecords(dir, "out"));
  }

  private Path caseDir(TestInfo test) throws IOException {
    Path dir =
        Path.of(
                "target",
                "sql-conformance",
                runnerName(),
                test.getTestMethod().orElseThrow().getName())
            .toAbsolutePath();
    if (Files.exists(dir)) {
      try (Stream<Path> walk = Files.walk(dir)) {
        for (Path path : walk.sorted(Comparator.reverseOrder()).toList()) Files.delete(path);
      }
    }
    Files.createDirectories(dir);
    return dir;
  }

  private static List<String> readRecords(Path dir, String prefix) throws IOException {
    List<String> lines = new ArrayList<>();
    try (Stream<Path> files = Files.list(dir)) {
      for (Path file :
          files.filter(f -> f.getFileName().toString().startsWith(prefix + "-")).toList()) {
        lines.addAll(Files.readAllLines(file, StandardCharsets.UTF_8));
      }
    }
    lines.sort(Comparator.naturalOrder());
    return lines;
  }

  private static PCollection<Row> input(Pipeline p, Schema schema, List<Row> rows) {
    return p.apply(Create.of(rows).withRowSchema(schema));
  }

  private static PCollectionTuple sdnAndAlt(Pipeline p) {
    return PCollectionTuple.of(new TupleTag<>("sdn"), input(p, SDN, sdnRows()))
        .and(new TupleTag<>("alt"), input(p, ALT, altRows()));
  }

  /** Writes each row as one line, in a fixed text form, to files starting with a prefix. */
  static final class WriteRows extends PTransform<PCollection<Row>, PDone> {
    private final String prefix;

    WriteRows(String prefix) {
      this.prefix = prefix;
    }

    @Override
    public PDone expand(PCollection<Row> rows) {
      return rows.apply(
              "Format",
              MapElements.into(TypeDescriptors.strings()).via(SqlConformanceCases::format))
          .apply("Write", TextIO.write().to(prefix).withSuffix(".txt"));
    }
  }

  static String format(Object value) {
    if (value == null) return "null";
    if (value instanceof Row row) {
      return row.getSchema().getFields().stream()
          .map(f -> f.getName() + "=" + format(row.getValue(f.getName())))
          .collect(Collectors.joining(", ", "{", "}"));
    }
    if (value instanceof Map<?, ?> map) {
      Map<String, String> sorted = new TreeMap<>();
      map.forEach((k, v) -> sorted.put(String.valueOf(k), format(v)));
      return sorted.toString();
    }
    if (value instanceof Collection<?> items) {
      return items.stream()
          .map(SqlConformanceCases::format)
          .collect(Collectors.joining(", ", "[", "]"));
    }
    if (value instanceof Object[] items) return format(Arrays.asList(items));
    return value.toString();
  }
}
