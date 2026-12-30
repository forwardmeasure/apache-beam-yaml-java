package org.apache.beam.sdk.extensions.yaml.frontend.sql;

import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.TreeSet;
import org.apache.beam.sdk.extensions.sql.meta.provider.UdfUdafProvider;

/**
 * The function packs a deployment offers to SQL steps, each under a name and version such as {@code
 * fdp.core@1}. A pack is Beam's own {@link UdfUdafProvider}. A step names the packs it uses in
 * {@code functions:}; only those are registered for its query, and a name two of them define is
 * refused.
 */
public final class FunctionPacks {

  private final Map<String, UdfUdafProvider> byName;

  private FunctionPacks(Map<String, UdfUdafProvider> byName) {
    this.byName = Collections.unmodifiableMap(new LinkedHashMap<>(byName));
  }

  public static FunctionPacks none() {
    return new FunctionPacks(Map.of());
  }

  /** Packs keyed by {@code name@version}. */
  public static FunctionPacks of(Map<String, UdfUdafProvider> packs) {
    for (String key : packs.keySet()) {
      if (!key.matches("[a-z][a-z0-9_.-]*@[0-9]+")) {
        throw new IllegalArgumentException(
            "Function pack '" + key + "' must be named name@version, for example fdp.core@1");
      }
    }
    return new FunctionPacks(packs);
  }

  public FunctionPacks with(String nameAndVersion, UdfUdafProvider pack) {
    Objects.requireNonNull(pack, "pack");
    if (byName.containsKey(nameAndVersion)) {
      throw new IllegalArgumentException("Function pack '" + nameAndVersion + "' is already added");
    }
    Map<String, UdfUdafProvider> copy = new LinkedHashMap<>(byName);
    copy.put(nameAndVersion, pack);
    return of(copy);
  }

  public Map<String, UdfUdafProvider> all() {
    return byName;
  }

  /** The packs {@code names} asks for, in order; an unknown pack is refused. */
  public List<UdfUdafProvider> select(List<String> names) {
    List<UdfUdafProvider> out = new ArrayList<>(names.size());
    for (String name : names) {
      UdfUdafProvider pack = byName.get(name);
      if (pack == null) {
        throw new IllegalArgumentException(
            "Function pack '"
                + name
                + "' is not available; available: "
                + new TreeSet<>(byName.keySet()));
      }
      out.add(pack);
    }
    return out;
  }
}
