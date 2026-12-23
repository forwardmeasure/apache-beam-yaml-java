/*
 * Licensed to the Apache Software Foundation (ASF) under one or more contributor license
 * agreements. See the NOTICE file distributed with this work for additional information regarding
 * copyright ownership. The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with the License. You may obtain
 * a copy of the License at https://www.apache.org/licenses/LICENSE-2.0 Unless required by applicable
 * law or agreed to in writing, software distributed under the License is distributed on an "AS IS"
 * BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the License
 * for the specific language governing permissions and limitations under the License.
 */
package org.apache.beam.sdk.extensions.yaml.frontend.planning;

import com.fasterxml.jackson.databind.JsonNode;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import org.apache.beam.sdk.extensions.yaml.frontend.model.meta.Diagnostic;
import org.apache.beam.sdk.extensions.yaml.frontend.model.meta.SourceMap;

/** Pure schema-inference and declared-schema parsing helpers for {@link PipelinePlanner}. */
final class PlanSchemaInference {
  private PlanSchemaInference() {}

  static RowContract inferCreateSchema(
      JsonNode cfg, String yamlPath, SourceMap sourceMap, List<Diagnostic> diagnostics) {
    JsonNode elements = cfg.get("elements");
    if (elements == null || !elements.isArray() || elements.isEmpty()) {
      diagnostics.add(
          Diagnostic.error(
              "TYPE_001",
              sourceMap.originOf(yamlPath),
              "Create requires a non-empty list of homogeneous row mappings in \"elements\""));
      return null;
    }
    JsonNode first = elements.get(0);
    if (!first.isObject() || first.isEmpty()) {
      diagnostics.add(
          Diagnostic.error(
              "TYPE_001",
              sourceMap.originOf(yamlPath + "[0]"),
              "Create elements must be non-empty mappings"));
      return null;
    }
    List<FieldContract> fields = new ArrayList<>();
    Map<String, FieldContract> byName = new LinkedHashMap<>();
    Iterator<Map.Entry<String, JsonNode>> it = first.properties().iterator();
    while (it.hasNext()) {
      Map.Entry<String, JsonNode> e = it.next();
      FieldContract fc =
          inferFieldContract(
              e.getKey(), e.getValue(), yamlPath + "[0]." + e.getKey(), sourceMap, diagnostics);
      if (fc == null) {
        return null;
      }
      fields.add(fc);
      byName.put(fc.name(), fc);
    }

    for (int i = 1; i < elements.size(); i++) {
      JsonNode row = elements.get(i);
      String rowPath = yamlPath + "[" + i + "]";
      if (!row.isObject()) {
        diagnostics.add(
            Diagnostic.error(
                "TYPE_002",
                sourceMap.originOf(rowPath),
                "Create element at index " + i + " must be a mapping"));
        return null;
      }
      if (row.size() != byName.size()) {
        diagnostics.add(
            Diagnostic.error(
                "TYPE_002",
                sourceMap.originOf(rowPath),
                "Create element at index " + i + " has different fields than row 0",
                "Expected fields: " + String.join(", ", byName.keySet())));
        return null;
      }
      for (Map.Entry<String, FieldContract> entry : byName.entrySet()) {
        String name = entry.getKey();
        if (!row.has(name)) {
          diagnostics.add(
              Diagnostic.error(
                  "TYPE_002",
                  sourceMap.originOf(rowPath),
                  "Create element at index " + i + " is missing field \"" + name + "\""));
          return null;
        }
        FieldContract next =
            inferFieldContract(name, row.get(name), rowPath + "." + name, sourceMap, diagnostics);
        if (next == null) {
          return null;
        }
        if (next.type() != entry.getValue().type()
            || !Objects.equals(next.elementType(), entry.getValue().elementType())) {
          diagnostics.add(
              Diagnostic.error(
                  "TYPE_003",
                  sourceMap.originOf(rowPath + "." + name),
                  "Incompatible type for field \""
                      + name
                      + "\" in Create row "
                      + i
                      + ": expected "
                      + entry.getValue().type()
                      + ", got "
                      + next.type()));
          return null;
        }
      }
    }
    return new RowContract(fields);
  }

  static FieldContract inferFieldContract(
      String name, JsonNode val, String path, SourceMap sourceMap, List<Diagnostic> diagnostics) {
    if (val.isTextual()) {
      return FieldContract.of(name, FieldType.STRING, false);
    }
    if (val.isBoolean()) {
      return FieldContract.of(name, FieldType.BOOLEAN, false);
    }
    if (val.isIntegralNumber()) {
      return FieldContract.of(name, FieldType.INT64, false);
    }
    if (val.isFloatingPointNumber()) {
      return FieldContract.of(name, FieldType.DECIMAL, false);
    }
    if (val.isArray()) {
      if (val.isEmpty()) {
        diagnostics.add(
            Diagnostic.error(
                "TYPE_003",
                sourceMap.originOf(path),
                "Empty array in Create field \"" + name + "\" has ambiguous element type"));
        return null;
      }
      FieldContract firstEl =
          inferFieldContract(name + "[]", val.get(0), path + "[0]", sourceMap, diagnostics);
      if (firstEl == null) {
        return null;
      }
      return FieldContract.array(name, firstEl.type(), false);
    }
    diagnostics.add(
        Diagnostic.error(
            "TYPE_003",
            sourceMap.originOf(path),
            "Unsupported value type in Create field \""
                + name
                + "\" (all-null or mixed types require explicit schema)"));
    return null;
  }

  static RowContract parseDeclaredSchema(
      JsonNode schemaNode, String yamlPath, SourceMap sourceMap, List<Diagnostic> diagnostics) {
    if (schemaNode == null
        || schemaNode.isNull()
        || !schemaNode.isObject()
        || schemaNode.isEmpty()) {
      return null;
    }
    List<FieldContract> fields = new ArrayList<>();
    Iterator<Map.Entry<String, JsonNode>> it = schemaNode.properties().iterator();
    while (it.hasNext()) {
      Map.Entry<String, JsonNode> e = it.next();
      String rawType = e.getValue().asText("").toUpperCase(Locale.ROOT);
      FieldType ft =
          switch (rawType) {
            case "STRING" -> FieldType.STRING;
            case "BOOLEAN", "BOOL" -> FieldType.BOOLEAN;
            case "INT64", "INTEGER", "LONG", "INT" -> FieldType.INT64;
            case "DECIMAL" -> FieldType.DECIMAL;
            case "TIMESTAMP" -> FieldType.TIMESTAMP;
            case "BYTES" -> FieldType.BYTES;
            default -> {
              diagnostics.add(
                  Diagnostic.error(
                      "TYPE_015",
                      sourceMap.originOf(yamlPath + "." + e.getKey()),
                      "Unsupported declared schema type \""
                          + e.getValue().asText()
                          + "\" for field \""
                          + e.getKey()
                          + "\""));
              yield null;
            }
          };
      if (ft == null) {
        return null;
      }
      fields.add(FieldContract.of(e.getKey(), ft, false));
    }
    return new RowContract(fields);
  }
}
