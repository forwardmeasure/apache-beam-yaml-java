package org.apache.beam.sdk.extensions.yaml.frontend.planning;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import org.apache.beam.sdk.extensions.yaml.frontend.model.Document;
import org.apache.beam.sdk.extensions.yaml.frontend.model.InputSpec;
import org.apache.beam.sdk.extensions.yaml.frontend.model.OutputRef;
import org.apache.beam.sdk.extensions.yaml.frontend.model.PipelineSpec;
import org.apache.beam.sdk.extensions.yaml.frontend.model.TransformSpec;
import org.apache.beam.sdk.extensions.yaml.frontend.model.WindowingSpec;
import org.apache.beam.sdk.extensions.yaml.frontend.model.meta.Diagnostic;
import org.apache.beam.sdk.extensions.yaml.frontend.model.meta.Outcome;
import org.apache.beam.sdk.extensions.yaml.frontend.model.meta.SourceId;
import org.apache.beam.sdk.extensions.yaml.frontend.model.meta.SourceMap;

/**
 * Authoritative pure-Java planner converting a {@link Document} (with optional {@link SourceMap})
 * into an immutable, validated {@link ExecutionPlan}.
 *
 * <p>Implements expansion (chains, source/sink shorthand, nested composites, implicit Flatten),
 * scope-local symbol resolution (forward references, ambiguity, full cycle reporting), binding
 * selection, language guards (rejecting Python and unsupported languages before submission),
 * topological schema/boundedness/window inference, and deterministic plan digest calculation.
 */
public final class PipelinePlanner {

  private static final ObjectMapper JSON =
      org.apache.beam.sdk.extensions.yaml.frontend.model.BeamJson.mapper();
  private static final Set<String> ALLOWED_LANGUAGES = Set.of("java", "generic");

  private final BindingCatalogue catalogue;

  public PipelinePlanner() {
    this(BindingCatalogue.standard());
  }

  public PipelinePlanner(BindingCatalogue catalogue) {
    this.catalogue = Objects.requireNonNull(catalogue, "catalogue");
  }

  public BindingCatalogue catalogue() {
    return catalogue;
  }

  public Outcome<ExecutionPlan> plan(Document document) {
    return plan(document, SourceMap.empty(SourceId.programmatic("document")));
  }

  public Outcome<ExecutionPlan> plan(Document document, SourceMap sourceMap) {
    Objects.requireNonNull(document, "document");
    Objects.requireNonNull(sourceMap, "sourceMap");

    List<Diagnostic> diagnostics = new ArrayList<>();
    PipelineSpec pipeline = document.pipeline();
    if (pipeline == null) {
      return Outcome.failure(
          Diagnostic.error(
              "GRAPH_000",
              sourceMap.originOf("$.pipeline"),
              "Document is missing required \"pipeline\" section"));
    }

    WindowContract rootWindow =
        pipeline.windowing() == null
            ? WindowContract.GLOBAL
            : toWindowContract(
                pipeline.windowing(), "$.pipeline.windowing", sourceMap, diagnostics);

    // Stage 3: Expand pipeline graph into flat DraftNode list with explicit scopes
    List<DraftNode> drafts = new ArrayList<>();
    Map<String, Scope> scopes = new LinkedHashMap<>();
    ExpansionState state = new ExpansionState(sourceMap, diagnostics, drafts, scopes);

    String rootType = pipeline.type() == null ? "composite" : pipeline.type();
    boolean isChain = "chain".equals(rootType);
    List<TransformSpec> rootTransforms =
        assembleTransforms(
            pipeline.source(),
            pipeline.transforms(),
            pipeline.extraTransforms(),
            pipeline.sink(),
            isChain);
    expandScope("", "$.pipeline", rootTransforms, isChain, null, null, rootWindow, state);

    if (hasErrors(diagnostics)) {
      return Outcome.failure(diagnostics);
    }

    // Stage 4: Resolve references per scope & build adjacency
    Map<String, DraftNode> byId = new LinkedHashMap<>();
    for (DraftNode d : drafts) {
      byId.put(d.nodeId, d);
    }
    List<DraftNode> implicitFlattens = new ArrayList<>();
    for (DraftNode d : drafts) {
      resolveInputs(d, byId, scopes, implicitFlattens, state);
    }
    for (DraftNode fl : implicitFlattens) {
      drafts.add(fl);
      byId.put(fl.nodeId, fl);
    }

    if (hasErrors(diagnostics)) {
      return Outcome.failure(diagnostics);
    }

    // Stage 4b: Detect cycles and produce deterministic topological order
    List<DraftNode> ordered = topologicalSort(drafts, byId, sourceMap, diagnostics);
    if (hasErrors(diagnostics)) {
      return Outcome.failure(diagnostics);
    }

    // Stage 5–7: Select bindings, check languages, infer schemas/boundedness/windowing
    List<PlannedNode> plannedNodes = new ArrayList<>(ordered.size());
    Map<String, PlannedNode> plannedById = new LinkedHashMap<>();
    Map<OutputRef, CollectionContract> allOutputs = new LinkedHashMap<>();
    Set<String> consumedErrorOutputs = new LinkedHashSet<>();

    for (DraftNode d : ordered) {
      for (PlannedEdge e : d.resolvedEdges) {
        if (!e.source().isMain()) {
          consumedErrorOutputs.add(e.source().format());
        }
      }
    }

    for (DraftNode d : ordered) {
      BindingDescriptor binding = catalogue.find(d.type).orElse(null);
      if (binding == null) {
        diagnostics.add(
            Diagnostic.error(
                "FEATURE_001",
                sourceMap.originOf(d.yamlPath + ".type"),
                "Unsupported transform type \""
                    + d.type
                    + "\" in pure-Java profile \""
                    + catalogue.profile()
                    + "\"",
                "Supported types: "
                    + String.join(", ", new java.util.TreeSet<>(catalogue.supportedTypes()))));
        continue;
      }

      // Check language field if present in config
      if (d.config != null && d.config.has("language") && d.config.get("language").isTextual()) {
        String lang = d.config.get("language").asText().trim().toLowerCase(Locale.ROOT);
        if (!ALLOWED_LANGUAGES.contains(lang)) {
          diagnostics.add(
              Diagnostic.error(
                  "FEATURE_002",
                  sourceMap.originOf(d.yamlPath + ".config.language"),
                  "Unsupported language \""
                      + d.config.get("language").asText()
                      + "\" on transform \""
                      + d.nodeId
                      + "\". Pure-Java execution permits no Python or external runtime fallback."));
          continue;
        }
      }

      String declaredError = extractErrorOutput(d.config);
      if (declaredError != null && !binding.supportsErrorOutput()) {
        diagnostics.add(
            Diagnostic.error(
                "FEATURE_003",
                sourceMap.originOf(d.yamlPath + ".config.error_handling.output"),
                "Transform \""
                    + d.type
                    + "\" does not support declared error_handling output \""
                    + declaredError
                    + "\""));
        continue;
      }

      Map<String, CollectionContract> nodeOutputs =
          inferOutputs(d, binding, plannedById, sourceMap, diagnostics);
      if (nodeOutputs == null) {
        continue;
      }

      PlannedNode planned =
          new PlannedNode(
              d.nodeId,
              d.declaredName,
              d.type,
              binding.bindingId(),
              binding.version(),
              d.beamLabel,
              d.scopePath,
              d.config,
              d.windowing,
              d.resolvedEdges,
              nodeOutputs,
              declaredError,
              binding.sink(),
              sourceMap.originOf(d.yamlPath));
      plannedNodes.add(planned);
      plannedById.put(planned.nodeId(), planned);

      for (Map.Entry<String, CollectionContract> entry : nodeOutputs.entrySet()) {
        if ("main".equals(entry.getKey())) {
          allOutputs.put(OutputRef.main(planned.nodeId()), entry.getValue());
        } else {
          allOutputs.put(OutputRef.of(planned.nodeId(), entry.getKey()), entry.getValue());
        }
      }
    }

    if (hasErrors(diagnostics)) {
      return Outcome.failure(diagnostics);
    }

    String digest = computeDigest(catalogue.profile(), plannedNodes);
    ExecutionPlan plan = new ExecutionPlan(catalogue.profile(), digest, plannedNodes, allOutputs);
    return diagnostics.isEmpty() ? Outcome.success(plan) : Outcome.success(plan, diagnostics);
  }

  private static List<TransformSpec> assembleTransforms(
      TransformSpec source,
      List<TransformSpec> transforms,
      List<TransformSpec> extraTransforms,
      TransformSpec sink,
      boolean isChain) {
    List<TransformSpec> out = new ArrayList<>();
    if (source != null) {
      out.add(source);
    }
    if (transforms != null) {
      out.addAll(transforms);
    }
    if (sink != null) {
      out.add(sink);
    }
    if (!isChain && extraTransforms != null) {
      out.addAll(extraTransforms);
    }
    return out;
  }

  private String expandScope(
      String scopePath,
      String yamlBase,
      List<TransformSpec> transforms,
      boolean isChain,
      String incomingRef,
      String externalOutputAlias,
      WindowContract inheritedWindow,
      ExpansionState state) {

    Scope scope = state.scopes.computeIfAbsent(scopePath, Scope::new);
    Map<String, Integer> typeCounters = new LinkedHashMap<>();
    String prevNodeId = incomingRef;

    for (int i = 0; i < transforms.size(); i++) {
      TransformSpec spec = transforms.get(i);
      String itemYamlPath = yamlBase + ".transforms[" + i + "]";

      if (spec.type() == null || spec.type().isBlank()) {
        state.diagnostics.add(
            Diagnostic.error(
                "GRAPH_001",
                state.sourceMap.originOf(itemYamlPath + ".type"),
                "Transform must declare a non-empty \"type\""));
        continue;
      }

      // Compute deterministic node ID
      String localName;
      if (spec.name() != null && !spec.name().isBlank()) {
        localName = spec.name();
      } else {
        int count = typeCounters.merge(spec.type(), 1, Integer::sum);
        localName = count == 1 ? spec.type() : spec.type() + "_" + count;
      }
      String fullNodeId = scopePath.isEmpty() ? localName : scopePath + "/" + localName;

      // Reject duplicate explicit names within same scope
      if (spec.name() != null && scope.byExplicitName.containsKey(spec.name())) {
        DraftNode existing = scope.byExplicitName.get(spec.name());
        state.diagnostics.add(
            Diagnostic.error(
                "GRAPH_004",
                state.sourceMap.originOf(itemYamlPath + ".name"),
                "Duplicate transform name \""
                    + spec.name()
                    + "\" in scope \""
                    + (scopePath.isEmpty() ? "<root>" : scopePath)
                    + "\"",
                "Conflicts with existing transform at " + existing.yamlPath,
                List.of(state.sourceMap.originOf(existing.yamlPath))));
        continue;
      }

      WindowContract nodeWindow =
          spec.windowing() == null
              ? inheritedWindow
              : toWindowContract(
                  spec.windowing(),
                  itemYamlPath + ".windowing",
                  state.sourceMap,
                  state.diagnostics);

      // Nested chain or composite expansion
      if ("chain".equals(spec.type()) || "composite".equals(spec.type())) {
        boolean nestedChain = "chain".equals(spec.type());
        String nestedIncoming = isChain ? prevNodeId : extractSingleInput(spec.input());
        List<TransformSpec> inner =
            assembleTransforms(
                spec.source(), spec.transforms(), spec.extraTransforms(), spec.sink(), nestedChain);
        String exportedId =
            expandScope(
                fullNodeId,
                itemYamlPath,
                inner,
                nestedChain,
                nestedIncoming,
                null,
                nodeWindow,
                state);
        if (exportedId != null) {
          DraftNode exportedNode = findDraftById(state.drafts, exportedId);
          if (exportedNode != null) {
            if (spec.name() != null) {
              scope.byExplicitName.put(spec.name(), exportedNode);
            }
            scope.byType.computeIfAbsent(spec.type(), k -> new ArrayList<>()).add(exportedNode);
            prevNodeId = exportedId;
          }
        }
        continue;
      }

      DraftNode draft = new DraftNode();
      draft.nodeId = fullNodeId;
      draft.declaredName = spec.name();
      draft.type = spec.type();
      draft.scopePath = scopePath;
      draft.yamlPath = itemYamlPath;
      draft.beamLabel = fullNodeId;
      draft.config = spec.config();
      draft.windowing = nodeWindow;
      draft.outputSpec = spec.output();

      if (isChain) {
        if (spec.input() != null
            && (spec.input().single() != null
                || !spec.input()._list().isEmpty()
                || !spec.input().named().isEmpty())) {
          state.diagnostics.add(
              Diagnostic.error(
                  "GRAPH_005",
                  state.sourceMap.originOf(itemYamlPath + ".input"),
                  "Explicit \"input\" is not permitted inside a chain transform \""
                      + fullNodeId
                      + "\""));
        } else if (prevNodeId != null) {
          draft.rawInputs = new InputSpec(prevNodeId, List.of(), Map.of());
          draft.implicitChainInput = true;
        }
      } else {
        draft.rawInputs = spec.input();
      }

      state.drafts.add(draft);
      if (spec.name() != null) {
        scope.byExplicitName.put(spec.name(), draft);
      }
      scope.byType.computeIfAbsent(spec.type(), k -> new ArrayList<>()).add(draft);
      prevNodeId = fullNodeId;
    }

    return prevNodeId;
  }

  private void resolveInputs(
      DraftNode node,
      Map<String, DraftNode> byId,
      Map<String, Scope> scopes,
      List<DraftNode> implicitFlattens,
      ExpansionState state) {

    if (node.rawInputs == null) {
      return;
    }
    InputSpec input = node.rawInputs;
    if (input.single() != null) {
      OutputRef ref =
          node.implicitChainInput
              ? OutputRef.main(input.single())
              : resolveRef(
                  input.single(), node.scopePath, node.yamlPath + ".input", byId, scopes, state);
      if (ref != null) {
        node.resolvedEdges.add(new PlannedEdge(node.nodeId, "input", ref));
      }
      return;
    }
    if (!input._list().isEmpty()) {
      List<OutputRef> listRefs = new ArrayList<>();
      for (int i = 0; i < input._list().size(); i++) {
        OutputRef ref =
            resolveRef(
                input._list().get(i),
                node.scopePath,
                node.yamlPath + ".input[" + i + "]",
                byId,
                scopes,
                state);
        if (ref != null) {
          listRefs.add(ref);
        }
      }
      if ("Flatten".equals(node.type)) {
        for (int i = 0; i < listRefs.size(); i++) {
          node.resolvedEdges.add(new PlannedEdge(node.nodeId, "input_" + i, listRefs.get(i)));
        }
      } else if (listRefs.size() == 1) {
        node.resolvedEdges.add(new PlannedEdge(node.nodeId, "input", listRefs.get(0)));
      } else if (listRefs.size() > 1) {
        // Insert an explicit typed Flatten node preserving provenance
        DraftNode flatten = new DraftNode();
        flatten.nodeId = node.nodeId + "__implicit_flatten";
        flatten.declaredName = null;
        flatten.type = "Flatten";
        flatten.scopePath = node.scopePath;
        flatten.yamlPath = node.yamlPath + ".input";
        flatten.beamLabel = node.beamLabel + "/Flatten";
        flatten.windowing = node.windowing;
        for (int i = 0; i < listRefs.size(); i++) {
          flatten.resolvedEdges.add(new PlannedEdge(flatten.nodeId, "input_" + i, listRefs.get(i)));
        }
        implicitFlattens.add(flatten);
        node.resolvedEdges.add(
            new PlannedEdge(node.nodeId, "input", OutputRef.main(flatten.nodeId)));
      }
      return;
    }
    if (!input.named().isEmpty()) {
      for (Map.Entry<String, String> entry : input.named().entrySet()) {
        OutputRef ref =
            resolveRef(
                entry.getValue(),
                node.scopePath,
                node.yamlPath + ".input." + entry.getKey(),
                byId,
                scopes,
                state);
        if (ref != null) {
          node.resolvedEdges.add(new PlannedEdge(node.nodeId, entry.getKey(), ref));
        }
      }
    }
  }

  private OutputRef resolveRef(
      String raw,
      String scopePath,
      String yamlPath,
      Map<String, DraftNode> byId,
      Map<String, Scope> scopes,
      ExpansionState state) {

    Scope scope = scopes.get(scopePath);
    String scopeLabel = scopePath.isEmpty() ? "<root>" : scopePath;

    // Try exact match first (handles transform names that contain dots)
    OutputRef exact = tryLookup(raw, null, scope, byId, yamlPath, scopeLabel, state);
    if (exact != null) {
      return exact;
    }

    // Last-dot split rule for Transform.output
    int dot = raw.lastIndexOf('.');
    if (dot > 0 && dot < raw.length() - 1) {
      String base = raw.substring(0, dot);
      String port = raw.substring(dot + 1);
      OutputRef split = tryLookup(base, port, scope, byId, yamlPath, scopeLabel, state);
      if (split != null) {
        return split;
      }
    }

    state.diagnostics.add(
        Diagnostic.error(
            "GRAPH_001",
            state.sourceMap.originOf(yamlPath),
            "Unknown input \"" + raw + "\" referenced in scope \"" + scopeLabel + "\"",
            "Available names in scope: " + scope.describeAvailable()));
    return null;
  }

  private OutputRef tryLookup(
      String nameOrType,
      String outputPort,
      Scope scope,
      Map<String, DraftNode> byId,
      String yamlPath,
      String scopeLabel,
      ExpansionState state) {

    if (byId.containsKey(nameOrType)) {
      return OutputRef.of(nameOrType, outputPort);
    }

    DraftNode byName = scope.byExplicitName.get(nameOrType);
    List<DraftNode> byType = scope.byType.getOrDefault(nameOrType, List.of());

    // Name collides with another transform's type
    if (byName != null && !byType.isEmpty() && (byType.size() > 1 || byType.get(0) != byName)) {
      List<String> candidates = new ArrayList<>();
      candidates.add(byName.nodeId);
      for (DraftNode d : byType) {
        if (d != byName) {
          candidates.add(d.nodeId);
        }
      }
      state.diagnostics.add(
          Diagnostic.error(
              "GRAPH_002",
              state.sourceMap.originOf(yamlPath),
              "Ambiguous reference \"" + nameOrType + "\" in scope \"" + scopeLabel + "\"",
              "Candidates: " + String.join(", ", candidates)));
      return OutputRef.of(byName.nodeId, outputPort);
    }

    if (byName != null) {
      return OutputRef.of(byName.nodeId, outputPort);
    }

    if (byType.size() == 1) {
      return OutputRef.of(byType.get(0).nodeId, outputPort);
    }

    if (byType.size() > 1) {
      List<String> candidates = byType.stream().map(d -> d.nodeId).sorted().toList();
      state.diagnostics.add(
          Diagnostic.error(
              "GRAPH_002",
              state.sourceMap.originOf(yamlPath),
              "Ambiguous type reference \"" + nameOrType + "\" in scope \"" + scopeLabel + "\"",
              "Multiple transforms share type \""
                  + nameOrType
                  + "\": "
                  + String.join(", ", candidates)));
      return OutputRef.of(candidates.get(0), outputPort);
    }

    return null;
  }

  private List<DraftNode> topologicalSort(
      List<DraftNode> drafts,
      Map<String, DraftNode> byId,
      SourceMap sourceMap,
      List<Diagnostic> diagnostics) {

    Map<String, Integer> inDegree = new LinkedHashMap<>();
    Map<String, List<String>> dependents = new LinkedHashMap<>();
    for (DraftNode d : drafts) {
      inDegree.put(d.nodeId, 0);
      dependents.put(d.nodeId, new ArrayList<>());
    }
    for (DraftNode d : drafts) {
      Set<String> uniqueDeps = new LinkedHashSet<>();
      for (PlannedEdge e : d.resolvedEdges) {
        uniqueDeps.add(e.source().transform());
      }
      for (String dep : uniqueDeps) {
        if (byId.containsKey(dep)) {
          inDegree.merge(d.nodeId, 1, Integer::sum);
          dependents.get(dep).add(d.nodeId);
        }
      }
    }

    java.util.PriorityQueue<String> ready = new java.util.PriorityQueue<>();
    for (Map.Entry<String, Integer> e : inDegree.entrySet()) {
      if (e.getValue() == 0) {
        ready.add(e.getKey());
      }
    }

    List<DraftNode> ordered = new ArrayList<>(drafts.size());
    while (!ready.isEmpty()) {
      String id = ready.poll();
      ordered.add(byId.get(id));
      for (String next : dependents.get(id)) {
        int remaining = inDegree.merge(next, -1, Integer::sum);
        if (remaining == 0) {
          ready.add(next);
        }
      }
    }

    if (ordered.size() != drafts.size()) {
      List<String> cycle = findCyclePath(drafts, byId, inDegree);
      String cycleStr = String.join(" -> ", cycle);
      diagnostics.add(
          Diagnostic.error(
              "GRAPH_003",
              sourceMap.originOf(byId.get(cycle.get(0)).yamlPath),
              "Dependency cycle detected: " + cycleStr));
    }
    return ordered;
  }

  private static List<String> findCyclePath(
      List<DraftNode> drafts, Map<String, DraftNode> byId, Map<String, Integer> inDegree) {
    Map<String, Integer> color = new LinkedHashMap<>(); // 0=unvisited, 1=visiting, 2=done
    List<String> stack = new ArrayList<>();
    for (DraftNode d : drafts) {
      if (inDegree.getOrDefault(d.nodeId, 0) > 0 && color.getOrDefault(d.nodeId, 0) == 0) {
        List<String> found = dfsCycle(d.nodeId, byId, color, stack);
        if (!found.isEmpty()) {
          return found;
        }
      }
    }
    return List.of(drafts.get(0).nodeId);
  }

  private static List<String> dfsCycle(
      String id, Map<String, DraftNode> byId, Map<String, Integer> color, List<String> stack) {
    color.put(id, 1);
    stack.add(id);
    DraftNode node = byId.get(id);
    for (PlannedEdge e : node.resolvedEdges) {
      String dep = e.source().transform();
      int c = color.getOrDefault(dep, 0);
      if (c == 1) {
        int idx = stack.indexOf(dep);
        List<String> cycle = new ArrayList<>(stack.subList(idx, stack.size()));
        cycle.add(dep);
        return cycle;
      }
      if (c == 0 && byId.containsKey(dep)) {
        List<String> res = dfsCycle(dep, byId, color, stack);
        if (!res.isEmpty()) {
          return res;
        }
      }
    }
    stack.remove(stack.size() - 1);
    color.put(id, 2);
    return List.of();
  }

  private Map<String, CollectionContract> inferOutputs(
      DraftNode node,
      BindingDescriptor binding,
      Map<String, PlannedNode> plannedById,
      SourceMap sourceMap,
      List<Diagnostic> diagnostics) {

    Map<String, CollectionContract> outputs = new LinkedHashMap<>();
    String type = node.type;
    JsonNode cfg = node.config == null ? JSON.createObjectNode() : node.config;

    switch (type) {
      case "Create" -> {
        RowContract schema =
            inferCreateSchema(cfg, node.yamlPath + ".config.elements", sourceMap, diagnostics);
        if (schema == null) {
          return null;
        }
        outputs.put("main", new CollectionContract(schema, Boundedness.BOUNDED, node.windowing));
      }
      case "MapToFields" -> {
        CollectionContract input = singleInputContract(node, plannedById, sourceMap, diagnostics);
        if (input == null) {
          return null;
        }
        RowContract outSchema =
            inferMapToFieldsSchema(node, input.schema(), cfg, sourceMap, diagnostics);
        if (outSchema == null) {
          return null;
        }
        outputs.put("main", new CollectionContract(outSchema, input.boundedness(), input.window()));
        addErrorOutputIfDeclared(outputs, cfg, input);
      }
      case "Flatten" -> {
        if (node.resolvedEdges.isEmpty()) {
          diagnostics.add(
              Diagnostic.error(
                  "GRAPH_006",
                  sourceMap.originOf(node.yamlPath),
                  "Flatten transform \"" + node.nodeId + "\" requires at least one input"));
          return null;
        }
        CollectionContract first = resolveEdgeContract(node.resolvedEdges.get(0), plannedById);
        if (first == null) {
          return null;
        }
        Boundedness boundedness = first.boundedness();
        for (int i = 1; i < node.resolvedEdges.size(); i++) {
          CollectionContract next = resolveEdgeContract(node.resolvedEdges.get(i), plannedById);
          if (next == null) {
            return null;
          }
          if (!first.schema().equals(next.schema())) {
            diagnostics.add(
                Diagnostic.error(
                    "TYPE_006",
                    sourceMap.originOf(node.yamlPath),
                    "Flatten inputs have incompatible schemas",
                    "First input schema: "
                        + first.schema().fieldNames()
                        + "; input["
                        + i
                        + "] schema: "
                        + next.schema().fieldNames()));
            return null;
          }
          if (next.boundedness() == Boundedness.UNBOUNDED) {
            boundedness = Boundedness.UNBOUNDED;
          }
        }
        outputs.put("main", new CollectionContract(first.schema(), boundedness, first.window()));
      }
      case "Filter" -> {
        CollectionContract input = singleInputContract(node, plannedById, sourceMap, diagnostics);
        if (input == null) {
          return null;
        }
        String keep = cfg.path("keep").asText("");
        if (keep.isBlank()) {
          diagnostics.add(
              Diagnostic.error(
                  "TYPE_007",
                  sourceMap.originOf(node.yamlPath + ".config.keep"),
                  "Filter requires a non-empty \"keep\" expression"));
          return null;
        }
        try {
          SimpleExpression.Expr expr = SimpleExpression.parse(keep);
          List<String> missing = SimpleExpression.validateReferencedFields(expr, input.schema());
          if (!missing.isEmpty()) {
            diagnostics.add(
                Diagnostic.error(
                    "TYPE_004",
                    sourceMap.originOf(node.yamlPath + ".config.keep"),
                    "Field \""
                        + missing.get(0)
                        + "\" is unavailable from "
                        + sourceLabel(node)
                        + ".",
                    "Available fields are " + formatFieldList(input.schema()) + "."));
            return null;
          }
        } catch (IllegalArgumentException e) {
          diagnostics.add(
              Diagnostic.error(
                  "FEATURE_004",
                  sourceMap.originOf(node.yamlPath + ".config.keep"),
                  "Unsupported filter expression: " + e.getMessage()));
          return null;
        }
        outputs.put("main", input);
        addErrorOutputIfDeclared(outputs, cfg, input);
      }
      case "Partition" -> {
        CollectionContract input = singleInputContract(node, plannedById, sourceMap, diagnostics);
        if (input == null) {
          return null;
        }
        String by = cfg.path("by").asText("");
        if (by.isBlank() || input.schema().field(by).isEmpty()) {
          diagnostics.add(
              Diagnostic.error(
                  "TYPE_004",
                  sourceMap.originOf(node.yamlPath + ".config.by"),
                  "Partition field \"" + by + "\" is unavailable from " + sourceLabel(node) + ".",
                  "Available fields are " + formatFieldList(input.schema()) + "."));
          return null;
        }
        JsonNode outs = cfg.path("outputs");
        if (!outs.isArray() || outs.isEmpty()) {
          diagnostics.add(
              Diagnostic.error(
                  "TYPE_008",
                  sourceMap.originOf(node.yamlPath + ".config.outputs"),
                  "Partition requires a non-empty list of \"outputs\""));
          return null;
        }
        for (JsonNode o : outs) {
          outputs.put(o.asText(), input);
        }
        if (cfg.has("unknown_output") && cfg.get("unknown_output").isTextual()) {
          outputs.put(cfg.get("unknown_output").asText(), input);
        }
      }
      case "Explode" -> {
        CollectionContract input = singleInputContract(node, plannedById, sourceMap, diagnostics);
        if (input == null) {
          return null;
        }
        Set<String> explodeFields = new LinkedHashSet<>();
        cfg.path("fields").forEach(f -> explodeFields.add(f.asText()));
        if (explodeFields.isEmpty()) {
          diagnostics.add(
              Diagnostic.error(
                  "TYPE_008",
                  sourceMap.originOf(node.yamlPath + ".config.fields"),
                  "Explode requires at least one field in \"fields\""));
          return null;
        }
        List<FieldContract> outFields = new ArrayList<>();
        for (FieldContract fc : input.schema().fields()) {
          if (explodeFields.contains(fc.name())) {
            if (fc.type() != FieldType.ARRAY || fc.elementType() == null) {
              diagnostics.add(
                  Diagnostic.error(
                      "TYPE_009",
                      sourceMap.originOf(node.yamlPath + ".config.fields"),
                      "Explode field \"" + fc.name() + "\" must be an ARRAY, found " + fc.type()));
              return null;
            }
            outFields.add(FieldContract.of(fc.name(), fc.elementType(), true));
          } else {
            outFields.add(fc);
          }
        }
        for (String ef : explodeFields) {
          if (input.schema().field(ef).isEmpty()) {
            diagnostics.add(
                Diagnostic.error(
                    "TYPE_004",
                    sourceMap.originOf(node.yamlPath + ".config.fields"),
                    "Field \"" + ef + "\" is unavailable from " + sourceLabel(node) + ".",
                    "Available fields are " + formatFieldList(input.schema()) + "."));
            return null;
          }
        }
        outputs.put(
            "main",
            new CollectionContract(
                new RowContract(outFields), input.boundedness(), input.window()));
      }
      case "Combine" -> {
        CollectionContract input = singleInputContract(node, plannedById, sourceMap, diagnostics);
        if (input == null) {
          return null;
        }
        List<String> groupBy = new ArrayList<>();
        cfg.path("group_by").forEach(g -> groupBy.add(g.asText()));
        if (groupBy.isEmpty()
            && input.boundedness() == Boundedness.UNBOUNDED
            && "global".equals(input.window().type())) {
          diagnostics.add(
              Diagnostic.error(
                  "TYPE_010",
                  sourceMap.originOf(node.yamlPath),
                  "Global Combine over an unbounded input with default global window is"
                      + " unsupported. Apply WindowInto first."));
          return null;
        }
        List<FieldContract> outFields = new ArrayList<>();
        for (String g : groupBy) {
          Optional<FieldContract> f = input.schema().field(g);
          if (f.isEmpty()) {
            diagnostics.add(
                Diagnostic.error(
                    "TYPE_004",
                    sourceMap.originOf(node.yamlPath + ".config.group_by"),
                    "Group-by field \"" + g + "\" is unavailable from " + sourceLabel(node) + ".",
                    "Available fields are " + formatFieldList(input.schema()) + "."));
            return null;
          }
          outFields.add(f.get());
        }
        JsonNode combineSpec = cfg.path("combine");
        if (!combineSpec.isObject() || combineSpec.isEmpty()) {
          diagnostics.add(
              Diagnostic.error(
                  "TYPE_011",
                  sourceMap.originOf(node.yamlPath + ".config.combine"),
                  "Combine requires a non-empty \"combine\" mapping"));
          return null;
        }
        Iterator<Map.Entry<String, JsonNode>> it = combineSpec.properties().iterator();
        while (it.hasNext()) {
          Map.Entry<String, JsonNode> e = it.next();
          String outName = e.getKey();
          JsonNode spec = e.getValue();
          String fn = spec.isObject() ? spec.path("fn").asText("") : spec.asText("");
          String valField = spec.isObject() ? spec.path("value").asText("") : "";
          if ("count".equalsIgnoreCase(fn)) {
            outFields.add(FieldContract.of(outName, FieldType.INT64, false));
          } else if ("sum".equalsIgnoreCase(fn)) {
            if (valField.isBlank() || input.schema().field(valField).isEmpty()) {
              diagnostics.add(
                  Diagnostic.error(
                      "TYPE_004",
                      sourceMap.originOf(node.yamlPath + ".config.combine." + outName),
                      "Sum field \""
                          + valField
                          + "\" is unavailable from "
                          + sourceLabel(node)
                          + ".",
                      "Available fields are " + formatFieldList(input.schema()) + "."));
              return null;
            }
            FieldType ft = input.schema().field(valField).orElseThrow().type();
            if (ft != FieldType.INT64 && ft != FieldType.DECIMAL) {
              diagnostics.add(
                  Diagnostic.error(
                      "TYPE_012",
                      sourceMap.originOf(node.yamlPath + ".config.combine." + outName),
                      "Sum requires numeric field (INT64 or DECIMAL), got " + ft));
              return null;
            }
            outFields.add(FieldContract.of(outName, ft, false));
          } else {
            diagnostics.add(
                Diagnostic.error(
                    "FEATURE_005",
                    sourceMap.originOf(node.yamlPath + ".config.combine." + outName),
                    "Unsupported combine function \"" + fn + "\" (supported: count, sum)"));
            return null;
          }
        }
        outputs.put(
            "main",
            new CollectionContract(
                new RowContract(outFields), input.boundedness(), input.window()));
      }
      case "Join" -> {
        if (node.resolvedEdges.size() != 2) {
          diagnostics.add(
              Diagnostic.error(
                  "GRAPH_007",
                  sourceMap.originOf(node.yamlPath + ".input"),
                  "Join requires exactly two named inputs (found "
                      + node.resolvedEdges.size()
                      + ")"));
          return null;
        }
        PlannedEdge leftEdge = node.resolvedEdges.get(0);
        PlannedEdge rightEdge = node.resolvedEdges.get(1);
        CollectionContract left = resolveEdgeContract(leftEdge, plannedById);
        CollectionContract right = resolveEdgeContract(rightEdge, plannedById);
        if (left == null || right == null) {
          return null;
        }
        if (left.boundedness() == Boundedness.UNBOUNDED
            || right.boundedness() == Boundedness.UNBOUNDED) {
          diagnostics.add(
              Diagnostic.error(
                  "FEATURE_006",
                  sourceMap.originOf(node.yamlPath),
                  "Unbounded streaming joins are not supported in this profile (bounded equijoin"
                      + " only)"));
          return null;
        }
        List<FieldContract> merged = new ArrayList<>();
        for (FieldContract f : left.schema().fields()) {
          merged.add(
              FieldContract.of(leftEdge.inputPort() + "_" + f.name(), f.type(), f.nullable()));
        }
        for (FieldContract f : right.schema().fields()) {
          merged.add(
              FieldContract.of(rightEdge.inputPort() + "_" + f.name(), f.type(), f.nullable()));
        }
        outputs.put(
            "main",
            new CollectionContract(new RowContract(merged), Boundedness.BOUNDED, left.window()));
      }
      case "AssignTimestamps" -> {
        CollectionContract input = singleInputContract(node, plannedById, sourceMap, diagnostics);
        if (input == null) {
          return null;
        }
        String tsField = cfg.path("timestamp").asText("");
        if (tsField.isBlank() || input.schema().field(tsField).isEmpty()) {
          diagnostics.add(
              Diagnostic.error(
                  "TYPE_004",
                  sourceMap.originOf(node.yamlPath + ".config.timestamp"),
                  "Timestamp field \""
                      + tsField
                      + "\" is unavailable from "
                      + sourceLabel(node)
                      + ".",
                  "Available fields are " + formatFieldList(input.schema()) + "."));
          return null;
        }
        outputs.put("main", input);
        addErrorOutputIfDeclared(outputs, cfg, input);
      }
      case "WindowInto" -> {
        CollectionContract input = singleInputContract(node, plannedById, sourceMap, diagnostics);
        if (input == null) {
          return null;
        }
        WindowContract w =
            parseWindowingNode(
                cfg.path("windowing"), node.yamlPath + ".config.windowing", sourceMap, diagnostics);
        if (w == null) {
          return null;
        }
        outputs.put("main", new CollectionContract(input.schema(), input.boundedness(), w));
      }
      case "ReadFromText" -> {
        if (!cfg.has("path") || !cfg.get("path").isTextual()) {
          diagnostics.add(
              Diagnostic.error(
                  "TYPE_013",
                  sourceMap.originOf(node.yamlPath + ".config.path"),
                  "ReadFromText requires a string \"path\""));
          return null;
        }
        RowContract schema =
            parseDeclaredSchema(
                cfg.get("schema"), node.yamlPath + ".config.schema", sourceMap, diagnostics);
        if (schema == null) {
          schema = new RowContract(List.of(FieldContract.of("line", FieldType.STRING, false)));
        }
        outputs.put("main", new CollectionContract(schema, Boundedness.BOUNDED, node.windowing));
      }
      case "WriteToText" -> {
        if (!cfg.has("path") || !cfg.get("path").isTextual()) {
          diagnostics.add(
              Diagnostic.error(
                  "TYPE_013",
                  sourceMap.originOf(node.yamlPath + ".config.path"),
                  "WriteToText requires a string \"path\""));
          return null;
        }
        CollectionContract input = singleInputContract(node, plannedById, sourceMap, diagnostics);
        if (input == null) {
          return null;
        }
        // Sink exposes no data output
      }
      case "ReadFromKafka" -> {
        if (!cfg.has("bootstrap_servers") || !cfg.has("topic")) {
          diagnostics.add(
              Diagnostic.error(
                  "TYPE_014",
                  sourceMap.originOf(node.yamlPath + ".config"),
                  "ReadFromKafka requires \"bootstrap_servers\" and \"topic\""));
          return null;
        }
        RowContract schema =
            parseDeclaredSchema(
                cfg.get("schema"), node.yamlPath + ".config.schema", sourceMap, diagnostics);
        if (schema == null) {
          schema =
              new RowContract(
                  List.of(
                      FieldContract.of("key", FieldType.STRING, true),
                      FieldContract.of("value", FieldType.STRING, false)));
        }
        outputs.put("main", new CollectionContract(schema, Boundedness.UNBOUNDED, node.windowing));
        addErrorOutputIfDeclared(
            outputs, cfg, new CollectionContract(schema, Boundedness.UNBOUNDED, node.windowing));
      }
      case "WriteToKafka" -> {
        if (!cfg.has("bootstrap_servers") || !cfg.has("topic")) {
          diagnostics.add(
              Diagnostic.error(
                  "TYPE_014",
                  sourceMap.originOf(node.yamlPath + ".config"),
                  "WriteToKafka requires \"bootstrap_servers\" and \"topic\""));
          return null;
        }
        CollectionContract input = singleInputContract(node, plannedById, sourceMap, diagnostics);
        if (input == null) {
          return null;
        }
      }
      default -> {
        if (binding.source()) {
          RowContract schema =
              parseDeclaredSchema(
                  cfg.get("schema"), node.yamlPath + ".config.schema", sourceMap, diagnostics);
          if (schema == null) {
            schema =
                new RowContract(
                    List.of(
                        FieldContract.of("key", FieldType.STRING, true),
                        FieldContract.of("value", FieldType.STRING, false)));
          }
          Boundedness boundedness =
              cfg.has("max_num_records")
                      || cfg.has("end_timestamp_ms")
                      || cfg.path("bounded_to_latest").asBoolean(false)
                      || cfg.has("query")
                      || cfg.has("path")
                  ? Boundedness.BOUNDED
                  : Boundedness.UNBOUNDED;
          CollectionContract out = new CollectionContract(schema, boundedness, node.windowing);
          outputs.put("main", out);
          if (binding.supportsErrorOutput()) {
            addErrorOutputIfDeclared(outputs, cfg, out);
          }
        } else if (binding.sink()) {
          CollectionContract input = singleInputContract(node, plannedById, sourceMap, diagnostics);
          if (input == null) {
            return null;
          }
          if (binding.supportsErrorOutput()) {
            addErrorOutputIfDeclared(outputs, cfg, input);
          }
        } else {
          CollectionContract input = singleInputContract(node, plannedById, sourceMap, diagnostics);
          if (input == null) {
            return null;
          }
          RowContract declared =
              parseDeclaredSchema(
                  cfg.get("schema"), node.yamlPath + ".config.schema", sourceMap, diagnostics);
          CollectionContract out =
              new CollectionContract(
                  declared != null ? declared : input.schema(),
                  input.boundedness(),
                  input.window());
          outputs.put("main", out);
          if (binding.supportsErrorOutput()) {
            addErrorOutputIfDeclared(outputs, cfg, input);
          }
        }
      }
    }
    return outputs;
  }

  private static RowContract inferCreateSchema(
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

  private static FieldContract inferFieldContract(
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

  private static RowContract inferMapToFieldsSchema(
      DraftNode node,
      RowContract inputSchema,
      JsonNode cfg,
      SourceMap sourceMap,
      List<Diagnostic> diagnostics) {

    JsonNode fieldsNode = cfg.get("fields");
    if (fieldsNode == null || !fieldsNode.isObject() || fieldsNode.isEmpty()) {
      diagnostics.add(
          Diagnostic.error(
              "TYPE_005",
              sourceMap.originOf(node.yamlPath + ".config.fields"),
              "MapToFields requires a non-empty \"fields\" mapping"));
      return null;
    }
    boolean append = cfg.path("append").asBoolean(false);
    Set<String> drop = new LinkedHashSet<>();
    cfg.path("drop").forEach(d -> drop.add(d.asText()));

    Map<String, FieldContract> out = new LinkedHashMap<>();
    if (append) {
      for (FieldContract fc : inputSchema.fields()) {
        if (!drop.contains(fc.name())) {
          out.put(fc.name(), fc);
        }
      }
    }

    Iterator<Map.Entry<String, JsonNode>> it = fieldsNode.properties().iterator();
    while (it.hasNext()) {
      Map.Entry<String, JsonNode> entry = it.next();
      String targetName = entry.getKey();
      JsonNode exprNode = entry.getValue();
      String exprPath = node.yamlPath + ".config.fields." + targetName;
      if (!exprNode.isTextual()) {
        diagnostics.add(
            Diagnostic.error(
                "FEATURE_004",
                sourceMap.originOf(exprPath),
                "Only string field-reference expressions are supported for MapToFields field \""
                    + targetName
                    + "\""));
        return null;
      }
      String rawExpr = exprNode.asText();
      if (!SimpleExpression.isPlainFieldRef(rawExpr)) {
        diagnostics.add(
            Diagnostic.error(
                "FEATURE_004",
                sourceMap.originOf(exprPath),
                "Unsupported MapToFields expression \""
                    + rawExpr
                    + "\" for field \""
                    + targetName
                    + "\". Only plain field projection/renaming is supported in this binding."));
        return null;
      }
      Optional<FieldContract> srcField = inputSchema.field(rawExpr);
      if (srcField.isEmpty()) {
        diagnostics.add(
            Diagnostic.error(
                "TYPE_004",
                sourceMap.originOf(exprPath),
                "Field \"" + rawExpr + "\" is unavailable from " + sourceLabel(node) + ".",
                "Available fields are " + formatFieldList(inputSchema) + "."));
        return null;
      }
      FieldContract s = srcField.get();
      out.put(targetName, new FieldContract(targetName, s.type(), s.nullable(), s.elementType()));
    }
    return new RowContract(new ArrayList<>(out.values()));
  }

  private static RowContract parseDeclaredSchema(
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

  private static CollectionContract singleInputContract(
      DraftNode node,
      Map<String, PlannedNode> plannedById,
      SourceMap sourceMap,
      List<Diagnostic> diagnostics) {
    if (node.resolvedEdges.size() != 1) {
      diagnostics.add(
          Diagnostic.error(
              "GRAPH_006",
              sourceMap.originOf(node.yamlPath + ".input"),
              "Transform \""
                  + node.nodeId
                  + "\" requires exactly one input (found "
                  + node.resolvedEdges.size()
                  + ")"));
      return null;
    }
    return resolveEdgeContract(node.resolvedEdges.get(0), plannedById);
  }

  private static CollectionContract resolveEdgeContract(
      PlannedEdge edge, Map<String, PlannedNode> plannedById) {
    PlannedNode producer = plannedById.get(edge.source().transform());
    if (producer == null) {
      return null;
    }
    String port = edge.source().isMain() ? "main" : edge.source().output();
    return producer.outputs().get(port);
  }

  private static void addErrorOutputIfDeclared(
      Map<String, CollectionContract> outputs, JsonNode cfg, CollectionContract input) {
    String errPort = extractErrorOutput(cfg);
    if (errPort != null) {
      RowContract errSchema =
          new RowContract(
              List.of(
                  FieldContract.of("failed_record", FieldType.STRING, false),
                  FieldContract.of("error_message", FieldType.STRING, false)));
      outputs.put(errPort, new CollectionContract(errSchema, input.boundedness(), input.window()));
    }
  }

  private static String extractErrorOutput(JsonNode cfg) {
    if (cfg == null) {
      return null;
    }
    JsonNode out = cfg.path("error_handling").path("output");
    return out.isTextual() && !out.asText().isBlank() ? out.asText() : null;
  }

  private static WindowContract toWindowContract(
      WindowingSpec spec, String yamlPath, SourceMap sourceMap, List<Diagnostic> diagnostics) {
    String type = spec.type() == null ? "global" : spec.type().toLowerCase(Locale.ROOT);
    if (!Set.of("global", "fixed", "sliding", "sessions").contains(type)) {
      diagnostics.add(
          Diagnostic.error(
              "FEATURE_007",
              sourceMap.originOf(yamlPath + ".type"),
              "Unsupported window type \"" + spec.type() + "\""));
      return WindowContract.GLOBAL;
    }
    return new WindowContract(
        type,
        spec.size(),
        spec.every(),
        spec.gap(),
        spec.allowedLateness() == null ? "0s" : spec.allowedLateness());
  }

  private static WindowContract parseWindowingNode(
      JsonNode node, String yamlPath, SourceMap sourceMap, List<Diagnostic> diagnostics) {
    if (node == null || !node.isObject()) {
      diagnostics.add(
          Diagnostic.error(
              "TYPE_016",
              sourceMap.originOf(yamlPath),
              "WindowInto requires a \"windowing\" mapping"));
      return null;
    }
    String type = node.path("type").asText("").toLowerCase(Locale.ROOT);
    if (!Set.of("global", "fixed", "sliding", "sessions").contains(type)) {
      diagnostics.add(
          Diagnostic.error(
              "FEATURE_007",
              sourceMap.originOf(yamlPath + ".type"),
              "Unsupported window type \""
                  + type
                  + "\" (supported: global, fixed, sliding, sessions)"));
      return null;
    }
    String size = node.has("size") ? node.get("size").asText() : null;
    String every = node.has("every") ? node.get("every").asText() : null;
    String gap = node.has("gap") ? node.get("gap").asText() : null;
    String lateness = node.has("allowed_lateness") ? node.get("allowed_lateness").asText() : "0s";
    if (("fixed".equals(type) || "sliding".equals(type)) && (size == null || size.isBlank())) {
      diagnostics.add(
          Diagnostic.error(
              "TYPE_016",
              sourceMap.originOf(yamlPath + ".size"),
              "Window type \"" + type + "\" requires \"size\""));
      return null;
    }
    if ("sliding".equals(type) && (every == null || every.isBlank())) {
      diagnostics.add(
          Diagnostic.error(
              "TYPE_016",
              sourceMap.originOf(yamlPath + ".every"),
              "Sliding window requires \"every\""));
      return null;
    }
    if ("sessions".equals(type) && (gap == null || gap.isBlank())) {
      diagnostics.add(
          Diagnostic.error(
              "TYPE_016",
              sourceMap.originOf(yamlPath + ".gap"),
              "Session window requires \"gap\""));
      return null;
    }
    return new WindowContract(type, size, every, gap, lateness);
  }

  private static String sourceLabel(DraftNode node) {
    if (node.resolvedEdges.size() == 1) {
      return node.resolvedEdges.get(0).source().transform();
    }
    return node.nodeId;
  }

  private static String formatFieldList(RowContract schema) {
    List<String> names = schema.fieldNames();
    if (names.size() == 2) {
      return names.get(0) + " and " + names.get(1);
    }
    return String.join(", ", names);
  }

  private static String extractSingleInput(InputSpec input) {
    return input == null ? null : input.single();
  }

  private static DraftNode findDraftById(List<DraftNode> drafts, String id) {
    for (DraftNode d : drafts) {
      if (d.nodeId.equals(id)) {
        return d;
      }
    }
    return null;
  }

  private static boolean hasErrors(List<Diagnostic> diagnostics) {
    return diagnostics.stream().anyMatch(Diagnostic::isError);
  }

  /**
   * Computes a deterministic SHA-256 digest over profile, nodes, binding versions, edges, schemas,
   * windowing, and configs — deliberately excluding source locations and comments.
   */
  private static String computeDigest(String profile, List<PlannedNode> nodes) {
    ObjectNode root = JSON.createObjectNode();
    root.put("profile", profile);
    ArrayNode arr = root.putArray("nodes");
    List<PlannedNode> canonicalNodes =
        nodes.stream().sorted(java.util.Comparator.comparing(PlannedNode::nodeId)).toList();
    for (PlannedNode n : canonicalNodes) {
      ObjectNode obj = arr.addObject();
      obj.put("id", n.nodeId());
      obj.put("type", n.type());
      obj.put("bindingId", n.bindingId());
      obj.put("bindingVersion", n.bindingVersion());
      obj.put("window", n.windowing().toString());
      if (n.config() != null) {
        obj.set("config", canonicalizeJson(n.config()));
      }
      ArrayNode edges = obj.putArray("edges");
      n.inputs().stream()
          .map(e -> e.inputPort() + "=" + e.source().format())
          .sorted()
          .forEach(edges::add);
      ObjectNode outs = obj.putObject("outputs");
      for (Map.Entry<String, CollectionContract> out : n.outputs().entrySet()) {
        ObjectNode oc = outs.putObject(out.getKey());
        oc.put("boundedness", out.getValue().boundedness().name());
        ArrayNode fs = oc.putArray("schema");
        for (FieldContract fc : out.getValue().schema().fields()) {
          fs.add(fc.name() + ":" + fc.type() + (fc.nullable() ? "?" : ""));
        }
      }
    }
    try {
      byte[] digest =
          MessageDigest.getInstance("SHA-256")
              .digest(root.toString().getBytes(StandardCharsets.UTF_8));
      return HexFormat.of().formatHex(digest);
    } catch (NoSuchAlgorithmException e) {
      throw new IllegalStateException(e);
    }
  }

  private static JsonNode canonicalizeJson(JsonNode node) {
    if (node.isObject()) {
      TreeMap<String, JsonNode> sorted = new TreeMap<>();
      node.properties().forEach(e -> sorted.put(e.getKey(), canonicalizeJson(e.getValue())));
      ObjectNode out = JSON.createObjectNode();
      sorted.forEach(out::set);
      return out;
    }
    if (node.isArray()) {
      ArrayNode arr = JSON.createArrayNode();
      node.forEach(el -> arr.add(canonicalizeJson(el)));
      return arr;
    }
    return node;
  }

  private static final class DraftNode {
    String nodeId;
    String declaredName;
    String type;
    String scopePath;
    String yamlPath;
    String beamLabel;
    JsonNode config;
    WindowContract windowing = WindowContract.GLOBAL;
    InputSpec rawInputs;
    boolean implicitChainInput;
    Object outputSpec;
    final List<PlannedEdge> resolvedEdges = new ArrayList<>();
  }

  private static final class Scope {
    final String path;
    final Map<String, DraftNode> byExplicitName = new LinkedHashMap<>();
    final Map<String, List<DraftNode>> byType = new LinkedHashMap<>();

    Scope(String path) {
      this.path = path;
    }

    String describeAvailable() {
      Set<String> all = new LinkedHashSet<>(byExplicitName.keySet());
      byType.forEach(
          (t, list) -> {
            if (list.size() == 1) {
              all.add(t);
            }
          });
      return all.isEmpty() ? "<none>" : String.join(", ", all);
    }
  }

  private record ExpansionState(
      SourceMap sourceMap,
      List<Diagnostic> diagnostics,
      List<DraftNode> drafts,
      Map<String, Scope> scopes) {}
}
