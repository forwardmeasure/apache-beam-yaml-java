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

import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.PriorityQueue;
import java.util.Set;

/** Pure deterministic topological sort and cycle detection for {@link PipelinePlanner}. */
final class PlanTopology {
  private PlanTopology() {}

  record Result(List<String> orderedIds, List<String> cyclePath) {
    boolean hasCycle() {
      return !cyclePath.isEmpty();
    }
  }

  static Result sort(Collection<String> nodeIds, Map<String, Collection<String>> dependenciesById) {
    Map<String, Integer> inDegree = new LinkedHashMap<>();
    Map<String, List<String>> dependents = new LinkedHashMap<>();
    for (String id : nodeIds) {
      inDegree.put(id, 0);
      dependents.put(id, new ArrayList<>());
    }
    for (String id : nodeIds) {
      Set<String> uniqueDeps = new LinkedHashSet<>(dependenciesById.getOrDefault(id, List.of()));
      for (String dep : uniqueDeps) {
        if (inDegree.containsKey(dep)) {
          inDegree.merge(id, 1, Integer::sum);
          dependents.get(dep).add(id);
        }
      }
    }

    PriorityQueue<String> ready = new PriorityQueue<>();
    for (Map.Entry<String, Integer> e : inDegree.entrySet()) {
      if (e.getValue() == 0) {
        ready.add(e.getKey());
      }
    }

    List<String> ordered = new ArrayList<>(nodeIds.size());
    while (!ready.isEmpty()) {
      String id = ready.poll();
      ordered.add(id);
      for (String next : dependents.get(id)) {
        if (inDegree.merge(next, -1, Integer::sum) == 0) {
          ready.add(next);
        }
      }
    }

    if (ordered.size() == nodeIds.size()) {
      return new Result(ordered, List.of());
    }
    return new Result(ordered, findCyclePath(nodeIds, dependenciesById, inDegree));
  }

  private static List<String> findCyclePath(
      Collection<String> nodeIds,
      Map<String, Collection<String>> dependenciesById,
      Map<String, Integer> inDegree) {
    Map<String, Integer> color = new LinkedHashMap<>(); // 0=unvisited, 1=visiting, 2=done
    List<String> stack = new ArrayList<>();
    for (String id : nodeIds) {
      if (inDegree.getOrDefault(id, 0) > 0 && color.getOrDefault(id, 0) == 0) {
        List<String> found = dfsCycle(id, dependenciesById, color, stack);
        if (!found.isEmpty()) {
          return found;
        }
      }
    }
    return nodeIds.isEmpty() ? List.of() : List.of(nodeIds.iterator().next());
  }

  private static List<String> dfsCycle(
      String id,
      Map<String, Collection<String>> dependenciesById,
      Map<String, Integer> color,
      List<String> stack) {
    color.put(id, 1);
    stack.add(id);
    for (String dep : dependenciesById.getOrDefault(id, List.of())) {
      int c = color.getOrDefault(dep, 0);
      if (c == 1) {
        int idx = stack.indexOf(dep);
        List<String> cycle = new ArrayList<>(stack.subList(idx, stack.size()));
        cycle.add(dep);
        return cycle;
      }
      if (c == 0 && dependenciesById.containsKey(dep)) {
        List<String> res = dfsCycle(dep, dependenciesById, color, stack);
        if (!res.isEmpty()) {
          return res;
        }
      }
    }
    stack.remove(stack.size() - 1);
    color.put(id, 2);
    return List.of();
  }
}
