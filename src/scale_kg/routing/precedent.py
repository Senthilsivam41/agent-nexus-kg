"""Three-stage hybrid PrecedentRetriever and Decision causal explanation service."""

from __future__ import annotations

import math
import re
import time
from collections import Counter, defaultdict
from collections.abc import Callable

from scale_kg.core.guardrails import GuardrailEnforcer
from scale_kg.core.models import (
    DecisionExplanation,
    Domain,
    EntityNode,
    ExplainDecisionRequest,
    PrecedentRecord,
    PrecedentRequest,
    PrecedentResponse,
    RelationshipEdge,
    TraversalRequest,
)
from scale_kg.ingestion.decision_trace import canonical_decision_id
from scale_kg.lakehouse.store import LakehouseContentStore
from scale_kg.routing.coordinator import QueryCoordinator
from scale_kg.routing.directory import EntityResolutionError
from scale_kg.routing.hybrid_rag import (
    InMemoryVectorIndex,
    VectorIndex,
    cosine_similarity,
)
from scale_kg.security.auth import AuthorizationError

_TOKEN_RE = re.compile(r"[a-z0-9]+")


def _lexical_cosine_similarity(text_a: str, text_b: str) -> float:
    """Compute token-frequency cosine similarity safely for fallback ranking."""
    tokens_a = Counter(_TOKEN_RE.findall(text_a.lower()))
    tokens_b = Counter(_TOKEN_RE.findall(text_b.lower()))
    if not tokens_a or not tokens_b:
        return 0.0
    common = set(tokens_a) & set(tokens_b)
    if not common:
        return 0.0
    dot = sum(tokens_a[tok] * tokens_b[tok] for tok in common)
    norm_a = math.sqrt(sum(cnt * cnt for cnt in tokens_a.values()))
    norm_b = math.sqrt(sum(cnt * cnt for cnt in tokens_b.values()))
    if norm_a == 0.0 or norm_b == 0.0:
        return 0.0
    return dot / (norm_a * norm_b)


def _normalize_policy_token(raw: str) -> str:
    """Extract base policy_id from canonical ``context:policy:<id>:<ver>`` or raw id."""
    cleaned = raw.strip()
    if cleaned.startswith("context:policy:"):
        rest = cleaned[len("context:policy:") :]
        return rest.split(":", 1)[0]
    return cleaned


class PrecedentRetriever:
    """Retrieves ranked decision precedents and causal explanations under guardrails."""

    SEMANTIC_WEIGHT = 0.45
    GRAPH_OVERLAP_WEIGHT = 0.25
    RECENCY_WEIGHT = 0.15
    TRUST_WEIGHT = 0.15

    def __init__(
        self,
        *,
        coordinator: QueryCoordinator,
        vector_index: VectorIndex | None = None,
        lakehouse: LakehouseContentStore | None = None,
        enforcer: GuardrailEnforcer | None = None,
        embedder: Callable[[str], list[float]] | None = None,
        clock: Callable[[], float] | None = None,
        recency_half_life_days: float = 90.0,
    ) -> None:
        if recency_half_life_days <= 0.0:
            raise ValueError(
                f"recency_half_life_days must be > 0, got {recency_half_life_days}."
            )
        self.coordinator = coordinator
        self.vector_index = vector_index
        self.lakehouse = lakehouse
        self._enforcer = enforcer or coordinator._enforcer
        self.embedder = embedder
        self._clock = clock or time.time
        self.recency_half_life_days = recency_half_life_days
        self._decay_lambda = math.log(2.0) / (recency_half_life_days * 86400.0)

    def _resolve_query_embedding(self, request: PrecedentRequest) -> list[float] | None:
        if request.intent_embedding:
            return request.intent_embedding
        if request.intent_text and self.embedder is not None:
            return self.embedder(request.intent_text)
        return None

    @staticmethod
    def _is_decision_node(node: EntityNode) -> bool:
        return node.domain == Domain.CONTEXT and node.entity_type.lower() == "decision"

    @staticmethod
    def _matches_scope(
        node: EntityNode,
        *,
        tenant_id: str,
        domain_scope: str | None,
        since_epoch: int,
    ) -> bool:
        if str(node.routing_props.get("tenant_id", "")) != tenant_id:
            return False
        if (
            domain_scope
            and str(node.routing_props.get("domain_scope", "")) != domain_scope
        ):
            return False
        ts_val = node.routing_props.get("ts_epoch", 0)
        try:
            ts_epoch = int(ts_val)
        except (TypeError, ValueError):
            ts_epoch = 0
        return ts_epoch >= since_epoch

    async def get_precedents(self, request: PrecedentRequest) -> PrecedentResponse:
        """Execute 3-stage hybrid semantic + graph precedent retrieval."""
        started_perf = time.perf_counter()
        timings: dict[str, float] = {}

        effective_hops = min(
            max(1, request.max_hops if request.max_hops > 0 else 2),
            self._enforcer.config.max_depth,
        )
        effective_fanout = min(
            max(1, request.max_fanout if request.max_fanout > 0 else 200),
            200,
        )
        ref_ts = (
            request.reference_ts_epoch
            if request.reference_ts_epoch is not None
            else int(self._clock())
        )
        since_epoch = ref_ts - (request.time_window_days * 86400)

        # Stage 1: Hybrid candidate seeding (vector + CONSULTED + GOVERNED_BY).
        t1 = time.perf_counter()
        query_emb = self._resolve_query_embedding(request)
        vec_scores: dict[str, float] = {}
        seed_order: list[str] = []
        seen_seeds: set[str] = set()
        seed_nodes: dict[str, EntityNode] = {}

        def _add_seed(decision_id: str, node: EntityNode | None = None) -> None:
            if decision_id in seen_seeds or len(seed_order) >= effective_fanout:
                return
            if node is not None:
                if not self._is_decision_node(node):
                    return
                if not self._matches_scope(
                    node,
                    tenant_id=request.tenant_id,
                    domain_scope=request.domain_scope,
                    since_epoch=since_epoch,
                ):
                    return
                seed_nodes[decision_id] = node
            seen_seeds.add(decision_id)
            seed_order.append(decision_id)

        if self.vector_index is not None and query_emb is not None:
            vec_hits = self.vector_index.search(
                query_emb,
                top_k=effective_fanout,
                domains=[Domain.CONTEXT],
            )
            for hit in vec_hits:
                if not hit.entity_id.startswith("context:decision:"):
                    continue
                vec_scores[hit.entity_id] = max(0.0, min(1.0, float(hit.score)))
                node = await self.coordinator.get_node(hit.entity_id)
                if node is not None:
                    _add_seed(hit.entity_id, node)

        unique_shards = self.coordinator._unique_shards()
        canonical_req_entities: set[str] = set()
        for raw_ent_id in request.entity_ids:
            cid = self.coordinator.directory.canonicalize(raw_ent_id)
            canonical_req_entities.add(cid)
            for shard in unique_shards:
                in_pairs = await shard.get_neighbors(
                    cid,
                    edge_types=["CONSULTED"],
                    domains=[Domain.CONTEXT],
                    direction="in",
                    limit=effective_fanout,
                )
                for _edge, dec_node in in_pairs:
                    _add_seed(dec_node.id, dec_node)

        context_shard = self.coordinator.shard_for(Domain.CONTEXT)
        for raw_pol_id in request.policy_ids:
            if raw_pol_id.startswith("context:policy:"):
                in_pairs = await context_shard.get_neighbors(
                    raw_pol_id,
                    edge_types=["GOVERNED_BY"],
                    direction="in",
                    limit=effective_fanout,
                )
                for _edge, dec_node in in_pairs:
                    _add_seed(dec_node.id, dec_node)

        timings["seed_discovery"] = round((time.perf_counter() - t1) * 1000.0, 3)

        if not seed_order:
            total_ms = (time.perf_counter() - started_perf) * 1000.0
            timings["total"] = round(total_ms, 3)
            return PrecedentResponse(
                precedents=[],
                candidates_scanned=0,
                query_latency_ms=round(total_ms),
                stage_timings_ms=timings,
            )

        # Stage 2: Guardrailed k-hop expansion & SUPERSEDES / HITL resolution.
        t2 = time.perf_counter()
        traversal_req = TraversalRequest(
            seed_ids=seed_order,
            max_depth=effective_hops,
            max_results=min(
                self._enforcer.config.max_results, max(effective_fanout * 10, 50)
            ),
            max_execution_seconds=request.max_execution_seconds,
            max_expanded_nodes=request.max_expanded_nodes,
        )
        tracker = self._enforcer.create_runtime_tracker(traversal_req)
        traversal = await self.coordinator.traverse_k_hop(traversal_req)
        aborted = traversal.metrics.aborted
        violation = traversal.metrics.violation

        nodes_by_id: dict[str, EntityNode] = {**seed_nodes}
        for node in traversal.nodes:
            nodes_by_id[node.id] = node

        out_edges_by_src: dict[str, list[RelationshipEdge]] = defaultdict(list)
        incoming_supersedes: set[str] = set()
        for edge in traversal.edges:
            out_edges_by_src[edge.source_id].append(edge)
            if edge.edge_type == "SUPERSEDES":
                incoming_supersedes.add(edge.target_id)

        candidates: list[EntityNode] = [
            node
            for node in nodes_by_id.values()
            if self._is_decision_node(node)
            and self._matches_scope(
                node,
                tenant_id=request.tenant_id,
                domain_scope=request.domain_scope,
                since_epoch=since_epoch,
            )
        ]

        # Build overlap sets for Jaccard similarity.
        req_policy_tokens = {_normalize_policy_token(p) for p in request.policy_ids}
        req_overlap_keys: set[str] = {
            *(f"e:{eid}" for eid in canonical_req_entities),
            *(f"p:{tok}" for tok in req_policy_tokens if tok),
        }

        scored_items: list[tuple[PrecedentRecord, EntityNode]] = []
        candidates_scanned = 0

        for idx, dec in enumerate(candidates):
            step_violation = tracker.check_step(
                depth=traversal.metrics.depth_reached,
                expanded_nodes=traversal.metrics.nodes_expanded + idx,
                results_count=len(scored_items),
            )
            if step_violation is not None:
                aborted = True
                violation = step_violation
                break

            candidates_scanned += 1
            status_upper = str(dec.routing_props.get("status", "PROPOSED")).upper()

            if not request.include_superseded:
                if status_upper == "SUPERSEDED" or dec.id in incoming_supersedes:
                    continue
                sup_in = await context_shard.get_neighbors(
                    dec.id,
                    edge_types=["SUPERSEDES"],
                    direction="in",
                    limit=5,
                )
                same_tenant_sup = any(
                    str(sup_node.routing_props.get("tenant_id", ""))
                    == request.tenant_id
                    for _e, sup_node in sup_in
                )
                if same_tenant_sup:
                    continue

            dec_edges = list(out_edges_by_src.get(dec.id, []))
            consulted_ids: set[str] = set()
            dec_policy_tokens: set[str] = set()
            policy_states: list[str] = []
            hitl_rationales: list[str] = []
            has_human_approval = False
            was_overridden = status_upper == "OVERRIDDEN"

            for edge in dec_edges:
                etype = edge.edge_type
                if etype == "CONSULTED":
                    consulted_ids.add(edge.target_id)
                elif etype == "GOVERNED_BY":
                    pol_node = nodes_by_id.get(edge.target_id)
                    pol_id = (
                        str(pol_node.routing_props.get("policy_id", ""))
                        if pol_node is not None
                        else ""
                    )
                    if not pol_id:
                        pol_id = _normalize_policy_token(edge.target_id)
                    ver = str(edge.routing_props.get("policy_version", ""))
                    state = str(edge.routing_props.get("compliance_state", ""))
                    dec_policy_tokens.add(pol_id)
                    policy_states.append(
                        f"{pol_id}:{ver}:{state}" if ver else f"{pol_id}:{state}"
                    )
                elif etype == "APPROVED_BY":
                    actor_node = nodes_by_id.get(edge.target_id)
                    actor_type = (
                        str(actor_node.routing_props.get("actor_type", "")).upper()
                        if actor_node is not None
                        else ""
                    )
                    if (
                        actor_type == "HUMAN"
                        or ":HUMAN:" in edge.target_id
                        or actor_node is None
                    ):
                        has_human_approval = True
                    rationale = str(
                        edge.routing_props.get("rationale_short", "")
                    ).strip()
                    if rationale:
                        hitl_rationales.append(rationale)
                elif etype == "OVERRIDDEN_BY":
                    was_overridden = True
                    rationale = str(
                        edge.routing_props.get("rationale_short", "")
                    ).strip()
                    if rationale:
                        hitl_rationales.append(rationale)

            if was_overridden and not request.include_overridden:
                continue

            # Stage 3 component scores (calculated inline before lazy hydration).
            summary_text = str(dec.routing_props.get("summary_text", ""))
            if dec.id in vec_scores:
                s_vec = vec_scores[dec.id]
            elif (
                query_emb is not None
                and isinstance(self.vector_index, InMemoryVectorIndex)
                and dec.id in self.vector_index._vectors
            ):
                s_vec = max(
                    0.0,
                    min(
                        1.0,
                        cosine_similarity(
                            query_emb, self.vector_index._vectors[dec.id]
                        ),
                    ),
                )
            elif query_emb is None and request.intent_text and summary_text:
                s_vec = max(
                    0.0,
                    min(
                        1.0,
                        _lexical_cosine_similarity(request.intent_text, summary_text),
                    ),
                )
            else:
                s_vec = 0.0

            dec_overlap_keys: set[str] = {
                *(f"e:{eid}" for eid in consulted_ids),
                *(f"p:{tok}" for tok in dec_policy_tokens if tok),
            }
            if req_overlap_keys:
                union = req_overlap_keys | dec_overlap_keys
                inter = req_overlap_keys & dec_overlap_keys
                s_graph = len(inter) / len(union) if union else 0.0
            else:
                s_graph = 0.0

            ts_epoch = int(dec.routing_props.get("ts_epoch", 0))
            age_seconds = max(0, ref_ts - ts_epoch)
            s_recency = math.exp(-self._decay_lambda * age_seconds)

            if was_overridden:
                t_trust = 0.8
            elif has_human_approval:
                t_trust = 1.0
            else:
                t_trust = 0.5

            composite = round(
                self.SEMANTIC_WEIGHT * s_vec
                + self.GRAPH_OVERLAP_WEIGHT * s_graph
                + self.RECENCY_WEIGHT * s_recency
                + self.TRUST_WEIGHT * t_trust,
                6,
            )

            matched_entities = sorted(canonical_req_entities & consulted_ids)
            record = PrecedentRecord(
                decision_id=dec.id,
                action_type=str(dec.routing_props.get("action_type", "")),
                status=status_upper,
                summary_text=summary_text,
                composite_score=composite,
                vector_score=round(s_vec, 6),
                graph_overlap_score=round(s_graph, 6),
                recency_score=round(s_recency, 6),
                trust_score=t_trust,
                ts_epoch=ts_epoch,
                lakehouse_ref=dec.lakehouse_ref or "",
                matched_entity_ids=matched_entities,
                policy_states=sorted(set(policy_states)),
                hitl_rationales=hitl_rationales,
                was_overridden=was_overridden,
                otel_trace_id=str(dec.routing_props.get("otel_trace_id", "")),
                langfuse_trace_id=str(dec.routing_props.get("langfuse_trace_id", "")),
            )
            scored_items.append((record, dec))

        timings["graph_expand_and_filter"] = round(
            (time.perf_counter() - t2) * 1000.0, 3
        )

        # Stage 3: Composite ranking & lazy Lakehouse hydration for top_k only.
        t3 = time.perf_counter()
        scored_items.sort(
            key=lambda pair: (
                -pair[0].composite_score,
                -pair[0].ts_epoch,
                pair[0].decision_id,
            )
        )
        top_pairs = scored_items[: request.top_k]

        if request.hydrate_payloads and self.lakehouse is not None and top_pairs:
            refs = [rec.lakehouse_ref for rec, _ in top_pairs if rec.lakehouse_ref]
            if refs:
                hydrated = self.lakehouse.hydrate_batch(refs)
                for rec, _ in top_pairs:
                    doc = hydrated.get(rec.lakehouse_ref)
                    if doc is not None:
                        rec.hydrated_payload = doc.content

        timings["rank_and_hydrate"] = round((time.perf_counter() - t3) * 1000.0, 3)
        total_ms = (time.perf_counter() - started_perf) * 1000.0
        timings["total"] = round(total_ms, 3)

        return PrecedentResponse(
            precedents=[rec for rec, _ in top_pairs],
            candidates_scanned=candidates_scanned,
            query_latency_ms=round(total_ms),
            aborted=aborted,
            violation=violation,
            stage_timings_ms=timings,
        )

    async def explain_decision(
        self, request: ExplainDecisionRequest
    ) -> DecisionExplanation:
        """Assemble the causal subgraph, HITL rationales, and payload for a decision."""
        started_perf = time.perf_counter()
        decision_node = await self.coordinator.get_node(request.decision_id)
        if decision_node is None:
            canon_id = canonical_decision_id(request.decision_id)
            decision_node = await self.coordinator.get_node(canon_id)
        if decision_node is None or not self._is_decision_node(decision_node):
            raise EntityResolutionError(f"Decision '{request.decision_id}' not found.")

        dec_tenant = str(decision_node.routing_props.get("tenant_id", ""))
        if dec_tenant != request.tenant_id:
            raise AuthorizationError(
                f"Decision '{decision_node.id}' is not accessible for tenant '{request.tenant_id}'."
            )

        effective_depth = min(
            max(1, request.lineage_depth),
            self._enforcer.config.max_depth,
        )
        traversal = await self.coordinator.traverse_k_hop(
            TraversalRequest(
                seed_ids=[decision_node.id],
                max_depth=effective_depth,
            )
        )

        nodes_by_id: dict[str, EntityNode] = {n.id: n for n in traversal.nodes}
        collected_edges: list[RelationshipEdge] = list(traversal.edges)
        seen_edge_keys = {
            (e.source_id, e.target_id, e.edge_type) for e in collected_edges
        }

        policies: dict[str, EntityNode] = {}
        actors: dict[str, EntityNode] = {}
        tool_calls: dict[str, EntityNode] = {}
        consulted: dict[str, EntityNode] = {}
        upstream_decisions: dict[str, EntityNode] = {}
        hitl_rationales: list[str] = []

        for edge in traversal.edges:
            if edge.source_id != decision_node.id:
                continue
            target = nodes_by_id.get(edge.target_id)
            if target is None:
                continue
            if edge.edge_type == "GOVERNED_BY":
                policies[target.id] = target
            elif edge.edge_type in ("DECIDED_BY", "APPROVED_BY", "OVERRIDDEN_BY"):
                actors[target.id] = target
                rationale = str(edge.routing_props.get("rationale_short", "")).strip()
                if rationale and edge.edge_type in ("APPROVED_BY", "OVERRIDDEN_BY"):
                    hitl_rationales.append(rationale)
            elif edge.edge_type == "EXECUTED":
                tool_calls[target.id] = target
            elif edge.edge_type == "CONSULTED":
                consulted[target.id] = target
            elif edge.edge_type == "DEPENDS_ON":
                upstream_decisions[target.id] = target

        # Inbound INITIATED (trigger) and SUPERSEDES (invalidating decisions) edges.
        context_shard = self.coordinator.shard_for(Domain.CONTEXT)
        inbound_pairs = await context_shard.get_neighbors(
            decision_node.id,
            edge_types=["INITIATED", "SUPERSEDES"],
            direction="in",
            limit=100,
        )
        trigger: EntityNode | None = None
        superseded_by: dict[str, EntityNode] = {}
        for edge, src_node in inbound_pairs:
            src_tenant = str(src_node.routing_props.get("tenant_id", ""))
            if src_tenant and src_tenant != request.tenant_id:
                continue
            ekey = (edge.source_id, edge.target_id, edge.edge_type)
            if ekey not in seen_edge_keys:
                seen_edge_keys.add(ekey)
                collected_edges.append(edge)
            if edge.edge_type == "INITIATED" and trigger is None:
                trigger = src_node
            elif edge.edge_type == "SUPERSEDES":
                superseded_by[src_node.id] = src_node

        hydrated_payload: str | None = None
        if self.lakehouse is not None and decision_node.lakehouse_ref:
            doc = self.lakehouse.get_document(decision_node.lakehouse_ref)
            if doc is not None:
                hydrated_payload = doc.content

        total_ms = (time.perf_counter() - started_perf) * 1000.0
        return DecisionExplanation(
            decision_id=decision_node.id,
            tenant_id=request.tenant_id,
            decision=decision_node,
            trigger=trigger,
            policies=sorted(policies.values(), key=lambda n: n.id),
            actors=sorted(actors.values(), key=lambda n: n.id),
            tool_calls=sorted(
                tool_calls.values(),
                key=lambda n: int(n.routing_props.get("seq_no", 0)),
            ),
            consulted_entities=sorted(consulted.values(), key=lambda n: n.id),
            upstream_decisions=sorted(upstream_decisions.values(), key=lambda n: n.id),
            superseded_by=sorted(superseded_by.values(), key=lambda n: n.id),
            edges=collected_edges,
            hitl_rationales=hitl_rationales,
            hydrated_payload=hydrated_payload,
            otel_trace_id=str(decision_node.routing_props.get("otel_trace_id", "")),
            langfuse_trace_id=str(
                decision_node.routing_props.get("langfuse_trace_id", "")
            ),
            query_latency_ms=round(total_ms),
        )
