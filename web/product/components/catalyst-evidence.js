import { statusLabel } from "../core/labels.js";
import { createEvidenceBlock } from "./evidence.js";

export function sourceLink(parent, source) {
  if (!source?.url) return;
  const url = new URL(source.url);
  if (!["http:", "https:"].includes(url.protocol)) return;
  const link = document.createElement("a");
  link.href = url.href;
  link.target = "_blank";
  link.rel = "noopener noreferrer";
  link.textContent = source.title || source.source_name || "公开原文";
  parent.append(link);
}

export function appendHypotheses(parent, hypotheses = [], sources = []) {
  const byId = new Map(sources.map((source) => [source.evidence_id, source]));
  for (const hypothesis of hypotheses || []) {
    const block = createEvidenceBlock({
      summary: hypothesis.claim,
      rows: [
        ["传导机制", hypothesis.mechanism],
        ["研究方向", statusLabel(hypothesis.direction)],
        ["判断核证", statusLabel(hypothesis.status)],
      ],
    });
    for (const [label, ids] of [
      ["支持", hypothesis.supporting_evidence_ids],
      ["反证", hypothesis.counter_evidence_ids],
    ]) {
      for (const id of ids) {
        const source = byId.get(id);
        const evidence = createEvidenceBlock({
          summary: source
            ? `${label} · ${source.title}`
            : `${label}证据当前不可见`,
          rows: source
            ? [
                ["引用事实", source.supports_fact],
                ["公开时间", source.published_at || source.published_date],
                ["首次发现", source.first_seen_at],
                ["原文核查", statusLabel(source.access_status)],
              ]
            : [],
        });
        sourceLink(evidence, source);
        block.append(evidence);
      }
    }
    parent.append(block);
  }
}
