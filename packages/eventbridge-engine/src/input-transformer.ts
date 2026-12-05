import type { EventEnvelope, InputTransformer } from '@streambridge/core';

function extractJsonPath(root: Record<string, unknown>, path: string): unknown {
  const normalized = path.startsWith('$.') ? path.slice(2) : path;
  const parts = normalized.split('.');
  let current: unknown = root;
  for (const part of parts) {
    if (current === null || typeof current !== 'object') return undefined;
    current = (current as Record<string, unknown>)[part];
  }
  return current;
}

export function applyInputTransformer(event: EventEnvelope, transformer?: InputTransformer): string {
  if (!transformer) {
    return JSON.stringify(event);
  }

  const root: Record<string, unknown> = {
    id: event.id,
    source: event.source,
    'detail-type': event.detailType,
    detailType: event.detailType,
    detail: event.detail,
    time: event.time,
  };

  let output = transformer.template;
  for (const [placeholder, jsonPath] of Object.entries(transformer.inputPathsMap)) {
    const resolved = extractJsonPath(root, jsonPath);
    const replacement = resolved === undefined ? '' : String(resolved);
    output = output.split(`<${placeholder}>`).join(replacement);
  }
  return output;
}
