import { isDeepStrictEqual } from 'node:util';
import type { DecisionContext, DecisionInput, DecisionQuestion, DecisionTag } from '@hh/contracts';
import { createPromptService } from '@hh/prompts';

/** Compile a caller-owned snapshot; this does not read or modify goal/session state. */
export async function compileDecisionContext(
  input: DecisionInput,
  previousDecisions: readonly {
    request_id: string;
    target: DecisionQuestion['target'];
    tag: DecisionTag;
    title?: string | undefined;
  }[] = [],
  memory?: { profile: string; requestIds: ReadonlySet<string> },
): Promise<DecisionContext> {
  const prompts = createPromptService();
  const role = await prompts.render({ id: 'decision.role', version: '1.1.1', variables: {} });
  const ruleSections = input.routing_rules.map((rule, index) =>
    [
      section(`routing_rules[${index}]`, {
        ...rule.target,
        ...(rule.title ? { title: rule.title } : {}),
      }),
      section(`routing_rules[${index}].description`, structuredText(rule.description)),
      section(`routing_rules[${index}].progress`, structuredText(rule.progress)),
    ].join('\n\n'),
  );
  const questions: DecisionQuestion[] = [];
  for (const [eventIndex, { event }] of input.events.entries()) {
    for (const [ruleIndex, { target }] of input.routing_rules.entries()) {
      if (event.target && (event.target.type !== target.type || event.target.id !== target.id))
        continue;
      const isMain = target.type === 'main_session';
      const prompt = await prompts.render({
        id: isMain ? 'decision.main-event' : 'decision.events',
        version: isMain ? '1.2.0' : '1.6.0',
        variables: {
          event_path: `events[${eventIndex}].event`,
          rule_path: `routing_rules[${ruleIndex}]`,
        },
      });
      questions.push({
        id: `q${questions.length}`,
        request_id: event.request_id,
        target,
        instructions: `${role.text}\n${prompt.text}\n\n${isMain ? ruleSections.join('\n\n') : ruleSections[ruleIndex]}`,
      });
    }
  }
  const previous = input.events.flatMap(({ event }, index) => {
    const decisions = previousDecisions
      .filter(({ request_id }) => request_id === event.request_id)
      .map(({ target, title, tag }) => `${title ?? target.id}：${tag}`);
    return decisions.length
      ? [
          section(
            input.events.length === 1
              ? '本条事件此前的目标判断结果'
              : `第 ${index + 1} 条事件此前的目标判断结果`,
            decisions,
          ),
        ]
      : [];
  });
  const sections = [
    ...input.events.flatMap(eventMaterial),
    ...(input.last_advancement ? [section('last_advancement', input.last_advancement)] : []),
    section('subscriptions', input.subscriptions),
    section('user_profile', input.user_profile),
    ...previous,
  ];
  if (!memory) return { state: sections.join('\n\n'), questions };
  if (memory.profile && memory.profile !== input.user_profile)
    sections.push(section('memory_reference', memory.profile));
  const memoryQuestions = [];
  for (const [index, { event }] of input.events.entries()) {
    if (!memory.requestIds.has(event.request_id)) continue;
    const path = `events[${index}].event`;
    let bodyPath = path + '.body';
    let contextPath = path + '.context';
    const preview = event.decision_preview;
    if (preview && !isDeepStrictEqual(preview.body, event.body)) {
      bodyPath = path + '.original_body';
      sections.push(section(bodyPath, event.body));
    }
    if (
      event.context !== undefined &&
      preview?.context !== undefined &&
      !isDeepStrictEqual(preview.context, event.context)
    ) {
      contextPath = path + '.original_context';
      sections.push(section(contextPath, event.context));
    }
    const prompt = await prompts.render({
      id: 'decision.memory',
      version: '1.4.0',
      variables: {
        body_path: bodyPath,
        context_path: event.context === undefined ? '无' : contextPath,
      },
    });
    memoryQuestions.push({
      id: `memory${index}`,
      request_id: event.request_id,
      instructions: prompt.text,
    });
  }
  return { state: sections.join('\n\n'), questions, memoryQuestions };
}

function eventMaterial({ event, ...received }: DecisionInput['events'][number], index: number) {
  const { decision_preview, memory_policy: _memoryPolicy, ...original } = event;
  const { body, context, ...metadata } = { ...original, ...decision_preview };
  const path = `events[${index}].event`;
  return [
    section(path, { ...received, ...metadata }),
    section(path + '.body', body),
    ...(context === undefined ? [] : [section(path + '.context', context)]),
  ];
}

export async function compileEventDispatch(input: DecisionInput, path: string, count: number) {
  const prompt = await createPromptService().render({
    id: 'decision.dispatch',
    version: '1.0.0',
    variables: {
      materials: [
        section('user_profile', input.user_profile),
        section('subscriptions', input.subscriptions),
        section('routing_rules', input.routing_rules),
        section('material_file', { path, events: count }),
      ].join('\n\n'),
    },
  });
  return prompt.text;
}

// These contract fields can contain either caller-supplied prose or serialized host data.
function structuredText(text: string): unknown {
  try {
    return JSON.parse(text);
  } catch (error) {
    if (error instanceof SyntaxError) return text;
    throw error;
  }
}

function section(name: string, value: unknown): string {
  return `【${name}】\n${readable(value)}`;
}

/** Render the existing values, without dropping source-specific fields or inventing facts. */
function readable(value: unknown): string {
  if (typeof value === 'string') return value;
  if (Array.isArray(value))
    return value.length
      ? value.map((item) => `- ${readable(item).replaceAll('\n', '\n  ')}`).join('\n')
      : '[]';
  if (value && typeof value === 'object')
    return Object.entries(value)
      .map(([key, item]) => {
        const text = readable(item);
        return item !== null && typeof item === 'object'
          ? `${key}:\n${text
              .split('\n')
              .map((line) => `  ${line}`)
              .join('\n')}`
          : `${key}: ${text.replaceAll('\n', '\n  ')}`;
      })
      .join('\n');
  return JSON.stringify(value);
}

/** Memory-only context, called after every original target declined the event. */
export async function compileMemoryDecisionContext(
  input: Pick<DecisionInput, 'events'> & { memory_profile: string },
): Promise<DecisionContext> {
  const prompts = createPromptService();
  const memoryQuestions = await Promise.all(
    input.events.map(async ({ event }, index) => {
      const prompt = await prompts.render({
        id: 'decision.memory',
        version: '1.3.0',
        variables: { event_path: `events[${index}].event` },
      });
      return { id: `memory${index}`, request_id: event.request_id, instructions: prompt.text };
    }),
  );
  const state = input.events
    .flatMap(({ event, ...received }, index) => {
      const {
        body,
        context,
        decision_preview: _preview,
        memory_policy: _memoryPolicy,
        ...metadata
      } = event;
      const path = `events[${index}].event`;
      return [
        section(path, { ...received, ...metadata }),
        section(`${path}.body`, body),
        ...(context === undefined ? [] : [section(`${path}.context`, context)]),
      ];
    })
    .concat(section('user_profile', input.memory_profile))
    .join('\n\n');
  return { state, questions: [], memoryQuestions };
}
