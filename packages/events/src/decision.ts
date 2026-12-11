import {
  DecisionAnswersSchema,
  DecisionInputSchema,
  DecidedEventsBatchSchema,
  DecisionProviderError,
  type DecisionProvider,
  type RequestContext,
  type DecisionAnswers,
  type DecidedEventsBatch,
} from '@hh/contracts';
import { compileDecisionContext, compileMemoryDecisionContext } from '@hh/context';
import type { EventDecisionService } from './api.js';

export function createEventDecisionService(
  source: DecisionProvider | ((request: RequestContext) => Promise<DecisionProvider>),
): EventDecisionService {
  const resolveProvider = (request?: RequestContext) => {
    if (typeof source !== 'function') return source;
    if (!request) throw new Error('decision_not_configured');
    return source(request);
  };
  return {
    async decide(value, request, recordRequest, loadMemoryProfile) {
      const input = DecisionInputSchema.parse(value);
      if (input.events.length === 0) {
        return { status: 'decided', batch: { batch_id: input.batch_id, events: [] } };
      }
      const decided: DecidedEventsBatch['events'] = [];
      const receivedEvents = new Map(input.events.map((entry) => [entry.event.request_id, entry]));
      const sessionId = (
        input.routing_rules.find((rule) => rule.target.type === 'main_session') ??
        input.routing_rules[0]!
      ).target.id;
      const memoryDecisions: NonNullable<DecidedEventsBatch['memory_decisions']> = [];
      let provider: DecisionProvider | undefined;
      let profile: Promise<string | undefined> | undefined;
      for (let offset = 0; offset < input.routing_rules.length; offset += 3) {
        const rules = input.routing_rules.slice(offset, offset + 3);
        const events = input.events.filter(
          ({ event }) =>
            !event.target ||
            rules.some(
              ({ target }) => target.type === event.target!.type && target.id === event.target!.id,
            ),
        );
        if (events.length === 0) continue;
        let context;
        let answers: DecisionAnswers;
        try {
          provider ??= await resolveProvider(request);
          let memory;
          if (provider.supportsMemoryQuestion && loadMemoryProfile) {
            // Explicit targets have one group. Untargeted events finish in the last group.
            const lastGroup = offset + rules.length === input.routing_rules.length;
            const requestIds = new Set(
              events
                .filter(
                  ({ event }) =>
                    event.memory_policy !== 'skip' &&
                    (event.target || lastGroup) &&
                    !decided.some(
                      (entry) =>
                        entry.event.request_id === event.request_id &&
                        entry.decision_result.tag !== 'record',
                    ),
                )
                .map(({ event }) => event.request_id),
            );
            if (requestIds.size) {
              profile ??= loadMemoryProfile();
              const value = await profile;
              if (value !== undefined) memory = { profile: value, requestIds };
            }
          }
          context = await compileDecisionContext(
            { ...input, events, routing_rules: rules },
            decided
              .filter(({ event }) =>
                events.some((entry) => entry.event.request_id === event.request_id),
              )
              .map(({ event, decision_result }) => ({
                request_id: event.request_id,
                ...decision_result,
                title: input.routing_rules.find(
                  ({ target }) =>
                    target.type === decision_result.target.type &&
                    target.id === decision_result.target.id,
                )!.title,
              })),
            memory,
          );
          const parsed = DecisionAnswersSchema.safeParse(
            await provider.evaluate(
              context,
              request
                ? { request: structuredClone(request), batchId: input.batch_id, sessionId }
                : undefined,
              recordRequest,
            ),
          );
          if (!parsed.success) throw new DecisionProviderError('invalid_response');
          answers = parsed.data;
          const memoryQuestions = context.memoryQuestions ?? [];
          if (
            Object.keys(answers).length !== context.questions.length + memoryQuestions.length ||
            memoryQuestions.some(({ id }) => answers[id] !== 'record' && answers[id] !== 'trash') ||
            context.questions.some(
              ({ id }) => !Object.hasOwn(answers, id) || answers[id] === 'trash',
            )
          )
            throw new DecisionProviderError('invalid_response');
          for (const { id, request_id } of memoryQuestions) {
            if (
              context.questions.some(
                (q) => q.request_id === request_id && answers[q.id] !== 'record',
              )
            )
              continue;
            memoryDecisions.push({ request_id, tag: answers[id] as 'record' | 'trash' });
          }
        } catch (error) {
          return {
            status: 'pending',
            input,
            reason: error instanceof DecisionProviderError ? error.reason : 'provider_error',
            ...(error instanceof DecisionProviderError && error.http_status !== undefined
              ? { http_status: error.http_status }
              : {}),
          };
        }
        for (const { id, request_id, target } of context.questions) {
          const received = receivedEvents.get(request_id)!;
          const { decision_preview: _preview, ...event } = received.event;
          decided.push({ ...received, event, decision_result: { target, tag: answers[id]! } });
        }
      }
      // Preserve the original event/target order even though requests are grouped by targets.
      const eventOrder = new Map(input.events.map(({ event }, index) => [event.request_id, index]));
      decided.sort(
        (a, b) => eventOrder.get(a.event.request_id)! - eventOrder.get(b.event.request_id)!,
      );
      const batch = DecidedEventsBatchSchema.parse({
        batch_id: input.batch_id,
        events: decided,
        ...(memoryDecisions.length ? { memory_decisions: memoryDecisions } : {}),
      });
      return { status: 'decided', batch };
    },
    async decideMemory(value, request, recordRequest) {
      const input = DecisionInputSchema.parse(value);
      if (input.memory_profile === undefined) throw new Error('memory_profile_required');
      const context = await compileMemoryDecisionContext({
        events: input.events,
        memory_profile: input.memory_profile,
      });
      try {
        const provider = await resolveProvider(request);
        const answers = DecisionAnswersSchema.parse(
          await provider.evaluate(
            context,
            request
              ? {
                  request: structuredClone(request),
                  batchId: input.batch_id,
                  sessionId:
                    input.routing_rules.find((rule) => rule.target.type === 'main_session')?.target
                      .id ?? input.routing_rules[0]!.target.id,
                }
              : undefined,
            recordRequest,
          ),
        );
        const questions = context.memoryQuestions!;
        if (
          Object.keys(answers).length !== questions.length ||
          questions.some(
            ({ id }) =>
              !Object.hasOwn(answers, id) || (answers[id] !== 'record' && answers[id] !== 'trash'),
          )
        )
          throw new DecisionProviderError('invalid_response');
        return {
          status: 'decided',
          batch: {
            batch_id: input.batch_id,
            events: [],
            memory_decisions: questions.map(({ id, request_id }) => ({
              request_id,
              tag: answers[id] as 'record' | 'trash',
            })),
          },
        };
      } catch (error) {
        return {
          status: 'pending',
          input,
          reason: error instanceof DecisionProviderError ? error.reason : 'provider_error',
          ...(error instanceof DecisionProviderError && error.http_status !== undefined
            ? { http_status: error.http_status }
            : {}),
        };
      }
    },
  };
}
