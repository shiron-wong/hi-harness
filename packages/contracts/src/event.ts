import { z } from 'zod';

/** Original channel conversation locator; distinct from a hi harness conversation ID. */
export const SourceConversationSchema = z.strictObject({
  app: z.string().min(1).max(256),
  connectionId: z.string().min(1).max(512).optional(),
  id: z.string().min(1).max(512),
  kind: z.enum(['group', 'direct']).optional(),
  title: z.string().min(1).max(2000).optional(),
  messages: z
    .array(
      z.strictObject({
        id: z.string().min(1).max(512),
        threadId: z.string().min(1).max(512).optional(),
        rootMessageId: z.string().min(1).max(512).optional(),
      }),
    )
    .optional(),
});
export type SourceConversation = z.infer<typeof SourceConversationSchema>;

/** Event citation; a pinned Decision attempt also supplies the original model context. */
export const MessageEventReferenceSchema = z.strictObject({
  eventId: z.string().min(1).max(200),
  title: z.string().min(1).max(2000),
  /** Pins the original Decision attempt, including all of its request batches. */
  decisionBatchId: z.string().min(1).max(200).optional(),
});
export type MessageEventReference = z.infer<typeof MessageEventReferenceSchema>;

export const EventTargetSchema = z.strictObject({
  type: z.enum(['goal_session', 'main_session']),
  id: z.string().min(1),
});

/** A source fact. Identity and permission are supplied by the receiving host. */
export const EventSchema = z.strictObject({
  request_id: z.string().min(1),
  timestamp: z.iso.datetime({ offset: true }),
  target: EventTargetSchema.optional(),
  client: z.strictObject({
    os: z.string().min(1),
    app: z.string().min(1),
    /** source_conversation_id, when supplied, identifies a conversation within this connection/app. */
    detail: z.record(z.string(), z.json()),
  }),
  body: z.json(),
  /** Source-owned background for interpreting body; not a newly occurring fact. */
  context: z.json().optional(),
  /** Optional source-authored Decision view. Stored body/context remain the Runtime source. */
  decision_preview: z.strictObject({ body: z.json(), context: z.json().optional() }).optional(),
  /** Optional memory-extraction policy; `'skip'` excludes routine state snapshots from long-term memory generation while keeping normal routing. */
  memory_policy: z.enum(['default', 'skip']).optional(),
});

export const ReceivedEventSchema = z.strictObject({
  event: EventSchema,
  receive_timestamp: z.iso.datetime({ offset: true }),
});

export const BatchReceiptSchema = z.strictObject({
  batch_id: z.string().min(1),
  status: z.enum(['accepted', 'duplicate']),
});

export type EventTarget = z.infer<typeof EventTargetSchema>;
export type Event = z.infer<typeof EventSchema>;
export type ReceivedEvent = z.infer<typeof ReceivedEventSchema>;
export type BatchReceipt = z.infer<typeof BatchReceiptSchema>;
