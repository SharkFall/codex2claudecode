import { classifyHttpError, classifyNetworkError, kiroStreamExceptionStatus, publicHttpErrorBody, type KiroErrorCategory } from "./errors"
import type { KiroEffortSchemaPath } from "./model-metadata"

export type KiroAuthType = "kiro_desktop" | "aws_sso_oidc"

export interface KiroAuthTokenFile {
  accessToken: string
  refreshToken: string
  expiresAt: string
  region: string
  accountId?: string
  label?: string
  name?: string
  email?: string
  sourceAuthFile?: string
  sourceAccountIndex?: number
  sourceAccountKey?: string
  clientIdHash?: string
  clientId?: string
  clientSecret?: string
  profileArn?: string
  [key: string]: unknown
}

export interface KiroManagedAuthFile {
  activeAccount?: string
  accounts: KiroAuthTokenFile[]
  [key: string]: unknown
}

export type KiroAuthFileData = KiroAuthTokenFile | KiroAuthTokenFile[] | KiroManagedAuthFile

export interface KiroDeviceRegistrationFile {
  clientId: string
  clientSecret: string
}

export interface KiroRefreshResponse {
  accessToken: string
  refreshToken: string
  expiresIn: number
  profileArn?: string
}

export interface SsoOidcRefreshResponse {
  accessToken: string
  refreshToken: string
  expiresIn: number
}

export interface KiroConversationState {
  conversationId: string
  currentMessage: KiroCurrentMessage
  chatTriggerType: "MANUAL"
  history?: KiroHistoryEntry[]
}

export interface KiroCurrentMessage {
  userInputMessage: KiroUserInputMessage
}

export interface KiroUserInputMessage {
  content: string
  modelId: string
  origin: "AI_EDITOR"
  userInputMessageContext?: KiroUserInputMessageContext
  images?: KiroImage[]
}

export interface KiroUserInputMessageContext {
  toolResults?: KiroToolResult[]
  tools?: KiroToolSpecification[]
}

export interface KiroAssistantResponseMessage {
  content: string
  toolUses?: KiroToolUse[]
}

export type KiroHistoryEntry =
  | { userInputMessage: KiroUserInputMessage }
  | { assistantResponseMessage: KiroAssistantResponseMessage }

export interface KiroToolSpecification {
  toolSpecification: {
    name: string
    description: string
    inputSchema: { json: Record<string, unknown> }
  }
}

export interface KiroToolUse {
  toolUseId: string
  name: string
  input: Record<string, unknown>
}

export interface KiroToolResult {
  toolUseId: string
  content: Array<{ text: string }>
  status: "success"
}

export interface KiroImage {
  format: string
  source: { bytes: string }
}

export interface KiroGeneratePayload {
  conversationState: KiroConversationState
  profileArn?: string
  additionalModelRequestFields?: KiroAdditionalModelRequestFields
}

export type KiroAdditionalModelRequestFields =
  | { output_config: { effort: string } }
  | { reasoning: { effort: string } }

export interface KiroEffortSelection {
  schemaPath: KiroEffortSchemaPath
  level: string
}

export interface KiroContentEvent {
  content: string
  followupPrompt?: string
}

export interface KiroToolStartEvent {
  name: string
  toolUseId: string
  input: string | Record<string, unknown>
  stop?: boolean
}

export interface KiroToolInputEvent {
  input: string | Record<string, unknown>
}

export interface KiroToolStopEvent {
  stop: boolean
}

export interface KiroUsageEvent {
  usage: number | Record<string, unknown>
}

export interface KiroContextUsageEvent {
  contextUsagePercentage: number
}

/**
 * Terminal `metadataEvent` frame: Kiro ends a turn with this, carrying the reason it stopped.
 *
 * A turn can finish with only this frame and no assistant content when the model produces nothing,
 * so it is the difference between a legitimately empty turn and a genuinely broken stream.
 */
export interface KiroMetadataEvent {
  stopReason?: string
  stopDetails?: Record<string, unknown>
}

export type KiroParsedEvent =
  | KiroContentEvent
  | KiroToolStartEvent
  | KiroToolInputEvent
  | KiroToolStopEvent
  | KiroUsageEvent
  | KiroContextUsageEvent
  | KiroMetadataEvent

/**
 * Canonical stop reason for a Kiro `metadataEvent.stopReason`.
 *
 * Kiro sends AWS-style upper-snake values; matching is case- and separator-insensitive so a wire
 * spelling such as `GUARDRAILS_INTERVENED`, `guardrail_intervened`, or `ContentFiltered` all land on
 * `refusal`. `normal` marks the ordinary content-bearing endings, leaving `refusal` as the one that a
 * caller may want to surface; an unrecognized value is treated as a normal `end_turn`.
 */
export function canonicalKiroStopReason(raw: string): { stopReason: string; normal: boolean } {
  const key = raw.toLowerCase().replace(/[^a-z]/g, "")
  if (key === "endturn" || key === "complete" || key === "finished") return { stopReason: "end_turn", normal: true }
  if (key === "maxtokens" || key === "maxlength" || key === "length") return { stopReason: "max_tokens", normal: true }
  if (key === "stopsequence") return { stopReason: "stop_sequence", normal: true }
  if (key === "tooluse") return { stopReason: "tool_use", normal: true }
  if (key === "contentfiltered" || key === "guardrailintervened" || key === "guardrailsintervened") {
    return { stopReason: "refusal", normal: false }
  }
  return { stopReason: "end_turn", normal: true }
}

export interface KiroToolCall {
  callId: string
  name: string
  arguments: string
}

export class ToolNameTooLongError extends Error {
  constructor(message: string) {
    super(message)
    this.name = "ToolNameTooLongError"
  }
}

export class PayloadTooLargeError extends Error {
  readonly status: number

  constructor(message: string, options: { status?: number } = {}) {
    super(message)
    this.name = "PayloadTooLargeError"
    this.status = options.status ?? 413
  }
}

export class KiroHttpError extends Error {
  readonly status: number
  readonly headers: Headers
  readonly body: string
  readonly category: KiroErrorCategory

  constructor(status: number, headers: Headers, body: string) {
    super(`Kiro API error: ${status}`)
    this.name = "KiroHttpError"
    this.status = status
    this.headers = headers
    this.body = body
    this.category = classifyHttpError(status, body)
  }
}

/**
 * An exception frame Kiro sent inside an HTTP 200 EventStream body.
 *
 * `message` is the public error text, already redacted and bounded, and `status` is the HTTP status
 * the gateway reports for it when the client has not received a response yet.
 */
export class KiroStreamExceptionError extends Error {
  readonly exceptionType: string | undefined
  readonly status: number

  constructor(exceptionType: string | undefined, upstreamMessage: string) {
    const status = kiroStreamExceptionStatus(exceptionType)
    super(publicHttpErrorBody(status, `Kiro stream exception (${exceptionType ?? "unknown"}): ${upstreamMessage}`))
    this.name = "KiroStreamExceptionError"
    this.exceptionType = exceptionType
    this.status = status
  }
}

export class KiroNetworkError extends Error {
  readonly category: KiroErrorCategory
  readonly detail: string

  constructor(error: unknown) {
    const classified = classifyNetworkError(error)
    super(classified.message)
    this.name = "KiroNetworkError"
    this.category = classified.category
    this.detail = classified.detail
  }
}

export class KiroMcpError extends Error {
  constructor(message: string) {
    super(message)
    this.name = "KiroMcpError"
  }
}
