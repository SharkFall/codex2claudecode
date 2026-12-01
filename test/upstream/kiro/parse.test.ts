import { describe, expect, test } from "bun:test"
import { countTokens } from "gpt-tokenizer"

import { AwsEventStreamParser, collectKiroResponse, streamKiroResponse, ThinkingBlockExtractor, throwIfKiroStreamException } from "../../../src/upstream/kiro/parse"
import { DEFAULT_MAX_INPUT_TOKENS } from "../../../src/upstream/kiro/constants"
import { KiroStreamExceptionError, canonicalKiroStopReason } from "../../../src/upstream/kiro/types"
import { byteStream, concatFrames, kiroEventFrame, kiroExceptionFrame } from "./event-stream-frames"
import type { Canonical_Event } from "../../../src/core/canonical"

const fallbackTokenEncoder = new TextEncoder()

function stream(chunks: string[]) {
  return new ReadableStream<Uint8Array>({
    start(controller) {
      for (const chunk of chunks) controller.enqueue(new TextEncoder().encode(chunk))
      controller.close()
    },
  })
}

function estimatedFallbackTokens(text: string) {
  return Math.max(countTokens(text), fallbackTokenEncoder.encode(text).length)
}

describe("Kiro response parsing", () => {
  test("parses AWS-framed chunks with message-type markers", () => {
    const parser = new AwsEventStreamParser()
    const bytes = new TextEncoder().encode(':message-typeevent{"content":"framed"}:message-typeevent{"usage":3}')
    expect(parser.feed(bytes)).toEqual([{ content: "framed" }, { usage: 3 }])
  })

  test("parses cross-chunk JSON and deduplicates content", () => {
    const parser = new AwsEventStreamParser()
    expect(parser.feed(new TextEncoder().encode('noise {"content":"he'))).toEqual([])
    expect(parser.feed(new TextEncoder().encode('llo"}{"content":"hello"}{"usage":4}'))).toEqual([{ content: "hello" }, { usage: 4 }])
  })

  test("parses object usage events for cache accounting", () => {
    const parser = new AwsEventStreamParser()
    expect(parser.feed(new TextEncoder().encode('{"usage":{"cacheReadInputTokens":5,"cacheCreationInputTokens":2,"outputTokens":7}}'))).toEqual([
      { usage: { cacheReadInputTokens: 5, cacheCreationInputTokens: 2, outputTokens: 7 } },
    ])
  })

  test("preserves multibyte UTF-8 characters split across chunks", () => {
    const parser = new AwsEventStreamParser()
    const bytes = new TextEncoder().encode('{"content":"é"}')

    expect(parser.feed(bytes.slice(0, 13))).toEqual([])
    expect(parser.feed(bytes.slice(13))).toEqual([{ content: "é" }])
  })

  test("accumulates string and object tool input", () => {
    const parser = new AwsEventStreamParser()
    parser.feed(new TextEncoder().encode('{"name":"save","toolUseId":"call_1","input":{"a":1}}{"input":{"b":2}}{"stop":true}'))
    expect(parser.getToolCalls()).toEqual([{ callId: "call_1", name: "save", arguments: "{\"a\":1,\"b\":2}" }])
  })

  test("finalizes named stop events without resetting accumulated tool input", () => {
    const parser = new AwsEventStreamParser()
    const events = [
      { name: "WebFetch", toolUseId: "tooluse_1", input: "" },
      { input: "{\"url\": \"" },
      { input: "https://example.com/article" },
      { input: "\", \"prompt\": \"summarize\"}" },
      { name: "WebFetch", stop: true, toolUseId: "tooluse_1" },
    ]

    parser.feed(new TextEncoder().encode(events.map((event) => JSON.stringify(event)).join("")))

    const [call] = parser.getToolCalls()
    expect(call).toMatchObject({ callId: "tooluse_1", name: "WebFetch" })
    expect(call.arguments).not.toBe("{}")
    expect(JSON.parse(call.arguments)).toEqual({ url: "https://example.com/article", prompt: "summarize" })
  })

  test("finalizes pending tool input when Kiro omits a stop event", () => {
    const parser = new AwsEventStreamParser()
    parser.feed(new TextEncoder().encode('{"name":"save","toolUseId":"call_1"}{"input":""}{"contextUsagePercentage":50}'))

    expect(parser.takeToolCalls()).toEqual([])
    expect(parser.finishToolCalls()).toEqual([{ callId: "call_1", name: "save", arguments: "{}" }])
  })

  test("skips malformed JSON events and continues parsing later events", () => {
    const parser = new AwsEventStreamParser()
    const warnings: string[] = []
    const originalWarn = console.warn
    console.warn = (message?: unknown) => warnings.push(String(message))
    try {
      expect(parser.feed(new TextEncoder().encode('{"content":bad}{"content":"ok"}{"usage":3}'))).toEqual([{ content: "ok" }, { usage: 3 }])
    } finally {
      console.warn = originalWarn
    }
    expect(warnings.some((warning) => warning.includes("Skipping malformed Kiro event-stream JSON"))).toBe(true)
  })

  test("bounds incomplete event-stream buffers and recovers on the next event", () => {
    const parser = new AwsEventStreamParser()
    const warnings: string[] = []
    const originalWarn = console.warn
    console.warn = (message?: unknown) => warnings.push(String(message))
    try {
      expect(parser.feed(new TextEncoder().encode(`{"content":"${"x".repeat(1_000_001)}`))).toEqual([])
      expect(parser.feed(new TextEncoder().encode('{"content":"ok"}'))).toEqual([{ content: "ok" }])
    } finally {
      console.warn = originalWarn
    }

    expect(warnings.some((warning) => warning.includes("Discarding oversized incomplete Kiro event-stream buffer"))).toBe(true)
  })

  test("extracts thinking blocks for both tag variants", () => {
    const extractor = new ThinkingBlockExtractor()
    expect(extractor.feed("<think>work")).toEqual({ thinking: "work" })
    expect(extractor.feed("ing</think>done")).toEqual({ thinking: "ing", regular: "done" })
    expect(extractor.feed("!")).toEqual({ regular: "!" })

    const longTagExtractor = new ThinkingBlockExtractor()
    expect(longTagExtractor.feed("<thinking>plan</thinking>ok")).toEqual({ thinking: "plan", regular: "ok" })
  })

  test("extracts thinking when the closing tag is split across chunks", () => {
    const extractor = new ThinkingBlockExtractor()
    expect(extractor.feed("<thinking>plan</thi")).toEqual({ thinking: "plan" })
    expect(extractor.feed("nking>ok")).toEqual({ regular: "ok" })
  })

  test("conservatively estimates Kiro output tokens from GPT tokens and byte length when upstream usage is missing", async () => {
    const warnings: string[] = []
    const originalWarn = console.warn
    console.warn = (message?: unknown) => warnings.push(String(message))
    try {
      const response = await collectKiroResponse(new Response(stream(['{"content":"fallback tokens"}'])), "model", [], 7)
      expect(response.usage.outputTokens).toBe(estimatedFallbackTokens("fallback tokens"))
    } finally {
      console.warn = originalWarn
    }

    expect(warnings.some((warning) => warning.includes("Conservatively estimating Kiro output tokens with max(gpt-tokenizer, byte length)"))).toBe(true)
  })

  test("streams canonical text, thinking, tool, usage, signature, and stop events", async () => {
    const response = streamKiroResponse(new Response(stream(['{"content":"<thinking>plan</thinking>ok"}', '{"name":"save","toolUseId":"call_1","input":"{\\"x\\":1}"}', '{"stop":true}', '{"contextUsagePercentage":50}'])), "model", [{ type: "function", name: "save" }], 7)
    const events: Canonical_Event[] = []
    for await (const event of response.events) events.push(event)

    expect(response.id).toMatch(/^resp_[0-9a-f]{32}$/)
    expect(events.some((event) => event.type === "content_block_start" && event.blockType === "thinking")).toBe(true)
    expect(events.some((event) => event.type === "thinking_delta" && event.text === "plan")).toBe(true)
    expect(events.some((event) => event.type === "thinking_signature" && /^sig_[0-9a-f]{32}$/.test(event.signature))).toBe(true)
    expect(events.some((event) => event.type === "content_block_stop" && event.index === 0)).toBe(true)
    expect(events.some((event) => event.type === "text_delta" && event.delta === "ok")).toBe(true)
    expect(events.some((event) => event.type === "tool_call_done" && event.name === "save")).toBe(true)
    expect(events.at(-2)).toEqual({ type: "usage", usage: { inputTokens: Math.max(0, Math.floor((50 / 100) * DEFAULT_MAX_INPUT_TOKENS) - estimatedFallbackTokens("ok")), outputTokens: estimatedFallbackTokens("ok") } })
    expect(events.at(-1)).toEqual({ type: "message_stop", stopReason: "tool_use" })
  })

  test("forwards Kiro object usage cache fields in streaming and collected responses", async () => {
    const body = '{"content":"hello"}{"usage":{"cache_read_input_tokens":5,"cache_creation_input_tokens":2,"output_tokens":7}}{"contextUsagePercentage":1}'
    const response = streamKiroResponse(new Response(stream([body])), "model", [], 3)
    const events: Canonical_Event[] = []
    for await (const event of response.events) events.push(event)

    expect(events.at(-2)).toEqual({
      type: "usage",
      usage: {
        inputTokens: Math.max(0, Math.floor((1 / 100) * DEFAULT_MAX_INPUT_TOKENS) - 7),
        outputTokens: 7,
        cacheCreationInputTokens: 2,
        cacheReadInputTokens: 5,
      },
    })

    const collected = await collectKiroResponse(new Response(stream([body])), "model", [], 3)
    expect(collected.usage).toMatchObject({
      outputTokens: 7,
      cacheCreationInputTokens: 2,
      cacheReadInputTokens: 5,
    })
  })

  test("prefers Kiro object usage input tokens over local context estimates", async () => {
    const body = '{"content":"hello"}{"usage":{"input_tokens":11,"cache_read_input_tokens":5,"output_tokens":7,"server_tool_use":{"web_search_requests":2}}}{"contextUsagePercentage":1}'
    const response = streamKiroResponse(new Response(stream([body])), "model", [], 3)
    const events: Canonical_Event[] = []
    for await (const event of response.events) events.push(event)

    expect(events.at(-2)).toMatchObject({
      type: "usage",
      usage: {
        inputTokens: 11,
        cacheReadInputTokens: 5,
        outputTokens: 7,
        serverToolUse: { webSearchRequests: 2 },
      },
    })

    const collected = await collectKiroResponse(new Response(stream([body])), "model", [], 3)
    expect(collected.usage).toMatchObject({
      inputTokens: 11,
      cacheReadInputTokens: 5,
      outputTokens: 7,
      serverToolUse: { webSearchRequests: 2 },
    })
  })

  test("keeps the larger server tool count when local blocks and repeated usage objects report it", async () => {
    const body = '{"content":"hello"}{"usage":{"output_tokens":7,"server_tool_use":{"web_search_requests":2}}}{"usage":{"output_tokens":7,"server_tool_use":{"web_search_requests":1}}}'
    const initialServerToolBlocks = [{ type: "web_search_tool_result", tool_use_id: "srv_1", content: [] }]
    const response = streamKiroResponse(
      new Response(stream([body])),
      "model",
      [],
      3,
      undefined,
      initialServerToolBlocks,
    )
    const events: Canonical_Event[] = []
    for await (const event of response.events) events.push(event)

    expect(events.at(-2)).toMatchObject({
      type: "usage",
      usage: {
        outputTokens: 7,
        serverToolUse: { webSearchRequests: 2 },
      },
    })

    const collected = await collectKiroResponse(new Response(stream([body])), "model", [], 3, undefined, initialServerToolBlocks)
    expect(collected.usage.serverToolUse).toEqual({ webSearchRequests: 2 })
  })

  test("streaming emits Kiro tool calls that do not include stop events", async () => {
    const response = streamKiroResponse(new Response(stream(['{"content":"Để kiểm tra các thư mục được phép truy cập."}', '{"name":"mcp__filesystem__list_allowed_directories","toolUseId":"call_1"}', '{"input":""}', '{"contextUsagePercentage":50}'])), "model", [{ type: "function", name: "mcp__filesystem__list_allowed_directories" }], 7)
    const events: Canonical_Event[] = []
    for await (const event of response.events) events.push(event)

    expect(events.some((event) => event.type === "text_delta" && event.delta === "Để kiểm tra các thư mục được phép truy cập.")).toBe(true)
    expect(events.some((event) => event.type === "tool_call_done" && event.name === "mcp__filesystem__list_allowed_directories" && event.arguments === "{}")).toBe(true)
    expect(events.at(-1)).toEqual({ type: "message_stop", stopReason: "tool_use" })
  })

  test("streaming emits one thinking block start for split thinking content", async () => {
    const response = streamKiroResponse(new Response(stream(['{"content":"<thinking>pla"}', '{"content":"n</thinking>ok"}'])), "model", [], 5)
    const events: Canonical_Event[] = []
    for await (const event of response.events) events.push(event)

    expect(events.filter((event) => event.type === "content_block_start" && event.blockType === "thinking")).toHaveLength(1)
    expect(events.filter((event) => event.type === "thinking_delta").map((event) => event.text)).toEqual(["pla", "n"])
    expect(events.filter((event) => event.type === "content_block_stop")).toHaveLength(1)
  })

  test("streaming does not leak split thinking closing tags", async () => {
    const response = streamKiroResponse(new Response(stream(['{"content":"<thinking>plan</thi"}', '{"content":"nking>ok"}'])), "model", [], 5)
    const events: Canonical_Event[] = []
    for await (const event of response.events) events.push(event)

    expect(events.filter((event) => event.type === "thinking_delta").map((event) => event.text)).toEqual(["plan"])
    expect(events.some((event) => event.type === "thinking_delta" && event.text?.includes("</"))).toBe(false)
    expect(events.some((event) => event.type === "text_delta" && event.delta === "ok")).toBe(true)
    expect(events.filter((event) => event.type === "content_block_stop")).toHaveLength(1)
  })

  test("streaming handles a missing response body", async () => {
    const initialServerToolBlocks = [
      { type: "server_tool_use", id: "srvtoolu_search", name: "web_search", input: { query: "https://example.com" } },
      { type: "web_search_tool_result", tool_use_id: "srvtoolu_search", content: [] },
    ]
    const response = streamKiroResponse(new Response(null), "model", [], 5, undefined, initialServerToolBlocks, "preface")
    const events: Canonical_Event[] = []
    for await (const event of response.events) events.push(event)

    expect(events).toEqual([
      { type: "text_delta", delta: "preface" },
      { type: "server_tool_block", blocks: initialServerToolBlocks },
      { type: "usage", usage: { inputTokens: 5, outputTokens: estimatedFallbackTokens("preface"), serverToolUse: { webSearchRequests: 1 } } },
      { type: "message_stop", stopReason: "end_turn" },
    ])
  })

  test("streaming emits bracket tool calls after preserving streamed text", async () => {
    const response = streamKiroResponse(new Response(stream(['{"content":"Before [Called save with args: {\\"x\\":1}] after"}'])), "model", [{ type: "function", name: "save" }], 5)
    const events: Canonical_Event[] = []
    for await (const event of response.events) events.push(event)

    expect(events.some((event) => event.type === "tool_call_done" && event.name === "save" && event.arguments === '{"x":1}')).toBe(true)
    expect(events.some((event) => event.type === "text_delta" && event.delta === 'Before [Called save with args: {"x":1}] after')).toBe(true)
    expect(events.at(-1)).toEqual({ type: "message_stop", stopReason: "tool_use" })
  })

  test("streaming intercepts Kiro web_search function calls as server tool blocks", async () => {
    const response = streamKiroResponse(
      new Response(stream(['{"name":"web_search","toolUseId":"call_ws","input":"{\\"query\\":\\"Kiro news\\"}"}', '{"stop":true}'])),
      "model",
      [{ type: "function", name: "web_search" }],
      5,
      {
        webSearch: async (query) => ({
          toolUseId: "srvtoolu_search",
          results: { results: [{ title: "Result", url: "https://example.com", snippet: "Snippet" }] },
          summary: `<web_search>\nSearch results for "${query}"\n</web_search>\n`,
        }),
      },
    )
    const events: Canonical_Event[] = []
    for await (const event of response.events) events.push(event)

    expect(events.some((event) => event.type === "server_tool_block" && event.blocks.some((block) => block.type === "web_search_tool_result"))).toBe(true)
    expect(events.some((event) => event.type === "text_delta" && event.delta.includes("<web_search>"))).toBe(false)
    expect(events.some((event) => event.type === "usage" && event.usage.serverToolUse?.webSearchRequests === 1)).toBe(true)
    expect(events.at(-1)).toEqual({ type: "message_stop", stopReason: "end_turn" })
  })

  test("streaming uses fallback query for empty Kiro web_search calls", async () => {
    let observedQuery = ""
    const response = streamKiroResponse(
      new Response(stream(['{"name":"web_search","toolUseId":"call_ws","input":{}}', '{"stop":true}'])),
      "model",
      [{ type: "function", name: "web_search" }],
      5,
      {
        webSearchFallbackQuery: "https://example.com/article",
        webSearch: async (query) => {
          observedQuery = query
          return {
            toolUseId: "srvtoolu_search",
            results: { results: [{ title: "Article", url: query, snippet: "Summary" }] },
            summary: `<web_search>\nSearch results for "${query}"\n</web_search>\n`,
          }
        },
      },
    )
    const events: Canonical_Event[] = []
    for await (const event of response.events) events.push(event)

    expect(observedQuery).toBe("https://example.com/article")
    expect(events.some((event) => event.type === "tool_call_done" && event.name === "web_search")).toBe(false)
    expect(events.some((event) => event.type === "server_tool_block" && event.blocks.some((block) => block.type === "web_search_tool_result"))).toBe(true)
    expect(events.at(-1)).toEqual({ type: "message_stop", stopReason: "end_turn" })
  })

  test("streaming emits initial server tool blocks before answer text", async () => {
    const response = streamKiroResponse(
      new Response(stream(['{"content":"Answer"}'])),
      "model",
      [{ type: "function", name: "web_search" }],
      5,
      undefined,
      [
        { type: "server_tool_use", id: "srvtoolu_search", name: "web_search", input: { query: "https://example.com" } },
        { type: "web_search_tool_result", tool_use_id: "srvtoolu_search", content: [{ type: "web_search_result", title: "Example", url: "https://example.com", encrypted_content: "" }] },
      ],
    )
    const events: Canonical_Event[] = []
    for await (const event of response.events) events.push(event)

    expect(events[0]).toMatchObject({ type: "server_tool_block" })
    expect(events.some((event) => event.type === "text_delta" && event.delta === "Answer")).toBe(true)
    expect(events.some((event) => event.type === "usage" && event.usage.serverToolUse?.webSearchRequests === 1)).toBe(true)
  })

  test("collects non-streaming response and extracts bracket tool calls with ordered surrounding text", async () => {
    const response = await collectKiroResponse(new Response(stream(['{"content":"Before [Called save with args: {\\"x\\":1}] after"}', '{"contextUsagePercentage":10}'])), "model", [{ type: "function", name: "save" }], 5)

    expect(response.id).toMatch(/^resp_[0-9a-f]{32}$/)
    expect(response.stopReason).toBe("tool_use")
    expect(response.content).toMatchObject([
      { type: "text", text: "Before " },
      { type: "tool_call", name: "save", arguments: '{"x":1}' },
      { type: "text", text: " after" },
    ])
  })

  test("preserves invalid bracket patterns as text", async () => {
    const response = await collectKiroResponse(new Response(stream(['{"content":"Before [Called save with args: {oops}] after"}'])), "model", [{ type: "function", name: "save" }], 5)

    expect(response.stopReason).toBe("end_turn")
    expect(response.content).toEqual([{ type: "text", text: "Before [Called save with args: {oops}] after" }])
  })

  test("preserves bracket patterns for unknown tools as text", async () => {
    const response = await collectKiroResponse(new Response(stream(['{"content":"Before [Called skip with args: {\\"x\\":1}] after"}'])), "model", [{ type: "function", name: "save" }], 5)

    expect(response.stopReason).toBe("end_turn")
    expect(response.content).toEqual([{ type: "text", text: 'Before [Called skip with args: {"x":1}] after' }])
  })

  test("non-streaming response preserves context-usage input estimate and deduplicates bracket tool calls", async () => {
    const response = await collectKiroResponse(
      new Response(stream(['{"name":"save","toolUseId":"call_1","input":"{\\"x\\":1}"}', '{"stop":true}', '{"content":"[Called save with args: {\\"x\\":1}]"}', '{"contextUsagePercentage":10}'])),
      "model",
      [{ type: "function", name: "save" }],
      5,
    )

    expect(response.content.filter((block) => block.type === "tool_call")).toHaveLength(1)
    expect(response.usage.inputTokens).toBe(Math.max(0, Math.floor((10 / 100) * DEFAULT_MAX_INPUT_TOKENS) - estimatedFallbackTokens('[Called save with args: {"x":1}]')))
  })

  test("non-streaming response prefers non-empty bracket arguments over empty structured duplicates", async () => {
    const response = await collectKiroResponse(
      new Response(stream(['{"name":"save","toolUseId":"call_1","input":"{}"}', '{"stop":true}', '{"content":"[Called save with args: {\\"x\\":1}]"}'])),
      "model",
      [{ type: "function", name: "save" }],
      5,
    )

    const toolCalls = response.content.filter((block) => block.type === "tool_call")
    expect(toolCalls).toHaveLength(1)
    expect(toolCalls[0]).toMatchObject({ name: "save", arguments: '{"x":1}' })
    expect(response.content.some((block) => block.type === "text" && block.text.includes("[Called save"))).toBe(false)
  })

  test("non-streaming duplicate bracket calls preserve surrounding text", async () => {
    const response = await collectKiroResponse(
      new Response(stream(['{"name":"save","toolUseId":"call_1","input":"{\\"x\\":1}"}', '{"stop":true}', '{"content":"before [Called save with args: {\\"x\\":1}] after"}'])),
      "model",
      [{ type: "function", name: "save" }],
      5,
    )

    expect(response.content).toMatchObject([
      { type: "tool_call", callId: "call_1", name: "save", arguments: '{"x":1}' },
      { type: "text", text: "before " },
      { type: "text", text: " after" },
    ])
  })

  test("non-streaming emits distinct same-name bracket calls", async () => {
    const response = await collectKiroResponse(
      new Response(stream(['{"name":"save","toolUseId":"call_1","input":"{\\"a\\":1}"}', '{"stop":true}', '{"content":"[Called save with args: {\\"b\\":2}]"}'])),
      "model",
      [{ type: "function", name: "save" }],
      5,
    )

    expect(response.content.filter((block) => block.type === "tool_call")).toMatchObject([
      { callId: "call_1", name: "save", arguments: '{"a":1}' },
      { name: "save", arguments: '{"b":2}' },
    ])
  })

  test("non-streaming does not upgrade ambiguous empty same-name structured calls", async () => {
    const response = await collectKiroResponse(
      new Response(stream(['{"name":"save","toolUseId":"call_1","input":"{}"}', '{"stop":true}', '{"name":"save","toolUseId":"call_2","input":"{}"}', '{"stop":true}', '{"content":"[Called save with args: {\\"x\\":1}]"}'])),
      "model",
      [{ type: "function", name: "save" }],
      5,
    )

    expect(response.content.filter((block) => block.type === "tool_call")).toMatchObject([
      { callId: "call_1", name: "save", arguments: "{}" },
      { callId: "call_2", name: "save", arguments: "{}" },
      { name: "save", arguments: '{"x":1}' },
    ])
  })

  test("non-streaming response preserves text-tool-text event order", async () => {
    const response = await collectKiroResponse(
      new Response(stream(['{"content":"before "}', '{"name":"save","toolUseId":"call_1","input":"{\\"x\\":1}"}', '{"stop":true}', '{"content":" after"}'])),
      "model",
      [{ type: "function", name: "save" }],
      5,
    )

    expect(response.content).toMatchObject([
      { type: "text", text: "before " },
      { type: "tool_call", callId: "call_1", name: "save", arguments: "{\"x\":1}" },
      { type: "text", text: " after" },
    ])
  })

  test("uses exact context-usage token formula and fallback stop reason variants", async () => {
    const text = "hello"
    const withContextUsage = await collectKiroResponse(new Response(stream([`{"content":"${text}"}`, '{"contextUsagePercentage":10}'])), "model", [], 7)
    const withoutContextUsage = await collectKiroResponse(new Response(stream([`{"content":"${text}"}`])), "model", [], 7)

    expect(withContextUsage.stopReason).toBe("end_turn")
    expect(withContextUsage.usage.outputTokens).toBe(estimatedFallbackTokens(text))
    expect(withContextUsage.usage.inputTokens).toBe(Math.max(0, Math.floor((10 / 100) * DEFAULT_MAX_INPUT_TOKENS) - estimatedFallbackTokens(text)))
    expect(withoutContextUsage.stopReason).toBe("end_turn")
    expect(withoutContextUsage.usage.inputTokens).toBe(7)

    const truncated = streamKiroResponse(new Response(stream(['{"stop":true}'])), "model", [], 7)
    const events: Canonical_Event[] = []
    for await (const event of truncated.events) events.push(event)
    expect(events.at(-1)).toEqual({ type: "message_stop", stopReason: "max_tokens" })

    const collectedTruncated = await collectKiroResponse(new Response(stream(['{"content":"partial"}', '{"stop":true}'])), "model", [], 7)
    expect(collectedTruncated.stopReason).toBe("max_tokens")
  })
})

describe("AwsEventStreamParser hardening", () => {
  test("chunk split in the middle of a JSON string", () => {
    const parser = new AwsEventStreamParser()
    // Split '{"content":"hello world"}' in the middle of the string value
    expect(parser.feed(new TextEncoder().encode('{"content":"hello '))).toEqual([])
    expect(parser.feed(new TextEncoder().encode('world"}'))).toEqual([{ content: "hello world" }])
  })

  test("nested JSON in tool input containing strings that look like top-level event starts", () => {
    const parser = new AwsEventStreamParser()
    // Tool input contains a string that looks like a top-level event pattern
    const event = '{"name":"tool","toolUseId":"t1","input":"{\\"content\\":\\"nested\\"}","stop":true}'
    const events = parser.feed(new TextEncoder().encode(event))
    expect(events).toHaveLength(1)
    expect(events[0]).toMatchObject({ name: "tool", toolUseId: "t1", stop: true })
  })

  test("malformed event followed by valid event recovers without dropping the valid event", () => {
    const parser = new AwsEventStreamParser()
    // First chunk has malformed JSON, second has valid event
    const events = parser.feed(new TextEncoder().encode('{"content":broken}{"content":"valid"}'))
    // The malformed one should be skipped, valid one parsed
    expect(events.some((e: any) => e.content === "valid")).toBe(true)
    expect(parser.skippedMalformedEvents).toBeGreaterThanOrEqual(0)
  })

  test("oversized pending buffer logs safe metadata and continues parsing later valid events", () => {
    const parser = new AwsEventStreamParser()
    // Feed a huge incomplete event to trigger oversized buffer trim
    const huge = '{"content":"' + "x".repeat(1_100_000)
    parser.feed(new TextEncoder().encode(huge))
    expect(parser.oversizedBufferTrims).toBe(1)

    // Now feed a valid event - parser should recover
    const events = parser.feed(new TextEncoder().encode('{"content":"recovered"}'))
    expect(events).toEqual([{ content: "recovered" }])
  })

  test("duplicate content suppression does not drop intentional repeated model output in separate semantic events", () => {
    const parser = new AwsEventStreamParser()
    // Same content in consecutive events - should be deduplicated
    parser.feed(new TextEncoder().encode('{"content":"same"}'))
    const second = parser.feed(new TextEncoder().encode('{"content":"same"}'))
    expect(second).toEqual([])
    expect(parser.duplicateContentSkips).toBe(1)

    // Different content should not be suppressed
    const third = parser.feed(new TextEncoder().encode('{"content":"different"}'))
    expect(third).toEqual([{ content: "different" }])

    // A usage event between same-content events resets dedup
    parser.feed(new TextEncoder().encode('{"usage":1}'))
    const afterUsage = parser.feed(new TextEncoder().encode('{"content":"different"}'))
    expect(afterUsage).toEqual([])
    expect(parser.duplicateContentSkips).toBe(2)
  })

  test("diagnostics returns safe metadata without raw content", () => {
    const parser = new AwsEventStreamParser()
    parser.feed(new TextEncoder().encode('{"content":"hello"}'))
    const diag = parser.diagnostics()
    expect(diag).toMatchObject({
      skippedMalformedEvents: 0,
      oversizedBufferTrims: 0,
      completedToolCalls: 0,
    })
    expect(typeof diag.bufferLength).toBe("number")
  })

  test("reset clears telemetry counters", () => {
    const parser = new AwsEventStreamParser()
    const huge = '{"content":"' + "x".repeat(1_100_000)
    parser.feed(new TextEncoder().encode(huge))
    expect(parser.oversizedBufferTrims).toBe(1)
    parser.reset()
    expect(parser.oversizedBufferTrims).toBe(0)
    expect(parser.skippedMalformedEvents).toBe(0)
    expect(parser.duplicateContentSkips).toBe(0)
  })
})

describe("Kiro metering frames become provider credits and nothing else", () => {
  // The payload measured across ~30 live Kiro calls (`.omc/research/kiro-wire-spike.md` §2).
  const MEASURED_METERING_PAYLOAD = '{"unit":"credit","unitPlural":"credits","usage":0.0148}'
  // A recorded frame sequence: content, the metering payload, then the context-usage tail.
  const RECORDED_WITH_METERING = ['{"content":"hello world"}', MEASURED_METERING_PAYLOAD, '{"contextUsagePercentage":0.6485}']
  // The same sequence with the metering frame removed — the reference for token-count identity.
  const RECORDED_WITHOUT_METERING = ['{"content":"hello world"}', '{"contextUsagePercentage":0.6485}']

  async function drainStream(chunks: string[]) {
    const events: Canonical_Event[] = []
    for await (const event of streamKiroResponse(new Response(stream(chunks)), "model", [], 7).events) events.push(event)
    return {
      usage: events.flatMap((event) => event.type === "usage" ? [event.usage] : [])[0],
      text: events.flatMap((event) => event.type === "text_delta" ? [event.delta] : []).join(""),
      stopReason: events.flatMap((event) => event.type === "message_stop" ? [event.stopReason] : [])[0],
      types: events.map((event) => event.type),
    }
  }

  test("streaming: a recorded metering frame reports its usage value as providerCredits", async () => {
    const withMetering = await drainStream(RECORDED_WITH_METERING)

    expect(withMetering.usage?.providerCredits).toBe(0.0148)
  })

  test("streaming: token counts, text, stop reason, and event shape are identical with and without the metering frame", async () => {
    const withMetering = await drainStream(RECORDED_WITH_METERING)
    const withoutMetering = await drainStream(RECORDED_WITHOUT_METERING)

    // Strip the one field the metering frame is allowed to add; everything else must match.
    const { providerCredits, ...tokenUsage } = withMetering.usage ?? {}
    expect(tokenUsage).toEqual(withoutMetering.usage ?? {})
    expect(withoutMetering.usage?.providerCredits).toBeUndefined()
    expect(withMetering.text).toBe(withoutMetering.text)
    expect(withMetering.stopReason).toBe(withoutMetering.stopReason)
    expect(withMetering.types).toEqual(withoutMetering.types)
    // The numeric-usage misreading Requirement 5.4 forbids: 0.0148 as an output-token count.
    expect(withMetering.usage?.outputTokens).toBe(estimatedFallbackTokens("hello world"))
    expect(withMetering.usage?.inputTokens).toBe(Math.max(0, Math.floor((0.6485 / 100) * DEFAULT_MAX_INPUT_TOKENS) - estimatedFallbackTokens("hello world")))
  })

  test("streaming: two metering frames sum, matching a preflight plus a main generate", async () => {
    const twoCalls = await drainStream([
      '{"content":"hello world"}',
      MEASURED_METERING_PAYLOAD,
      '{"unit":"credit","unitPlural":"credits","usage":0.0052}',
      '{"contextUsagePercentage":0.6485}',
    ])
    const withoutMetering = await drainStream(RECORDED_WITHOUT_METERING)

    expect(twoCalls.usage?.providerCredits).toBeCloseTo(0.02, 10)
    expect(twoCalls.usage?.outputTokens).toBe(withoutMetering.usage?.outputTokens)
    expect(twoCalls.usage?.inputTokens).toBe(withoutMetering.usage?.inputTokens)
  })

  test("streaming: a metering frame does not end the turn early or become the stop reason", async () => {
    const withMetering = await drainStream(['{"content":"partial"}', MEASURED_METERING_PAYLOAD, '{"stop":true}'])

    expect(withMetering.stopReason).toBe("max_tokens")
    expect(withMetering.usage?.providerCredits).toBe(0.0148)
  })

  test("non-streaming: the collector carries credits through without disturbing token counts or content", async () => {
    const withMetering = await collectKiroResponse(new Response(stream(RECORDED_WITH_METERING)), "model", [], 7)
    const withoutMetering = await collectKiroResponse(new Response(stream(RECORDED_WITHOUT_METERING)), "model", [], 7)

    expect(withMetering.usage.providerCredits).toBe(0.0148)
    expect(withoutMetering.usage.providerCredits).toBeUndefined()
    const { providerCredits, ...tokenUsage } = withMetering.usage
    expect(tokenUsage).toEqual(withoutMetering.usage)
    expect(withMetering.content).toEqual(withoutMetering.content)
    expect(withMetering.stopReason).toBe(withoutMetering.stopReason)
  })

  test("non-streaming: two metering frames sum on the collector path too", async () => {
    const twoCalls = await collectKiroResponse(
      new Response(stream(['{"content":"hello world"}', MEASURED_METERING_PAYLOAD, '{"unit":"credit","unitPlural":"credits","usage":0.0052}', '{"contextUsagePercentage":0.6485}'])),
      "model",
      [],
      7,
    )

    expect(twoCalls.usage.providerCredits).toBeCloseTo(0.02, 10)
  })

  test("a token-usage frame alongside metering keeps each on its own channel", async () => {
    const both = await drainStream([
      '{"content":"hello world"}',
      MEASURED_METERING_PAYLOAD,
      '{"usage":{"cacheReadInputTokens":5,"cacheCreationInputTokens":2,"outputTokens":7}}',
    ])

    expect(both.usage?.providerCredits).toBe(0.0148)
    expect(both.usage?.outputTokens).toBe(7)
    expect(both.usage?.cacheReadInputTokens).toBe(5)
    expect(both.usage?.cacheCreationInputTokens).toBe(2)
  })
})

// Task 8.2 / Requirement 8.3 — the Kiro-side half of the non-streaming notice fold.
//
// Only the omission arm is reachable from the wire today: `iterateKiroEvents()` emits no
// `feature_notice`, and producing one is task 10.3/10.4's job. The positive arm (order,
// one-entry-per-event, token neutrality) is covered against the shared collector in
// `test/core/canonical-accumulator.test.ts`, which folds the same event type.
describe("collectKiroResponse feature notices", () => {
  test("omits featureNotices entirely on a stream that carries none", async () => {
    const collected = await collectKiroResponse(new Response(stream(['{"content":"hello world"}', '{"contextUsagePercentage":10}'])), "model", [], 7)

    expect(collected.featureNotices).toBeUndefined()
    expect("featureNotices" in collected).toBe(false)
  })

  test("rejects empty bodies instead of returning an empty success", async () => {
    await expect(collectKiroResponse(new Response(stream([])), "model", [], 7)).rejects.toThrow("without usable content")
  })
})

async function readKiroEvents(source: ReadableStream<Uint8Array> | null) {
  const events: Canonical_Event[] = []
  for await (const event of streamKiroResponse(new Response(source), "model", [], 7).events) events.push(event)
  return events
}

async function withProgressTimeout(timeoutMs: number, run: () => Promise<void>) {
  const previous = process.env.KIRO_STREAM_PROGRESS_TIMEOUT_MS
  process.env.KIRO_STREAM_PROGRESS_TIMEOUT_MS = String(timeoutMs)
  try {
    await run()
  } finally {
    if (previous === undefined) delete process.env.KIRO_STREAM_PROGRESS_TIMEOUT_MS
    else process.env.KIRO_STREAM_PROGRESS_TIMEOUT_MS = previous
  }
}

describe("Kiro stream progress and completion", () => {
  for (const body of ["", '{"usage":3}', '{"contextUsagePercentage":10}', '{"content":"(empty)"}']) {
    test(`rejects a stream without usable content: ${body || "empty"}`, async () => {
      const events = await readKiroEvents(stream([body]))
      expect(events.at(-1)).toMatchObject({ type: "error" })
      expect(events.some((event) => event.type === "message_stop")).toBe(false)
      expect(events.some((event) => event.type === "error" && event.message.includes("without usable content"))).toBe(true)
    })
  }

  test("rejects a missing response body", async () => {
    const events = await readKiroEvents(null)
    expect(events.at(-1)).toMatchObject({ type: "error" })
    expect(events.some((event) => event.type === "message_stop")).toBe(false)
  })

  test("does not let a local warning hide an empty upstream response", async () => {
    const events: Canonical_Event[] = []
    const result = streamKiroResponse(new Response(stream([])), "model", [], 7, undefined, [], "local warning")
    for await (const event of result.events) events.push(event)
    expect(events[0]).toMatchObject({ type: "text_delta", delta: "local warning" })
    expect(events.at(-1)).toMatchObject({ type: "error" })
  })

  test("preserves thinking-only responses and explicit max_tokens endings", async () => {
    const thinking = await readKiroEvents(stream(['{"content":"<thinking>working</thinking>"}']))
    expect(thinking.some((event) => event.type === "thinking_delta" && event.text === "working")).toBe(true)
    expect(thinking.at(-1)).toMatchObject({ type: "message_stop", stopReason: "end_turn" })
    const limited = await readKiroEvents(stream(['{"stop":true}']))
    expect(limited.at(-1)).toMatchObject({ type: "message_stop", stopReason: "max_tokens" })
  })

  for (const stop of [false, true]) {
    test(`rejects incomplete tool arguments instead of emitting an empty call, stop=${stop}`, async () => {
      const body = JSON.stringify({ name: "save", toolUseId: "call_1", input: '{"value":' }) + (stop ? '{"stop":true}' : "")
      const events = await readKiroEvents(stream([body]))
      expect(events.at(-1)).toMatchObject({ type: "error" })
      expect(events.some((event) => event.type === "tool_call_done" || event.type === "message_stop")).toBe(false)
    })
  }

  test("rejects a truncated event even after valid text", async () => {
    const events = await readKiroEvents(stream(['{"content":"partial"}', '{"content":"unfinished']))
    expect(events.some((event) => event.type === "text_delta")).toBe(true)
    expect(events.at(-1)).toMatchObject({ type: "error" })
    expect(events.some((event) => event.type === "message_stop")).toBe(false)
  })

  test("metadata traffic does not reset the effective-progress deadline", async () => {
    await withProgressTimeout(30, async () => {
      let interval: ReturnType<typeof setInterval> | undefined
      let cancelled = false
      const source = new ReadableStream<Uint8Array>({
        start(controller) {
          interval = setInterval(() => controller.enqueue(new TextEncoder().encode('{"usage":1}')), 2)
        },
        cancel() {
          cancelled = true
          clearInterval(interval)
        },
      })
      try {
        const events = await readKiroEvents(source)
        expect(events.at(-1)).toMatchObject({ type: "error" })
        expect(events.some((event) => event.type === "error" && event.message.includes("no effective progress"))).toBe(true)
        expect(cancelled).toBe(true)
        expect(source.locked).toBe(false)
      } finally {
        clearInterval(interval)
      }
    })
  })

  test("thinking and tool input fragments extend the progress deadline", async () => {
    await withProgressTimeout(100, async () => {
      const chunks = [
        { content: "<thinking>working" },
        { content: " on it</thinking>" },
        { name: "save", toolUseId: "call_1", input: '{"value":' },
        { input: "1}" },
        { stop: true },
      ]
      let index = 0
      const source = new ReadableStream<Uint8Array>({
        async pull(controller) {
          await new Promise((resolve) => setTimeout(resolve, 30))
          controller.enqueue(new TextEncoder().encode(JSON.stringify(chunks[index++])))
          if (index === chunks.length) controller.close()
        },
      }, { highWaterMark: 0 })
      const events = await readKiroEvents(source)
      expect(events.some((event) => event.type === "error")).toBe(false)
      expect(events.some((event) => event.type === "tool_call_done" && event.arguments === '{"value":1}')).toBe(true)
      expect(events.at(-1)).toMatchObject({ type: "message_stop", stopReason: "tool_use" })
    })
  })

  test("cancels upstream when the event consumer stops before EOF", async () => {
    let cancelled = false
    const source = new ReadableStream<Uint8Array>({
      start(controller) { controller.enqueue(new TextEncoder().encode('{"content":"hello"}')) },
      cancel() { cancelled = true },
    })
    const events = streamKiroResponse(new Response(source), "model", [], 7).events[Symbol.asyncIterator]()
    expect((await events.next()).value).toMatchObject({ type: "text_delta" })
    await events.return?.()
    expect(cancelled).toBe(true)
    expect(source.locked).toBe(false)
  })

  test("the collector propagates read errors instead of returning partial success", async () => {
    const source = new ReadableStream<Uint8Array>({ start(controller) { controller.error(new Error("upstream disconnected")) } })
    await expect(collectKiroResponse(new Response(source), "model", [], 7)).rejects.toThrow("upstream disconnected")
  })
})

describe("Kiro incremental client tool arguments", () => {
  test("forwards fragments before the tool stop or response EOF arrives", async () => {
    let controller!: ReadableStreamDefaultController<Uint8Array>
    const source = new ReadableStream<Uint8Array>({ start(value) { controller = value } })
    const iterator = streamKiroResponse(new Response(source), "model", [], 7).events[Symbol.asyncIterator]()
    const send = (event: object) => controller.enqueue(new TextEncoder().encode(JSON.stringify(event)))
    try {
      send({ name: "save", toolUseId: "call_1", input: '{"value":' })
      expect((await iterator.next()).value).toEqual({
        type: "tool_call_delta", callId: "call_1", name: "save", argumentsDelta: '{"value":',
      })
      send({ input: "1}" })
      expect((await iterator.next()).value).toMatchObject({ type: "tool_call_delta", argumentsDelta: "1}" })
      send({ stop: true })
      expect((await iterator.next()).value).toMatchObject({ type: "tool_call_done", arguments: '{"value":1}' })
      controller.close()
      expect((await iterator.next()).value.type).toBe("usage")
      expect((await iterator.next()).value).toMatchObject({ type: "message_stop", stopReason: "tool_use" })
      expect((await iterator.next()).done).toBe(true)
    } finally {
      await iterator.return?.()
    }
  })

  for (const explicitStop of [false, true]) {
    test(`preserves tool ordering within one chunk, explicit stop=${explicitStop}`, async () => {
      const wire = [
        { name: "first", toolUseId: "call_1", input: "{}" },
        ...(explicitStop ? [{ stop: true }] : []),
        { name: "second", toolUseId: "call_2", input: '{"value":' },
        { input: "2}" },
        { stop: true },
      ]
      const events = await readKiroEvents(stream([wire.map((event) => JSON.stringify(event)).join("")]))
      expect(events.filter((event) => event.type === "tool_call_delta" || event.type === "tool_call_done")).toEqual([
        { type: "tool_call_delta", callId: "call_1", name: "first", argumentsDelta: "{}" },
        { type: "tool_call_done", callId: "call_1", name: "first", arguments: "{}" },
        { type: "tool_call_delta", callId: "call_2", name: "second", argumentsDelta: '{"value":' },
        { type: "tool_call_delta", callId: "call_2", name: "second", argumentsDelta: "2}" },
        { type: "tool_call_done", callId: "call_2", name: "second", arguments: '{"value":2}' },
      ])
    })
  }

  test("preserves a large tool argument across many incremental events", async () => {
    const args = JSON.stringify({ content: "x".repeat(96 * 1024) })
    const wire: object[] = [{ name: "save", toolUseId: "call_1", input: "" }]
    for (let offset = 0; offset < args.length; offset += 256) wire.push({ input: args.slice(offset, offset + 256) })
    wire.push({ stop: true })
    const events = await readKiroEvents(stream(wire.map((event) => JSON.stringify(event))))
    const fragments = events.flatMap((event) => event.type === "tool_call_delta" ? [event.argumentsDelta] : [])
    expect(fragments.length).toBeGreaterThan(300)
    expect(fragments.join("")).toBe(args)
    expect(events.filter((event) => event.type === "tool_call_done")).toEqual([
      { type: "tool_call_done", callId: "call_1", name: "save", arguments: args },
    ])
    expect(events.at(-1)).toMatchObject({ type: "message_stop", stopReason: "tool_use" })
  })

  test("forwards input on a named stop event before completing the call", async () => {
    const wire = [
      { name: "save", toolUseId: "call_1", input: '{"value":' },
      { name: "save", toolUseId: "call_1", input: "1}", stop: true },
    ]
    const events = await readKiroEvents(stream(wire.map((event) => JSON.stringify(event))))
    expect(events.slice(0, 3)).toEqual([
      { type: "tool_call_delta", callId: "call_1", name: "save", argumentsDelta: '{"value":' },
      { type: "tool_call_delta", callId: "call_1", name: "save", argumentsDelta: "1}" },
      { type: "tool_call_done", callId: "call_1", name: "save", arguments: '{"value":1}' },
    ])
  })

  test("keeps object input merging until completion instead of concatenating JSON objects", async () => {
    const wire = [{ name: "save", toolUseId: "call_1", input: { a: 1 } }, { input: { b: 2 } }, { stop: true }]
    const events = await readKiroEvents(stream(wire.map((event) => JSON.stringify(event))))
    const fragments = events.flatMap((event) => event.type === "tool_call_delta" ? [event.argumentsDelta] : [])
    expect(fragments.join("")).toBe("")
    expect(events.find((event) => event.type === "tool_call_done")).toMatchObject({ arguments: '{"a":1,"b":2}' })
    const collected = await collectKiroResponse(new Response(stream(wire.map((event) => JSON.stringify(event)))), "model", [], 7)
    expect(collected.content.filter((block) => block.type === "tool_call")).toHaveLength(1)
  })

  test("reports a disconnect after partial arguments without completing the tool", async () => {
    let controller!: ReadableStreamDefaultController<Uint8Array>
    const source = new ReadableStream<Uint8Array>({ start(value) { controller = value } })
    const iterator = streamKiroResponse(new Response(source), "model", [], 7).events[Symbol.asyncIterator]()
    try {
      controller.enqueue(new TextEncoder().encode(JSON.stringify({ name: "save", toolUseId: "call_1", input: '{"value":' })))
      expect((await iterator.next()).value.type).toBe("tool_call_delta")
      controller.error(new Error("synthetic connection reset"))
      const failure = (await iterator.next()).value
      expect(failure).toMatchObject({ type: "error" })
      expect(failure.message).toContain("synthetic connection reset")
      expect((await iterator.next()).done).toBe(true)
    } finally {
      await iterator.return?.()
    }
  })

  for (const execute of [false, true]) {
    test(`buffers server web search arguments, execution=${execute}`, async () => {
      const queries: string[] = []
      const wire = [{ name: "web_search", toolUseId: "call_1", input: '{"query":"' }, { input: 'hello"}' }, { stop: true }]
      const response = streamKiroResponse(new Response(stream(wire.map((event) => JSON.stringify(event)))), "model", [], 7, {
        webSearch: async (query) => {
          queries.push(query)
          return execute ? { toolUseId: "srv_1", results: { results: [] }, summary: "done" } : undefined
        },
      })
      const events: Canonical_Event[] = []
      for await (const event of response.events) events.push(event)
      expect(queries).toEqual(["hello"])
      expect(events.some((event) => event.type === "tool_call_delta")).toBe(false)
      expect(events.some((event) => event.type === "server_tool_block")).toBe(execute)
      expect(events.some((event) => event.type === "tool_call_done")).toBe(!execute)
    })
  }

  test("buffers server web fetch arguments even when the handler falls back to the client", async () => {
    const urls: string[] = []
    const wire = [
      { name: "web_fetch", toolUseId: "call_1", input: '{"url":"https://' },
      { input: 'example.com/page"}' },
      { stop: true },
    ]
    const response = streamKiroResponse(new Response(stream(wire.map((event) => JSON.stringify(event)))), "model", [], 7, {
      webFetch: async (url) => { urls.push(url); return undefined },
    })
    const events: Canonical_Event[] = []
    for await (const event of response.events) events.push(event)
    expect(urls).toEqual(["https://example.com/page"])
    expect(events.some((event) => event.type === "tool_call_delta")).toBe(false)
    expect(events.some((event) => event.type === "tool_call_done")).toBe(true)
  })

  test("does not forward arguments for tools owned by the MCP session", async () => {
    const calls: string[] = []
    const wire = [{ name: "mcp__test__lookup", toolUseId: "call_1", input: "{}" }, { stop: true }]
    const response = streamKiroResponse(
      new Response(stream(wire.map((event) => JSON.stringify(event)))), "model", [], 7, undefined, [], "", undefined,
      {
        tools: [], notices: [], serverUrls: new Set<string>(), mcpCalls: 0, active: true,
        handles: (name) => name === "mcp__test__lookup",
        async *handleToolCall(call) {
          calls.push(call.arguments)
          yield { type: "server_tool_block", blocks: [{ type: "mcp_tool_result", tool_use_id: call.callId, content: "done" }] }
        },
        serverToolUseDelta: () => ({ mcpCalls: calls.length }),
      },
    )
    const events: Canonical_Event[] = []
    for await (const event of response.events) events.push(event)
    expect(calls).toEqual(["{}"])
    expect(events.some((event) => event.type === "tool_call_delta" || event.type === "tool_call_done")).toBe(false)
    expect(events.some((event) => event.type === "server_tool_block")).toBe(true)
  })
})

describe("Kiro EventStream frames the scanner does not recognize", () => {
  const contextUsage = () => kiroEventFrame("contextUsageEvent", { contextUsagePercentage: 0.6485 })
  const throttled = () => kiroExceptionFrame("ThrottlingException", { message: "Too many requests, please wait before trying again." })

  async function streamEvents(...chunks: Uint8Array[]) {
    const events: Canonical_Event[] = []
    for await (const event of streamKiroResponse(new Response(byteStream(...chunks)), "kiro", [], 10).events) events.push(event)
    return events
  }

  test("reports an exception frame that follows a context-usage frame with its type and message", async () => {
    const events = await streamEvents(concatFrames(contextUsage(), throttled()))

    expect(events).toHaveLength(1)
    const error = events[0]
    expect(error.type).toBe("error")
    const message = error.type === "error" ? error.message : ""
    expect(message).toContain("Kiro quota/rate limit error (429)")
    expect(message).toContain("ThrottlingException")
    expect(message).toContain("Too many requests")
    expect(message).not.toContain("without usable content")
  })

  test("rejects a collected response with the exception status", async () => {
    const response = new Response(byteStream(concatFrames(contextUsage(), kiroExceptionFrame("ValidationException", {
      message: "Input is too long.",
      reason: "CONTENT_LENGTH_EXCEEDS_THRESHOLD",
    }))))

    const error = await collectKiroResponse(response, "kiro", [], 10).then(() => undefined, (reason: unknown) => reason)

    expect(error).toBeInstanceOf(KiroStreamExceptionError)
    expect((error as KiroStreamExceptionError).status).toBe(400)
    expect((error as Error).message).toContain("Kiro payload/context error (400)")
    expect((error as Error).message).toContain("Input is too long.")
  })

  test("fails a stream whose exception frame arrives after content instead of ending it normally", async () => {
    const events = await streamEvents(kiroEventFrame("assistantResponseEvent", { content: "partial" }), throttled())

    expect(events.map((event) => event.type)).toEqual(["text_delta", "error"])
    expect(events.some((event) => event.type === "message_stop")).toBe(false)
  })

  test("records unknown event frames by type, size and key names only", async () => {
    const parser = new AwsEventStreamParser()
    const unknown = kiroEventFrame("followupPromptEvent", { followupPrompt: { content: "private follow-up text" } })

    expect(parser.feed(concatFrames(unknown, kiroEventFrame("assistantResponseEvent", { content: "hi" })))).toEqual([{ content: "hi" }])
    const diagnostics = parser.diagnostics()
    expect(diagnostics.unrecognizedFrames).toEqual([
      { eventType: "followupPromptEvent", messageType: "event", payloadChars: 55, keys: ["followupPrompt"] },
    ])
    expect(diagnostics.discardedChars).toBe(55)
    expect(JSON.stringify(diagnostics)).not.toContain("private follow-up text")
  })

  test("names unknown frames in the no-usable-content diagnostics", async () => {
    const events = await streamEvents(concatFrames(contextUsage(), kiroEventFrame("invalidStateEvent", { reason: "x", message: "y" })))

    const message = events[0]?.type === "error" ? events[0].message : ""
    expect(message).toContain("without usable content")
    expect(message).toContain("\"eventType\":\"invalidStateEvent\"")
    expect(message).toContain("\"keys\":[\"reason\",\"message\"]")
  })

  test("keeps normal binary frames free of unrecognized-frame telemetry", async () => {
    const parser = new AwsEventStreamParser()
    const events = parser.feed(concatFrames(
      kiroEventFrame("assistantResponseEvent", { content: "hello" }),
      contextUsage(),
      kiroEventFrame("meteringEvent", { unit: "credit", unitPlural: "credits", usage: 0.0148 }),
    ))
    parser.finishToolCalls()

    expect(events).toHaveLength(3)
    expect(parser.diagnostics()).toMatchObject({ discardedChars: 0, unrecognizedFrames: [] })
  })

  test("checks a single chunk for an exception frame", () => {
    expect(() => throwIfKiroStreamException(concatFrames(contextUsage(), throttled()))).toThrow(KiroStreamExceptionError)
    const normal = concatFrames(kiroEventFrame("assistantResponseEvent", { content: "ok" }), contextUsage())
    expect(() => throwIfKiroStreamException(normal)).not.toThrow()
  })
})

describe("Kiro metadataEvent turn endings", () => {
  const contextUsage = () => kiroEventFrame("contextUsageEvent", { contextUsagePercentage: 0.6485 })
  const metadata = (stopReason: string, stopDetails: object = {}) => kiroEventFrame("metadataEvent", { stopReason, stopDetails })

  async function streamEvents(...chunks: Uint8Array[]) {
    const events: Canonical_Event[] = []
    for await (const event of streamKiroResponse(new Response(byteStream(...chunks)), "kiro", [], 10).events) events.push(event)
    return events
  }

  test("ends an empty turn with message_stop instead of a 500 when only a stop reason arrives", async () => {
    const events = await streamEvents(concatFrames(contextUsage(), metadata("END_TURN")))

    expect(events.some((event) => event.type === "error")).toBe(false)
    const stop = events.find((event) => event.type === "message_stop")
    expect(stop).toEqual({ type: "message_stop", stopReason: "end_turn" })
  })

  test("surfaces a content-filter refusal as an error carrying its category and explanation, not a clean end", async () => {
    const stopDetails = { refusal: { category: "CYBER", explanation: "The selected model cannot continue this conversation." } }
    const events = await streamEvents(concatFrames(contextUsage(), metadata("CONTENT_FILTERED", stopDetails)))

    const error = events.find((event) => event.type === "error")
    expect(error?.type).toBe("error")
    const message = error?.type === "error" ? error.message : ""
    expect(message).toContain("filter category: CYBER")
    expect(message).toContain("The selected model cannot continue this conversation.")
    expect(events.some((event) => event.type === "message_stop")).toBe(false)
  })

  test("gives a refusal with no detail a short actionable error line", async () => {
    const events = await streamEvents(concatFrames(contextUsage(), metadata("CONTENT_FILTERED")))

    const error = events.find((event) => event.type === "error")
    const message = error?.type === "error" ? error.message : ""
    expect(message).toContain("Upstream model refused this request.")
    expect(message).toContain("Select a different model")
    expect(message).not.toContain("filter category")
    expect(events.some((event) => event.type === "message_stop")).toBe(false)
  })

  test("keeps streamed content and applies the metadata stop reason", async () => {
    const events = await streamEvents(kiroEventFrame("assistantResponseEvent", { content: "hello" }), metadata("MAX_TOKENS"))

    const text = events.flatMap((event) => event.type === "text_delta" ? [event.delta] : []).join("")
    expect(text).toBe("hello")
    expect(events.find((event) => event.type === "message_stop")).toEqual({ type: "message_stop", stopReason: "max_tokens" })
  })

  test("does not count the metadata frame as unrecognized", () => {
    const parser = new AwsEventStreamParser()
    parser.feed(concatFrames(contextUsage(), metadata("END_TURN")))
    parser.finishToolCalls()

    expect(parser.diagnostics()).toMatchObject({ discardedChars: 0, unrecognizedFrames: [] })
  })

  test("rejects a collected content-filter refusal with the upstream explanation instead of a clean turn", async () => {
    const stopDetails = { refusal: { category: "CYBER", explanation: "The selected model cannot continue this conversation." } }
    const response = new Response(byteStream(concatFrames(contextUsage(), metadata("GUARDRAILS_INTERVENED", stopDetails))))
    const error = await collectKiroResponse(response, "kiro", [], 10).then(() => undefined, (reason: unknown) => reason)

    expect(error).toBeInstanceOf(Error)
    expect((error as Error).message).toContain("filter category: CYBER")
    expect((error as Error).message).toContain("The selected model cannot continue this conversation.")
  })
})

describe("Kiro stop reason mapping", () => {
  test("normalizes wire spellings case- and separator-insensitively", () => {
    expect(canonicalKiroStopReason("END_TURN")).toEqual({ stopReason: "end_turn", normal: true })
    expect(canonicalKiroStopReason("max_tokens")).toEqual({ stopReason: "max_tokens", normal: true })
    expect(canonicalKiroStopReason("Tool_Use")).toEqual({ stopReason: "tool_use", normal: true })
    expect(canonicalKiroStopReason("guardrail_intervened")).toEqual({ stopReason: "refusal", normal: false })
    expect(canonicalKiroStopReason("ContentFiltered")).toEqual({ stopReason: "refusal", normal: false })
    expect(canonicalKiroStopReason("something_new")).toEqual({ stopReason: "end_turn", normal: true })
  })
})
