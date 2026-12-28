/*
 *  Copyright 2026 The InfiniFlow Authors. All Rights Reserved.
 *
 *  Licensed under the Apache License, Version 2.0 (the "License");
 *  you may not use this file except in compliance with the License.
 *  You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 *  Unless required by applicable law or agreed to in writing, software
 *  distributed under the License is distributed on an "AS IS" BASIS,
 *  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 *  See the License for the specific language governing permissions and
 *  limitations under the License.
 */

import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import { fileURLToPath } from 'node:url'
import path from 'node:path'
import {
  digestSessionEvent,
  initPluginState,
  isHumanMessage,
  isSubagentSession,
  parentSessionID,
  preStepPromptEvent,
  rememberPrompt,
  reminderUserMessage,
  sessionID,
  toolArguments,
} from './adapter.js'

const here = path.dirname(fileURLToPath(import.meta.url))
const samples = JSON.parse(readFileSync(path.join(here, '..', 'samples', 'dsh', 'session_events.json'), 'utf8'))
const state = initPluginState()
const session = { id: samples.session_id, meta: { cwd: samples.cwd } }
const out = []
for (const event of samples.events) {
  const normalized = digestSessionEvent(state, session, event)
  if (normalized) out.push(normalized)
}
assert.equal(out.length, 2)
assert.equal(out[0].hook_event_name, 'SessionStart')
const stop = out.find((e) => e.hook_event_name === 'Stop')
assert.equal(stop.turn_id, '1')
assert.equal(stop.prompt, 'Check the queue boundary.')
assert.equal(stop.last_assistant_message, 'All queue tests pass.')
assert.equal(stop.tool_calls.length, 1)
assert.equal(stop.tool_calls[0].tool_name, 'bash')
assert.equal(stop.tool_calls[0].tool_use_id, 'c1')
assert.deepEqual(stop.tool_calls[0].tool_input, { command: 'go test ./internal/cli/...' })
assert.equal(stop.tool_calls[0].tool_response, 'PASS')
assert.equal(stop.tool_calls[0].is_error, undefined)
// A repeated turn/end must not duplicate the completed Turn.
assert.equal(digestSessionEvent(state, session, samples.events[samples.events.length - 1]), null)

// Hidden reasoning blocks are excluded; only public text remains, and a
// multi-step turn keeps earlier public text as progress.
const hidden = initPluginState()
const hiddenSession = { id: 's-hidden', meta: { cwd: '/repo' } }
digestSessionEvent(hidden, hiddenSession, { type: 'turn/start', data: { turn: 2 } })
digestSessionEvent(hidden, hiddenSession, {
  type: 'assistant/message',
  data: { turn: 2, message: { content: [{ type: 'thinking', text: 'SECRET_REASONING' }, { type: 'text', text: 'progress note' }] } },
})
digestSessionEvent(hidden, hiddenSession, {
  type: 'assistant/message',
  data: { turn: 2, message: { content: [{ type: 'reasoning', text: 'MORE_SECRET' }, { type: 'text', text: 'final reply' }] } },
})
const hiddenStop = digestSessionEvent(hidden, hiddenSession, { type: 'turn/end', data: { turn: 2, reason: 'completed' } })
assert.deepEqual(hiddenStop.progress, ['progress note'])
assert.equal(hiddenStop.last_assistant_message, 'final reply')
assert.ok(!JSON.stringify(hiddenStop).includes('SECRET_REASONING'))
assert.ok(!JSON.stringify(hiddenStop).includes('MORE_SECRET'))

// A turn without a public answer or execution evidence is skipped entirely.
const emptyState = initPluginState()
const emptySession = { id: 's-empty', meta: { cwd: '/repo' } }
digestSessionEvent(emptyState, emptySession, { type: 'turn/start', data: { turn: 1 } })
assert.equal(digestSessionEvent(emptyState, emptySession, { type: 'turn/end', data: { turn: 1, reason: 'completed' } }), null)

// Pause/resume: no turn/end means no outgoing event; the in-memory buffer
// keeps accumulating until the host actually ends the turn.
const pausedState = initPluginState()
const pausedSession = { id: 's-paused', meta: { cwd: '/repo' } }
assert.equal(digestSessionEvent(pausedState, pausedSession, { type: 'turn/start', data: { turn: 5 } }), null)
digestSessionEvent(pausedState, pausedSession, { type: 'user/message', data: { turn: 5, role: 'user', source: { kind: 'user' }, content: [{ type: 'text', text: 'pause me' }] } })
digestSessionEvent(pausedState, pausedSession, { type: 'tool/call', data: { turn: 5, callId: 'c1', name: 'read', arguments: '{"path":"a.go"}' } })
assert.equal(digestSessionEvent(pausedState, pausedSession, { type: 'assistant/message', data: { turn: 5, message: { content: [{ type: 'text', text: 'waiting for auth' }] } } }), null)
// "Waiting" is only an intermediate assistant text; no event yet.
digestSessionEvent(pausedState, pausedSession, { type: 'tool/result', data: { turn: 5, callId: 'c1', message: { content: [{ type: 'text', text: 'ok' }] } } })
digestSessionEvent(pausedState, pausedSession, { type: 'assistant/message', data: { turn: 5, message: { content: [{ type: 'text', text: 'finished after resume' }] } } })
const resumed = digestSessionEvent(pausedState, pausedSession, { type: 'turn/end', data: { turn: 5, reason: { kind: 'completed' } } })
assert.equal(resumed.prompt, 'pause me')
assert.deepEqual(resumed.progress, ['waiting for auth'])
assert.equal(resumed.last_assistant_message, 'finished after resume')
assert.equal(resumed.tool_calls[0].tool_use_id, 'c1')
assert.equal(resumed.tool_calls[0].tool_response, 'ok')

// Partial public answer after an interrupt is preserved as Interrupt with the
// public partial response; hidden reasoning is still excluded.
const interruptedState = initPluginState()
const interruptedSession = { id: 's-int', meta: { cwd: '/repo' } }
digestSessionEvent(interruptedState, interruptedSession, { type: 'turn/start', data: { turn: 7 } })
digestSessionEvent(interruptedState, interruptedSession, { type: 'user/message', data: { turn: 7, role: 'user', source: { kind: 'user' }, content: [{ type: 'text', text: 'long task' }] } })
digestSessionEvent(interruptedState, interruptedSession, { type: 'assistant/message', data: { turn: 7, message: { content: [{ type: 'text', text: 'partial public answer' }] } } })
const interrupted = digestSessionEvent(interruptedState, interruptedSession, { type: 'turn/end', data: { turn: 7, reason: { kind: 'aborted' } } })
assert.equal(interrupted.hook_event_name, 'Interrupt')
assert.equal(interrupted.interrupted, true)
assert.equal(interrupted.last_assistant_message, 'partial public answer')

// Prompt extraction and injection filtering.
const prompt = preStepPromptEvent(session, {
  turn: 3,
  messages: [
    { id: 'm1', role: 'user', source: { kind: 'user' }, content: [{ type: 'text', text: 'hello' }, { type: 'image', mimeType: 'image/png' }] },
    { id: 'm2', role: 'user', source: { kind: 'ragflow-memory' }, content: [{ type: 'text', text: 'reminder must not be captured' }] },
  ],
})
assert.equal(prompt.hook_event_name, 'UserPromptSubmit')
assert.equal(prompt.turn_id, '3')
assert.equal(prompt.prompt, 'hello')
assert.equal(prompt.attachments.length, 1)
assert.equal(isHumanMessage({ role: 'user', source: { kind: 'ragflow-memory' } }), false)
assert.equal(toolArguments('{"a":1}').a, 1)
const reminder = reminderUserMessage('recall')
assert.equal(reminder.role, 'user')
assert.equal(reminder.source.kind, 'ragflow-memory')
assert.equal(reminder.source.summary, 'recall')
assert.equal(sessionID(session), samples.session_id)
const child = { id: 'child-1', header: { origin: 'subagent', parentSession: samples.session_id, cwd: '/repo' } }
assert.equal(isSubagentSession(child), true)
assert.equal(parentSessionID(child), samples.session_id)
console.log('dsh plugin adapter tests passed')

// Mixed sample: injected skill/runtime messages never become human prompts,
// hidden reasoning never enters captured text, an out-of-order tool result is
// paired FIFO with its call, and MCP tool evidence is retained.
const mixed = JSON.parse(readFileSync(path.join(here, '..', 'samples', 'dsh', 'session_events_mixed.json'), 'utf8'))
const humanMessages = mixed.events
  .filter((event) => event.type === 'user/message')
  .map((event) => ({ id: String(event.seq), role: event.data.role, source: event.data.source, content: event.data.content }))
const mixedPrompt = preStepPromptEvent({ id: mixed.session_id, session: { meta: { cwd: mixed.cwd } } }, { turn: 1, messages: humanMessages })
assert.equal(mixedPrompt.prompt, 'real user question')
assert.equal(isHumanMessage({ role: 'user', source: { kind: 'skill-catalog' } }), false)
assert.equal(isHumanMessage({ role: 'user', source: { kind: 'runtime-context' } }), false)
assert.equal(isHumanMessage({ role: 'developer', source: { kind: 'user' } }), false)
const mixedState = initPluginState()
const mixedSession = { id: mixed.session_id, meta: { cwd: mixed.cwd } }
const mixedOut = []
for (const event of mixed.events) {
  const normalized = digestSessionEvent(mixedState, mixedSession, event)
  if (normalized) mixedOut.push(normalized)
}
assert.equal(mixedOut.filter((event) => event.hook_event_name === 'Stop').length, 1)
const mixedStop = mixedOut.find((event) => event.hook_event_name === 'Stop')
assert.equal(mixedStop.last_assistant_message, 'public intermediate reply')
assert.equal(mixedStop.prompt, 'real user question')
const lateCall = mixedStop.tool_calls.find((call) => call.tool_use_id === 'late-call')
assert.equal(lateCall.tool_name, 'bash')
assert.deepEqual(lateCall.tool_input, { command: 'go test ./...' })
assert.equal(lateCall.is_error, true)
const ownResult = mixedStop.tool_calls.find((call) => call.tool_use_id === 'mcp-own')
assert.equal(ownResult.tool_name, 'mcp__ragflow__memory_search_facts')
assert.ok(!JSON.stringify(mixedOut).includes('hidden reasoning must not be captured'))
assert.ok(!JSON.stringify(mixedOut).includes('injected skill must not enter facts'))
assert.ok(!JSON.stringify(mixedOut).includes('runtime injection must not enter facts'))
console.log('dsh mixed adapter tests passed')

// Duplicate call ids pair FIFO, and a subagent's public summary/evidence is
// attached to the parent turn rather than emitted as a human prompt.
const fifoState = initPluginState()
const fifoSession = { id: 's-fifo', meta: { cwd: '/repo' } }
digestSessionEvent(fifoState, fifoSession, { type: 'turn/start', data: { turn: 1 } })
digestSessionEvent(fifoState, fifoSession, { type: 'tool/call', data: { turn: 1, callId: 'dup', name: 'bash', arguments: '{"command":"one"}' } })
digestSessionEvent(fifoState, fifoSession, { type: 'tool/call', data: { turn: 1, callId: 'dup', name: 'bash', arguments: '{"command":"two"}' } })
digestSessionEvent(fifoState, fifoSession, { type: 'tool/result', data: { turn: 1, callId: 'dup', message: { content: [{ type: 'text', text: 'r1' }] } } })
digestSessionEvent(fifoState, fifoSession, { type: 'tool/result', data: { turn: 1, callId: 'dup', message: { content: [{ type: 'text', text: 'r2' }] } } })
const childSession = { id: 'sub-1', header: { origin: 'subagent', parentSession: 's-fifo', cwd: '/repo' } }
assert.equal(digestSessionEvent(fifoState, childSession, { type: 'turn/start', data: { turn: 1 } }), null)
digestSessionEvent(fifoState, childSession, { type: 'user/message', data: { turn: 1, role: 'user', source: { kind: 'user' }, content: [{ type: 'text', text: 'investigate child' }] } })
digestSessionEvent(fifoState, childSession, { type: 'tool/call', data: { turn: 1, callId: 'sub-call', name: 'read', arguments: '{"path":"x.go"}' } })
digestSessionEvent(fifoState, childSession, { type: 'assistant/message', data: { turn: 1, message: { content: [{ type: 'text', text: 'child result summary' }] } } })
assert.equal(digestSessionEvent(fifoState, childSession, { type: 'turn/end', data: { turn: 1, reason: 'completed' } }), null)
const fifoStop = digestSessionEvent(fifoState, fifoSession, { type: 'turn/end', data: { turn: 1, reason: 'completed' } })
assert.equal(fifoStop.tool_calls.length, 2)
assert.equal(fifoStop.tool_calls[0].tool_input.command, 'one')
assert.equal(fifoStop.tool_calls[0].tool_response, 'r1')
assert.equal(fifoStop.tool_calls[1].tool_input.command, 'two')
assert.equal(fifoStop.tool_calls[1].tool_response, 'r2')
assert.equal(fifoStop.subagents.length, 1)
assert.equal(fifoStop.subagents[0].task, 'investigate child')
assert.equal(fifoStop.subagents[0].summary, 'child result summary')
assert.ok(fifoStop.subagents[0].output.includes('read'))
console.log('dsh pause/subagent/fifo tests passed')
