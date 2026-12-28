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

// Host adapter helpers for the native DSH Agent Memory plugin.
// The plugin reads only session events and pre-step messages; it never opens a
// transcript file and never sends network requests itself. Tool calls/results
// and public assistant text are aggregated in memory per session/turn and only
// the final turn/end produces one complete Turn event for the local CLI.

import { spawnSync } from 'node:child_process'
import { randomUUID } from 'node:crypto'

export const name = 'ragflow-memory'

export function contentText(content) {
  if (typeof content === 'string') return content
  if (!Array.isArray(content)) return ''
  const out = []
  for (const block of content) {
    if (!block || typeof block !== 'object') continue
    // Only public text blocks: hidden reasoning/thinking and tool-use blocks are
    // deliberately excluded from captured text.
    if ((block.type === 'text' || block.type === 'input_text' || block.type === 'output_text' || block.type === '') && typeof block.text === 'string') {
      out.push(block.text)
    }
  }
  return out.join('\n')
}

export function contentAttachments(content) {
  if (!Array.isArray(content)) return []
  const out = []
  for (const block of content) {
    if (!block || typeof block !== 'object') continue
    if (block.type !== 'image' && block.type !== 'file' && block.type !== 'attachment' && block.type !== 'document') continue
    const att = { count: 1 }
    const filename = block.filename || block.name || block.file_name
    if (typeof filename === 'string' && !filename.includes('://') && !filename.toLowerCase().includes('base64')) {
      att.filename = filename
    }
    const mime = block.mimeType || block.mime_type || block.mediaType
    if (typeof mime === 'string') att.mime_type = mime
    out.push(att)
  }
  return out
}

export function isHumanMessage(message) {
  if (!message || message.role !== 'user') return false
  if (!message.source) return true
  // Only real human prompts are captured. Skill catalogs, runtime/system
  // injections, compact checkpoints, subagent messages and RAGFlow's own
  // recall reminders all carry a non-user source kind.
  return message.source.kind === 'user'
}

export function buildEvent(host, sessionId, eventName, data = {}) {
  const event = {
    host,
    hook_event_name: eventName,
    session_id: sessionId,
    timestamp: new Date().toISOString(),
  }
  for (const [key, value] of Object.entries(data)) {
    if (value !== undefined && value !== null && value !== '') event[key] = value
  }
  return event
}

export function toolArguments(raw) {
  if (!raw) return undefined
  if (typeof raw === 'object') return raw
  if (typeof raw !== 'string') return undefined
  try {
    const parsed = JSON.parse(raw)
    return parsed && typeof parsed === 'object' ? parsed : { raw }
  } catch {
    return { raw }
  }
}

export function toolResultContent(data) {
  const message = data?.message
  if (!message) return undefined
  return contentText(message.content)
}

export function reminderUserMessage(text) {
  const summary = String(text || '').split('\n')[0].slice(0, 160)
  return Object.freeze({
    id: randomUUID(),
    role: 'user',
    content: [{ type: 'text', text }],
    source: { kind: 'ragflow-memory', form: 'notice', summary },
  })
}

export function sessionID(session) {
  return String(session?.id ?? session?.header?.id ?? session?.sessionId ?? '')
}

export function sessionMeta(session) {
  return session?.meta || session?.header?.meta || session?.header || {}
}

export function isSubagentSession(session) {
  return sessionMeta(session)?.origin === 'subagent'
}

export function parentSessionID(session) {
  const meta = sessionMeta(session)
  return String(meta?.parentSession ?? meta?.parent ?? '')
}

export function runHook(config, event, env = process.env) {
  if (!config || !config.cliPath) return ''
  const args = ['memory', 'hook', '--host', 'dsh']
  if (config.configPath) args.push('--config', config.configPath)
  const childEnv = { ...env }
  if (config.queueDir) childEnv.RAGFLOW_AGENT_MEMORY_STATE_DIR = config.queueDir
  const result = spawnSync(config.cliPath, args, {
    input: JSON.stringify(event),
    encoding: 'utf8',
    timeout: 4000,
    env: childEnv,
  })
  if (result.error || result.status !== 0) return ''
  const text = (result.stdout || '').trim()
  if (!text) return ''
  try {
    const parsed = JSON.parse(text)
    return parsed.additionalContext || parsed.hookSpecificOutput?.additionalContext || ''
  } catch {
    return ''
  }
}

function ensureState(state) {
  if (!state || typeof state !== 'object') return state
  if (!(state.turns instanceof Map)) state.turns = new Map()
  if (!(state.activeTurns instanceof Map)) state.activeTurns = new Map()
  if (!(state.subagents instanceof Map)) state.subagents = new Map()
  if (!(state.subagentEvidence instanceof Map)) state.subagentEvidence = new Map()
  if (!(state.subagentDone instanceof Set)) state.subagentDone = new Set()
  if (!(state.completedTurns instanceof Map)) state.completedTurns = new Map()
  if (!(state.pendingSubagents instanceof Map)) state.pendingSubagents = new Map()
  if (!(state.nextTurnSeq instanceof Map)) state.nextTurnSeq = new Map()
  return state
}

export function initPluginState() {
  return {
    turns: new Map(),
    activeTurns: new Map(),
    subagents: new Map(),
    subagentEvidence: new Map(),
    subagentDone: new Set(),
    completedTurns: new Map(),
    pendingSubagents: new Map(),
    nextTurnSeq: new Map(),
    pendingReminder: new Map(),
  }
}

function turnMap(state, sessionId) {
  ensureState(state)
  let map = state.turns.get(sessionId)
  if (!map) {
    map = new Map()
    state.turns.set(sessionId, map)
  }
  return map
}

function normalizeTurnId(value) {
  if (value === undefined || value === null || value === '') return ''
  return String(value)
}

function resolveTurnId(state, sessionId, rawTurn, createIfMissing = true) {
  let turnId = normalizeTurnId(rawTurn)
  if (!turnId) turnId = normalizeTurnId(state.activeTurns.get(sessionId))
  if (!turnId && createIfMissing) {
    const seq = (state.nextTurnSeq.get(sessionId) || 0) + 1
    state.nextTurnSeq.set(sessionId, seq)
    turnId = `local-${seq}`
  }
  return turnId
}

function newTurnBuffer(sessionId, turnId, time) {
  return {
    sessionId,
    turnId,
    prompt: '',
    attachments: [],
    assistantEntries: [],
    calls: [],
    pendingResults: new Map(),
    subagents: [],
    startedAt: time || '',
  }
}

function getTurnBuffer(state, sessionId, rawTurn, create = true) {
  const turnId = resolveTurnId(state, sessionId, rawTurn, create)
  if (!turnId) return null
  const map = turnMap(state, sessionId)
  let buffer = map.get(turnId)
  if (!buffer && create) {
    buffer = newTurnBuffer(sessionId, turnId)
    map.set(turnId, buffer)
    if (!state.activeTurns.has(sessionId)) state.activeTurns.set(sessionId, turnId)
    const pending = state.pendingSubagents.get(sessionId) || []
    if (pending.length) {
      buffer.subagents.push(...pending)
      state.pendingSubagents.delete(sessionId)
    }
  }
  return buffer || null
}

function addPrompt(buffer, text, attachments) {
  if (!buffer) return
  const clean = String(text || '').trim()
  if (clean) {
    const existing = new Set(buffer.prompt.split('\n').map((line) => line.trim()).filter(Boolean))
    const lines = clean.split('\n').map((line) => line.trim()).filter(Boolean)
    const fresh = lines.filter((line) => !existing.has(line))
    if (fresh.length) buffer.prompt = [buffer.prompt, fresh.join('\n')].filter(Boolean).join('\n')
  }
  if (Array.isArray(attachments) && attachments.length) {
    const seen = new Set(buffer.attachments.map((a) => JSON.stringify(a)))
    for (const att of attachments) {
      const key = JSON.stringify(att)
      if (seen.has(key)) continue
      seen.add(key)
      buffer.attachments.push(att)
    }
  }
}

function rememberResult(buffer, result) {
  const list = buffer.pendingResults.get(result.callId) || []
  list.push(result)
  buffer.pendingResults.set(result.callId, list)
}

function pairCallWithPending(buffer, call) {
  if (call.callId) {
    const pending = buffer.pendingResults.get(call.callId)
    if (pending && pending.length) {
      const result = pending.shift()
      if (pending.length === 0) buffer.pendingResults.delete(call.callId)
      applyResult(call, result)
      return true
    }
  }
  return false
}

function applyResult(call, result) {
  call.response = result.response
  call.isError = Boolean(result.isError)
  call.resultMissing = false
  if (!call.name && result.name) call.name = result.name
  if (!call.input && result.input) call.input = result.input
}

function toolCallFromEvent(data) {
  const callId = normalizeTurnId(data?.callId ?? data?.call_id ?? data?.toolCallId ?? data?.tool_use_id)
  return {
    callId,
    name: data?.name || data?.tool_name || data?.toolName || '',
    input: toolArguments(data?.arguments),
    response: undefined,
    isError: false,
    resultMissing: true,
  }
}

function toolResultFromEvent(data) {
  const message = data?.message || {}
  const source = message.source || {}
  const callId = normalizeTurnId(data?.callId ?? data?.call_id ?? message?.toolCallId ?? message?.tool_call_id ?? source?.callId ?? source?.tool_use_id)
  const response = toolResultContent(data)
  const structuredError = message.isError || message.is_error || message.error || data.error
  const errorText = data?.error
    ? (data.error.reason || data.error.name || data.error.code || 'tool error')
    : undefined
  return {
    callId,
    name: data?.name || data?.tool_name || data?.toolName || message.name || source.name || '',
    input: toolArguments(data?.arguments),
    response: errorText !== undefined ? { error: errorText } : response,
    isError: Boolean(structuredError),
  }
}

function addToolCall(buffer, call) {
  if (!buffer) return
  const entry = { ...call }
  buffer.calls.push(entry)
  pairCallWithPending(buffer, entry)
}

function addToolResult(buffer, result) {
  if (!buffer) return
  let target = null
  if (result.callId) {
    target = buffer.calls.find((call) => call.resultMissing && call.callId === result.callId)
  } else if (buffer.calls.length === 1 && buffer.calls[0].resultMissing && !buffer.calls[0].callId) {
    target = buffer.calls[0]
  }
  if (target) {
    applyResult(target, result)
    return
  }
  rememberResult(buffer, result)
}

function finalizeToolCalls(buffer) {
  const out = []
  for (const call of buffer.calls) {
    const item = {}
    if (call.name) item.tool_name = call.name
    if (call.callId) item.tool_use_id = call.callId
    if (call.input) item.tool_input = call.input
    if (call.resultMissing) {
      item.result_missing = true
    } else {
      item.tool_response = call.response
      if (call.isError) item.is_error = true
    }
    if (Object.keys(item).length) out.push(item)
  }
  // A result whose call never arrived still carries its own call id/status.
  for (const callId of Array.from(buffer.pendingResults.keys()).sort()) {
    for (const result of buffer.pendingResults.get(callId) || []) {
      const item = { result_missing: false, tool_response: result.response }
      if (result.callId) item.tool_use_id = result.callId
      if (result.name) item.tool_name = result.name
      if (result.input) item.tool_input = result.input
      if (result.isError) item.is_error = true
      out.push(item)
    }
  }
  return out
}

export function rememberPrompt(state, sessionId, event) {
  ensureState(state)
  if (!sessionId || !event) return null
  const buffer = getTurnBuffer(state, sessionId, event.turn_id, true)
  addPrompt(buffer, event.prompt, event.attachments)
  return buffer
}

function assistantEntry(buffer, data) {
  const text = contentText(data?.message?.content)
  if (text && text.trim()) buffer.assistantEntries.push(text)
}

function addSubagentNote(state, childId, line) {
  if (!childId || !line) return
  const evidence = state.subagentEvidence.get(childId) || { task: '', lines: [], summary: '', started: true }
  const normalized = String(line).replace(/\s+/g, ' ').slice(0, 180)
  if (normalized && evidence.lines.length < 8) evidence.lines.push(normalized)
  state.subagentEvidence.set(childId, evidence)
  return evidence
}

export function rememberSubagentSession(state, session) {
  ensureState(state)
  if (!isSubagentSession(session)) return ''
  const child = sessionID(session)
  const parent = parentSessionID(session)
  if (child && parent && child !== parent) {
    state.subagents.set(child, parent)
    if (!state.subagentEvidence.has(child)) {
      state.subagentEvidence.set(child, { task: '', lines: [], summary: '', started: true })
    }
  }
  return child
}

export function recordSubagentPrompt(state, childId, event) {
  ensureState(state)
  if (!childId || !event) return
  const evidence = state.subagentEvidence.get(childId) || { task: '', lines: [], summary: '', started: true }
  if (event.prompt && !evidence.task) evidence.task = String(event.prompt).replace(/\s+/g, ' ').slice(0, 300)
  state.subagentEvidence.set(childId, evidence)
}

export function finalizeSubagent(state, childId) {
  ensureState(state)
  if (!childId || state.subagentDone.has(childId)) return
  const parent = state.subagents.get(childId) || ''
  if (!parent) return
  const evidence = state.subagentEvidence.get(childId) || { task: '', lines: [], summary: '' }
  const summary = String(evidence.summary || '').trim()
  const output = evidence.lines.length ? `Evidence: ${evidence.lines.join('; ')}` : ''
  const entry = {
    agent_id: childId,
    agent_type: 'subagent',
    task: evidence.task || undefined,
    summary: summary ? summary.slice(0, 512) : undefined,
    output: output ? output.slice(0, 512) : undefined,
    status: 'completed',
  }
  if (!entry.task && !entry.summary) entry.summary = childId
  state.subagentDone.add(childId)
  const activeTurn = state.activeTurns.get(parent)
  const parentTurns = state.turns.get(parent)
  const buffer = activeTurn && parentTurns ? parentTurns.get(activeTurn) : null
  if (buffer) {
    if (buffer.subagents.length < 8) buffer.subagents.push(entry)
  } else {
    const pending = state.pendingSubagents.get(parent) || []
    if (pending.length < 8) pending.push(entry)
    state.pendingSubagents.set(parent, pending)
  }
  state.subagentEvidence.delete(childId)
}

function recordSubagentEvent(state, childId, event) {
  const data = event?.data || {}
  switch (event?.type) {
    case 'user/message': {
      const message = { role: data.role || 'user', source: data.source, content: data.content }
      if (isHumanMessage(message)) {
        const text = contentText(data.content)
        const evidence = state.subagentEvidence.get(childId) || { task: '', lines: [], summary: '', started: true }
        if (text && !evidence.task) evidence.task = text.replace(/\s+/g, ' ').slice(0, 300)
        state.subagentEvidence.set(childId, evidence)
      }
      break
    }
    case 'tool/call': {
      const args = data.arguments && typeof data.arguments === 'object'
        ? (data.arguments.command || data.arguments.path || data.arguments.file_path || '')
        : String(data.arguments || '')
      addSubagentNote(state, childId, `${data.name || 'tool'} ${args}`)
      break
    }
    case 'tool/result': {
      const error = data.error?.reason || data.error?.name || data.error?.code
      addSubagentNote(state, childId, `result${error ? ' error: ' + error : ''}`)
      break
    }
    case 'assistant/message': {
      const text = contentText(data.message?.content)
      if (text && text.trim()) {
        const evidence = state.subagentEvidence.get(childId) || { task: '', lines: [], summary: '', started: true }
        evidence.summary = text.trim()
        state.subagentEvidence.set(childId, evidence)
      }
      break
    }
    case 'turn/end':
      finalizeSubagent(state, childId)
      break
  }
}

function subagentDeclared(session) {
  return isSubagentSession(session)
}

function addFinalizedSubagents(state, buffer) {
  if (!state.subagents || !state.subagents.size) return
  for (const [child, parent] of state.subagents.entries()) {
    if (parent !== buffer.sessionId || state.subagentDone.has(child)) continue
    finalizeSubagent(state, child)
  }
}

// digestSessionEvent turns one native DSH session/event into zero or one
// normalized agent memory event. Turn/end publishes the complete aggregated
// Turn (public answer, earlier progress, paired tool calls, subagent evidence)
// once; other events stay in memory until then.
export function digestSessionEvent(state, session, event) {
  ensureState(state)
  const sessionId = sessionID(session)
  if (!sessionId || !event || !event.type) return null
  const isChild = subagentDeclared(session) || state.subagents.has(sessionId)
  if (isChild) {
    rememberSubagentSession(state, session)
    recordSubagentEvent(state, sessionId, event)
    return null
  }
  const data = event.data || {}
  switch (event.type) {
    case 'session/created':
      return buildEvent('dsh', sessionId, 'SessionStart', {
        source: data.source || 'startup',
        cwd: session?.meta?.cwd || session?.header?.cwd || '',
      })
    case 'turn/start': {
      const turnId = normalizeTurnId(data.turn)
      if (turnId) {
        const buffer = getTurnBuffer(state, sessionId, turnId, true)
        state.activeTurns.set(sessionId, buffer.turnId)
      }
      return null
    }
    case 'user/message': {
      const message = { role: data.role || 'user', source: data.source, content: data.content }
      if (!isHumanMessage(message)) return null
      const buffer = getTurnBuffer(state, sessionId, data.turn, true)
      addPrompt(buffer, contentText(data.content), contentAttachments(data.content))
      return null
    }
    case 'assistant/message': {
      const buffer = getTurnBuffer(state, sessionId, data.turn, true)
      assistantEntry(buffer, data)
      return null
    }
    case 'tool/call': {
      const buffer = getTurnBuffer(state, sessionId, data.turn, true)
      addToolCall(buffer, toolCallFromEvent(data))
      return null
    }
    case 'tool/result': {
      const buffer = getTurnBuffer(state, sessionId, data.turn, true)
      addToolResult(buffer, toolResultFromEvent(data))
      return null
    }
    case 'turn/end': {
      const turnId = normalizeTurnId(data.turn) || normalizeTurnId(state.activeTurns.get(sessionId))
      if (!turnId) return null
      const completed = state.completedTurns.get(sessionId)
      if (completed?.has(turnId)) return null
      const map = turnMap(state, sessionId)
      const buffer = map.get(turnId)
      if (!buffer) return null
      addFinalizedSubagents(state, buffer)
      const reason = data.reason && typeof data.reason === 'object'
        ? String(data.reason.kind || data.reason.type || 'completed')
        : String(data.reason || 'completed')
      const interrupted = !['completed', 'complete', 'success', 'stop', 'stopped'].includes(reason.toLowerCase())
      const entries = buffer.assistantEntries.slice()
      const response = entries.length ? entries[entries.length - 1] : ''
      const progress = entries.length > 1 ? entries.slice(0, -1) : []
      const calls = finalizeToolCalls(buffer)
      const subagents = buffer.subagents.slice(0, 8)
      if (!response && calls.length === 0 && subagents.length === 0 && progress.length === 0) {
        // A turn with no public result or execution evidence is skipped rather
        // than emitted as a placeholder.
        map.delete(turnId)
        markCompleted(state, sessionId, turnId)
        if (state.activeTurns.get(sessionId) === turnId) {
          const remaining = Array.from(map.keys())
          if (remaining.length) state.activeTurns.set(sessionId, remaining[remaining.length - 1])
          else state.activeTurns.delete(sessionId)
        }
        return null
      }
      const outgoing = buildEvent('dsh', sessionId, interrupted ? 'Interrupt' : 'Stop', {
        turn_id: turnId,
        prompt: buffer.prompt || undefined,
        attachments: buffer.attachments.length ? buffer.attachments : undefined,
        reason,
        interrupted: interrupted || undefined,
        last_assistant_message: response || undefined,
        progress: progress.length ? progress : undefined,
        tool_calls: calls.length ? calls : undefined,
        subagents: subagents.length ? subagents : undefined,
        cwd: session?.meta?.cwd || session?.header?.cwd || '',
      })
      map.delete(turnId)
      markCompleted(state, sessionId, turnId)
      if (state.activeTurns.get(sessionId) === turnId) {
        const remaining = Array.from(map.keys())
        if (remaining.length) state.activeTurns.set(sessionId, remaining[remaining.length - 1])
        else state.activeTurns.delete(sessionId)
      }
      return outgoing
    }
    case 'compaction/start':
      return buildEvent('dsh', sessionId, 'PreCompact', { turn_id: normalizeTurnId(data.turn) || undefined, trigger: 'auto' })
    case 'compaction/end':
      return buildEvent('dsh', sessionId, 'PostCompact', { turn_id: normalizeTurnId(data.turn) || undefined, trigger: 'auto' })
    case 'session/disposed':
      return buildEvent('dsh', sessionId, 'SessionEnd', {})
    default:
      return null
  }
}

function markCompleted(state, sessionId, turnId) {
  let set = state.completedTurns.get(sessionId)
  if (!set) {
    set = new Set()
    state.completedTurns.set(sessionId, set)
  }
  set.add(turnId)
}

export function clearSessionState(state, sessionId) {
  ensureState(state)
  if (!sessionId) return
  state.turns?.delete?.(sessionId)
  state.activeTurns?.delete?.(sessionId)
  state.pendingReminder?.delete?.(sessionId)
  state.pendingSubagents?.delete?.(sessionId)
  state.completedTurns?.delete?.(sessionId)
  state.nextTurnSeq?.delete?.(sessionId)
  if (state.subagents) {
    for (const [child, parent] of Array.from(state.subagents.entries())) {
      if (parent === sessionId || child === sessionId) {
        state.subagents.delete(child)
        state.subagentEvidence?.delete?.(child)
        state.subagentDone?.delete?.(child)
      }
    }
  }
  state.subagentEvidence?.delete?.(sessionId)
  state.subagentDone?.delete?.(sessionId)
}

// preStepPromptEvent extracts human prompt messages claimed for a step.
export function preStepPromptEvent(agent, payload) {
  const sessionId = String(agent?.id ?? '')
  if (!sessionId) return null
  const messages = Array.isArray(payload?.messages) ? payload.messages : []
  const texts = []
  const attachments = []
  for (const message of messages) {
    if (!isHumanMessage(message)) continue
    const text = contentText(message.content)
    if (text.trim()) texts.push(text)
    attachments.push(...contentAttachments(message.content))
  }
  if (texts.length === 0 && attachments.length === 0) return null
  return buildEvent('dsh', sessionId, 'UserPromptSubmit', {
    turn_id: payload.turn === undefined ? undefined : String(payload.turn),
    prompt: texts.join('\n'),
    attachments: attachments.length ? attachments : undefined,
    cwd: agent?.session?.meta?.cwd || agent?.session?.header?.cwd || '',
  })
}
