// Copyright 2026 The InfiniFlow Authors. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

import { spawn } from 'node:child_process'
import { randomUUID } from 'node:crypto'

export const name = 'ragflow-memory'
export const inject = ['sessions', 'sessionPersistence']

const CLI_TIMEOUT_MS = 15000

export function deliverTurn(body, cliPath = 'ragflow-cli') {
  const exe = typeof cliPath === 'string' && cliPath.trim() ? cliPath : 'ragflow-cli'
  return new Promise((resolve, reject) => {
    let child
    try {
      child = spawn(exe, ['capture-memory', 'dsh'], {
        stdio: ['pipe', 'ignore', 'ignore'],
        shell: false,
        windowsHide: true,
      })
    } catch (err) {
      reject(err)
      return
    }
    let settled = false
    let timer
    const finish = err => {
      if (settled) return
      settled = true
      clearTimeout(timer)
      if (err) reject(err)
      else resolve()
    }
    timer = setTimeout(() => {
      child.kill('SIGKILL')
      finish(new Error('memory hook CLI timed out'))
    }, CLI_TIMEOUT_MS)
    timer.unref?.()
    child.on('error', err => finish(err))
    child.on('close', code => finish(code === 0 ? undefined : new Error(`memory hook CLI exited with code ${code}`)))
    child.stdin.on('error', () => {})
    child.stdin.end(body)
  })
}

function publicText(content) {
  if (typeof content === 'string') return content
  if (!Array.isArray(content)) return ''
  return content.filter(b => ['text', 'input_text', 'output_text'].includes(b?.type))
    .map(b => b.text).filter(s => typeof s === 'string').join('\n')
}

function text(value) {
  return typeof value === 'string' ? value : JSON.stringify(value ?? '')
}

function result(data) {
  const m = data.message ?? {}
  const error = data.error ?? m.error
  const output = publicText(m.content) || text(m.structuredContent ?? '')
  let status = data.status ?? m.status
  if (error || m.isError || m.is_error || data.isError || Number(data.exitCode ?? data.exit_code ?? m.exitCode ?? m.exit_code)) status = 'failed'
  else if (!status) status = m.content != null || m.structuredContent != null ? 'success' : 'unknown'
  return { output, error: text(error?.message ?? error?.reason ?? error ?? ''), status }
}

function toolCall(data) {
  const name = data.name ?? data.toolName ?? ''
  const input = text(data.arguments ?? '')
  if (['subagent', 'spawn_agent', 'Task'].includes(name)) {
    let args = data.arguments
    if (typeof args === 'string') {
      try { args = JSON.parse(args) } catch { args = { prompt: args } }
    }
    return { kind: 'subagent', name, input: args?.prompt ?? args?.task ?? args?.message ?? '' }
  }
  return { name, input }
}

// A pair owns its launch position even when results arrive out of order.
// Unidentified calls stay unknown. Names are not correlation keys.
function pair(turn, id, call, response) {
  if (call) turn.events.push(call)
  if (!id) return
  if (call) {
    if (!turn.results.has(id)) {
      turn.pending.set(id, call)
      return
    }
    response = turn.results.get(id)
    turn.results.delete(id)
  } else {
    call = turn.pending.get(id)
    if (!call) {
      turn.results.set(id, response)
      return
    }
    turn.pending.delete(id)
  }
  // A successful activation acknowledgement is not a child's final answer.
  if (call.kind !== 'subagent' || response.status === 'failed') Object.assign(call, response)
}

// Only the completed turn crosses the plugin boundary. The host owns the
// durable log, including its compression, schema version and storage location.
export function apply(ctx, options = {}) {
  const { onTurn, cliPath } = options
  const jobs = new Map()
  const starts = new WeakMap()
  ctx.on('session/event', (session, event) => {
    const meta = session.meta ?? session.header?.meta ?? session.header ?? {}
    if (!session.id || meta.origin === 'subagent' || meta.parentSession) return
    if (event.type === 'turn/start') {
      starts.set(session, { seq: event.seq, id: String(event.data.turn ?? randomUUID()) })
      return
    }
    if (event.type !== 'turn/end') return
    const start = starts.get(session)
    starts.delete(session)
    const previous = jobs.get(session.id) ?? Promise.resolve()
    const job = previous.then(async () => {
      await ctx.sessions.flush(session)
      const from = start?.seq ?? 0
      const log = await ctx.sessionPersistence.open(session.id, 'read')
      let records
      try {
        records = (await log.read(from, event.seq - from + 1)).events
      } finally {
        await log.close()
      }
      const end = records.at(-1)
      if (end?.type !== 'turn/end' || end.seq !== event.seq || end.data.turn !== event.data.turn) return
      const index = records.findLastIndex(e => e.type === 'turn/start')
      if (index < 0 || records[index].data.turn !== end.data.turn) return
      const id = start?.id ?? String(end.data.turn ?? records[index].seq)
      const body = readTurn(session.id, id, records.slice(index))
      if (!body) return
      if (onTurn) return onTurn(body)
      return deliverTurn(body, cliPath)
    }).catch(() => ctx.logger.warn('Unable to capture the completed DSH turn'))
    jobs.set(session.id, job)
    void job.finally(() => {
      if (jobs.get(session.id) === job) jobs.delete(session.id)
    })
    return job
  })
  ctx.effect(() => () => Promise.allSettled(jobs.values()))
}

function readTurn(sessionID, turnID, records) {
  const { time } = records[0]
  const turn = { pending: new Map(), results: new Map(), events: [] }
  const { events } = turn
  const children = new Map()
  const catalog = new Map()
  const prompts = []
  for (const event of records) {
    const d = event.data ?? {}
    switch (event.type) {
      case 'user/message': {
        const source = d.source
        if (source?.kind === 'agent-message' || source?.kind === 'subagent-settled') {
          const child = children.get(source.senderSessionId)
          if (!child) break
          // A settlement notice can omit the closing text when the child
          // already sent it directly. Keep the relay only after settlement.
          if (source.kind === 'agent-message') {
            child.relay = publicText(source.form === 'relay' && Array.isArray(d.content) ? d.content.slice(1) : d.content)
          } else {
            const blocks = source.form === 'notice' && Array.isArray(d.content) ? d.content.slice(2) : d.content
            child.call.output = publicText(blocks) || child.relay || ''
            child.call.status = source.stopReason ?? (child.call.output ? 'completed' : 'unknown')
          }
        } else if ((!d.role || d.role === 'user') && (!source || source.kind === 'user')) {
          const prompt = publicText(d.content)
          if (prompt.trim()) prompts.push(prompt)
        }
        break
      }
      case 'assistant/message': {
        const output = publicText(d.message?.content)
        if (!output.trim()) { turn.final = null; break }
        const entry = { kind: 'progress', output, status: 'success' }
        events.push(entry)
        const hasCall = Array.isArray(d.message.content) && d.message.content.some(b => b.type === 'tool-call')
        turn.final = hasCall || d.message.phase === 'commentary' ? null : entry
        break
      }
      case 'approval/asked':
        turn.final = null
        pair(turn, d.id && 'approval:' + d.id, { kind: 'user_decision', name: d.toolName, input: text(d.reason ?? d.toolName) })
        break
      case 'approval/decided':
        pair(turn, d.id && 'approval:' + d.id, null, { output: d.outcome, status: d.outcome === 'cancelled' ? 'interrupted' : 'success' })
        break
      case 'subagent/catalog':
        if (d.name && d.childId) catalog.set(d.name, d.childId)
        break
      case 'tool/call': {
        turn.final = null
        const call = toolCall(d)
        if (d.childSessionId) children.set(d.childSessionId, { call })
        pair(turn, d.callId, call)
        break
      }
      case 'tool/result': {
        const callID = d.callId ?? d.message?.toolCallId ?? d.message?.source?.callId
        const childId = d.childSessionId ?? catalog.get(d.meta?.name)
        const call = turn.pending.get(callID)
        if (childId && call?.kind === 'subagent') children.set(childId, { call })
        pair(turn, callID, null, result(d))
        break
      }
    }
  }
  if (!prompts.length) return
  const reason = records.at(-1).data.reason
  if (['aborted', 'interrupted', 'cancelled'].includes(reason?.kind ?? reason)) {
    for (const call of turn.pending.values()) call.status = 'interrupted'
  }
  if (turn.final) events.splice(events.indexOf(turn.final), 1)
  return JSON.stringify({
    session_id: sessionID, turn_id: turnID, prompt: prompts.join('\n'),
    timestamp: Number.isFinite(time) && time > 0 ? new Date(time).toISOString() : undefined,
    last_assistant_message: turn.final?.output ?? '', events,
  })
}
