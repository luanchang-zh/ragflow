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

// Native DeepSeek Harness (DSH) plugin for RAGFlow Agent Memory capture.
//
// It listens to the event-sourced session log (`session/event`) and the
// `agent/pre-step` waterfall. Human prompts are forwarded locally to the
// RAGFlow CLI hook at pre-step, which stores the turn-start snapshot and
// returns the first-turn/post-compaction recall reminder injected into the
// same request. Public assistant text, paired tool calls/results and bounded
// subagent evidence are aggregated in memory per session/turn; only
// `turn/end` publishes one complete Turn to the local CLI spool. Paused or
// interrupted-and-resumed turns keep their in-memory buffer until the host
// actually ends the turn. `session/disposed` writes only the end marker and
// releases memory. No transcript files are opened and no network call is made.

import {
  buildEvent,
  clearSessionState,
  digestSessionEvent,
  finalizeSubagent,
  initPluginState,
  isSubagentSession,
  name,
  parentSessionID,
  preStepPromptEvent,
  recordSubagentPrompt,
  rememberPrompt,
  rememberSubagentSession,
  reminderUserMessage,
  runHook,
  sessionID,
  sessionMeta,
} from './adapter.js'

export { name }

export const inject = ['sessions']

export function apply(ctx, rawConfig = {}) {
  const config = {
    cliPath: rawConfig.cliPath || 'ragflow-cli',
    configPath: rawConfig.configPath || '',
    queueDir: rawConfig.queueDir || '',
  }
  const state = initPluginState()

  const isChildSession = (session) => {
    const id = sessionID(session)
    return isSubagentSession(session) || state.subagents.has(id)
  }

  ctx.on('session/created', (session) => {
    try {
      const child = rememberSubagentSession(state, session)
      if (child) return
      const id = sessionID(session)
      if (!id) return
      const meta = sessionMeta(session)
      runHook(config, buildEvent('dsh', id, 'SessionStart', {
        source: 'startup',
        cwd: meta?.cwd || '',
      }))
    } catch {
      // Hook failures must not veto session creation.
    }
  })

  ctx.on('session/event', (session, event) => {
    try {
      const id = sessionID(session)
      if (!id) return
      if (isChildSession(session)) {
        rememberSubagentSession(state, session)
        digestSessionEvent(state, session, event)
        return
      }
      const outgoing = digestSessionEvent(state, session, event)
      if (outgoing) {
        // Only turn/end completion events (plus SessionStart/compact markers)
        // are sent to the local CLI; intermediate tool events stay local.
        runHook(config, outgoing)
      }
    } catch {
      // Hook failures are isolated from the host session.
    }
  })

  if (typeof ctx.on === 'function') {
    ctx.on('session/disposed', (session) => {
      try {
        const id = sessionID(session)
        if (!id) return
        if (isChildSession(session)) {
          finalizeSubagent(state, id)
          state.subagents.delete(id)
          state.subagentEvidence?.delete?.(id)
          state.subagentDone?.delete?.(id)
          clearSessionState(state, id)
          return
        }
        runHook(config, {
          host: 'dsh',
          hook_event_name: 'SessionEnd',
          session_id: id,
          timestamp: new Date().toISOString(),
        })
        clearSessionState(state, id)
      } catch {
        // ignore
      }
    })
  }

  ctx.on('agent/pre-step', async (payload, next) => {
    const agent = payload?.agent
    const session = agent?.session || agent
    const sessionId = String(agent?.id ?? sessionID(session))
    try {
      if (isChildSession(session)) {
        const outgoing = preStepPromptEvent(agent, payload)
        if (outgoing) recordSubagentPrompt(state, sessionId, outgoing)
        // Child prompts are subagent task evidence, never human turns.
        return await next()
      }
      const outgoing = preStepPromptEvent(agent, payload)
      if (outgoing) {
        rememberPrompt(state, sessionId, outgoing)
        const reminder = runHook(config, outgoing)
        if (reminder) state.pendingReminder.set(sessionId, reminder)
      }
    } catch {
      // A local capture failure must never block the step.
    }
    const decision = await next()
    if (!decision || decision.kind === 'reject') {
      state.pendingReminder.delete(sessionId)
      return decision
    }
    const reminder = state.pendingReminder.get(sessionId)
    if (!reminder) return decision
    state.pendingReminder.delete(sessionId)
    const message = reminderUserMessage(reminder)
    const messages = Array.isArray(decision.messages) ? decision.messages.slice() : []
    messages.push(message)
    return { ...decision, messages }
  })
}
