import assert from 'node:assert/strict'
import { apply } from './index.js'

const handlers = {}, turns = [], records = []
const session = { id: 's' }
let flushed = -1, closed = 0, warnings = 0, drain
apply({
  on: (name, fn) => { handlers[name] = fn },
  effect: setup => { drain = setup() },
  logger: { warn: () => warnings++ },
  sessions: { async flush(s) { assert.equal(s, session); flushed = records.length } },
  sessionPersistence: {
    async open(id, mode) {
      assert.equal(id, 's')
      assert.equal(mode, 'read')
      const persisted = records.slice(0, flushed)
      return {
        read: (start, count) => ({ events: persisted.slice(start, start + count) }),
        close: () => closed++,
      }
    },
  },
}, { onTurn: body => turns.push(JSON.parse(body)) })

// Only the boundary events reach the plugin. All evidence must come from storage.
function send(type, data = {}, s = session) {
  const event = { type, data, time: 1700000000000, seq: records.length }
  if (s === session) records.push(event)
  if (type === 'turn/start' || type === 'turn/end') return handlers['session/event'](s, event)
}
const block = text => [{ type: 'reasoning', text: 'hidden' }, { type: 'text', text }]
const assistant = text => send('assistant/message', { message: { content: block(text) } })
const call = (callId, name = 'read') => send('tool/call', { name, callId, arguments: 'same' })
const result = (toolCallId, text, isError = false) => send('tool/result', { message: { toolCallId, content: block(text), isError } })
send('turn/start', { turn: 0 })
send('user/message', { source: { kind: 'user' }, content: block('question') })
for (const kind of ['runtime-context','skill-catalog','mcp','ragflow-memory']) send('user/message', { source: { kind }, content: 'hidden' })
send('user/message', { content: 'hidden' }, { id: 'child', meta: { origin: 'subagent' } })
call('a')
assistant('progress')
call('b')
result('b', 'broken', true)
result('a', 'first')
call('c')
result('unrelated', 'hidden')
send('approval/asked', { id: 'q', toolName: 'bash', reason: 'Allow?' })
send('approval/decided', { id: 'q', outcome: 'rejected' })
result('early', 'answer')
call('early', 'ask_user_question')
send('tool/call', { name: 'subagent', callId: 'sub', arguments: { prompt: 'task', internal: 'hidden' } })
send('subagent/catalog', { name: 'worker', childId: 'child' })
send('tool/result', { meta: { name: 'worker' }, message: { toolCallId: 'sub', content: block('hidden') } })
send('user/message', { source: { kind: 'subagent-settled', senderSessionId: 'unrelated' }, content: block('hidden') })
send('user/message', { source: { kind: 'subagent-settled', senderSessionId: 'child' }, content: block('summary') })
assistant('done')
await send('turn/end', { turn: 0, reason: { kind: 'completed' } })
assert.equal(turns.length, 1)
const t = turns[0]
assert.equal(t.turn_id, '0')
assert.equal(t.prompt, 'question')
assert.equal(t.timestamp, '2023-11-14T22:13:20.000Z')
assert.equal(t.last_assistant_message, 'done')
assert.deepEqual(t.events.map(e => e.output), ['first', 'progress', 'broken', undefined, 'rejected', 'answer', 'summary'])
assert.equal(t.events[2].status, 'failed')
assert.equal(t.events[4].kind, 'user_decision')
assert.equal(t.events[6].input, 'task')
assert.ok(!JSON.stringify(t).includes('hidden'))
for (let n = 0; n < 2; n++) {
  send('turn/start')
  send('user/message', { content: 'same' })
  call('x')
  await send('turn/end', { reason: 'aborted' })
  assert.match(turns.at(-1).turn_id, /^[0-9a-f-]{36}$/)
  assert.equal(turns.at(-1).events[0].status, 'interrupted')
}
assert.notEqual(turns[1].turn_id, turns[2].turn_id)
send('turn/start', { turn: 3 })
send('user/message', { content: 'next' })
send('tool/call', { name: 'subagent', callId: 's', childSessionId: 'other', arguments: { prompt: 'question' } })
send('user/message', { source: { kind: 'agent-message', form: 'relay', senderSessionId: 'other' }, content: [{ type: 'text', text: 'header' }, ...block('delivered')] })
send('user/message', { source: { kind: 'subagent-settled', form: 'notice', senderSessionId: 'other', stopReason: 'completed' }, content: block('notice') })
send('turn/end', { turn: 3 })
send('turn/start', { turn: 4 })
send('user/message', { source: { kind: 'subagent-settled', senderSessionId: 'other' }, content: block('late') })
send('user/message', { content: 'last' })
send('turn/end', { turn: 4 })
await drain()
assert.equal(turns.length, 5)
assert.equal(turns[3].events[0].output, 'delivered')
assert.equal(turns[4].prompt, 'last')
assert.deepEqual(turns[4].events, [])
assert.equal(closed, 5)
assert.equal(warnings, 0)
await handlers['session/event'](session, { type: 'turn/end', seq: records.length, data: { turn: 5 } })
assert.equal(turns.length, 5)
assert.equal(closed, 6)
console.log('DSH capture checks passed')
