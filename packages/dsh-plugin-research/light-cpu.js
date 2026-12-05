import { randomUUID } from 'node:crypto'

const REQUEST_MS = 10_000
const POLL_MS = 1_000
const EXIT_MS = 10_000
const CLEANUP_MS = 120_000
const TRANSIENT = new Set([408, 429, 500, 502, 503, 504])

function delay(ms, signal) {
  return new Promise((resolve, reject) => {
    if (signal?.aborted) return reject(signal.reason)
    const abort = () => { clearTimeout(timer); reject(signal.reason) }
    const timer = setTimeout(() => { signal?.removeEventListener('abort', abort); resolve() }, ms)
    signal?.addEventListener('abort', abort, { once: true })
  })
}

function waitForOutcome(done, ms, signal) {
  const interval = new AbortController()
  const bounded = signal ? AbortSignal.any([signal, interval.signal]) : interval.signal
  return Promise.race([done, delay(ms, bounded).then(() => null)])
    .finally(() => interval.abort())
}

// A deadline bounds the complete exchange, including the response body. Cleanup
// supplies an independent signal so owner cancellation cannot abandon its ACK.
function requester(endpoint, token, identity) {
  return async (operation, signal, outcome) => {
    const body = JSON.stringify({ ...identity, operation, ...outcome })
    for (let attempt = 0; attempt < 3; attempt++) {
      signal?.throwIfAborted()
      const controller = new AbortController()
      const timer = setTimeout(() => controller.abort(new Error(`Light CPU ${operation} request timed out`)), REQUEST_MS)
      const bounded = signal ? AbortSignal.any([signal, controller.signal]) : controller.signal
      let retry = false
      try {
        const response = await fetch(endpoint, {
          method: 'POST', headers: { 'Content-Type': 'application/json', Authorization: `Bearer ${token}` },
          body, signal: bounded,
        })
        retry = TRANSIENT.has(response.status)
        const value = await response.json()
        if (!response.ok) throw new Error(value.message || `Light CPU ${operation} request rejected (${response.status})`)
        if (!value || typeof value !== 'object' || typeof value.state !== 'string' || typeof value.result_ready !== 'boolean')
          throw new Error('Invalid light CPU gateway response')
        if (value.result_ready && (!value.result || typeof value.result !== 'object'))
          throw new Error('Light CPU result publication is incomplete')
        return value
      } catch (error) {
        signal?.throwIfAborted()
        // Fetch failures and our own timeout are transport failures. Protocol
        // failures and ordinary 4xx responses must not be retried.
        if (!retry && !controller.signal.aborted && !(error instanceof TypeError)) throw error
        if (attempt === 2) throw new Error(`Light CPU ${operation} unavailable after bounded retries`)
      } finally { clearTimeout(timer) }
      await delay(200 * 2 ** attempt, signal)
    }
  }
}

function spawnSpec(descriptor, signal) {
  if (!descriptor || !Array.isArray(descriptor.argv) || !descriptor.argv.length
    || !descriptor.argv.every(value => typeof value === 'string' && value.length > 0)
    || typeof descriptor.cwd !== 'string' || !descriptor.cwd
    || !descriptor.env || typeof descriptor.env !== 'object' || Array.isArray(descriptor.env)
    || !Object.values(descriptor.env).every(value => typeof value === 'string'))
    throw new Error('Invalid light CPU launch descriptor')
  // DSH merges explicit env onto its ambient base. Tombstones are necessary
  // even for non-secret names (including the loopback capability endpoint).
  const isWindows = process.platform === 'win32'
  const descriptorUpper = isWindows ? new Set(Object.keys(descriptor.env).map(key => key.toUpperCase())) : null
  const env = {}
  for (const key of Object.keys(process.env)) {
    if (isWindows && descriptorUpper.has(key.toUpperCase())) continue
    env[key] = undefined
  }
  // The pinned provider can add this proxy flag even when absent in process.env.
  if (!isWindows || !descriptorUpper.has('NODE_USE_ENV_PROXY')) env.NODE_USE_ENV_PROXY = undefined
  for (const [key, value] of Object.entries(descriptor.env)) {
    if (isWindows && key.toUpperCase() === 'PATH') {
      delete env.Path
      delete env.PATH
      env.PATH = value
    } else {
      env[key] = value
    }
  }
  return {
    argv: descriptor.argv, cwd: descriptor.cwd, env, signal, graceMs: 1_000,
    stdio: { stdin: 'ignore', stdout: { maxBytes: 16_384 }, stderr: { maxBytes: 16_384 } },
  }
}

function checkRunning(job, signal) {
  signal?.throwIfAborted()
  if (job.stop_requested) throw new Error('Light CPU execution stopped by project control')
  if (!Number.isFinite(job.deadline_at) || Date.now() >= job.deadline_at * 1000)
    throw new Error('Light CPU project deadline reached')
}

async function published(request, job, signal) {
  while (!job.result_ready) {
    await delay(POLL_MS, signal)
    job = await request('status', signal)
  }
  return job.result
}

function executionError(error, job) {
  if (!job?.execution_id) return error
  const traced = new Error(`${error.message || error} [execution_id=${job.execution_id}]`, { cause: error })
  traced.name = error.name || 'Error'
  return traced
}

/** Keep the model tool foreground while DSH owns its process range. */
export async function runLightCpu(subprocess, endpoint, token, args, exec) {
  exec.signal?.throwIfAborted()
  if (typeof exec.callId !== 'string' || !exec.callId) throw new Error('Missing light CPU tool call identity')
  const request = requester(endpoint, token, {
    name: 'run_light_cpu', arguments: args, call_id: exec.callId, launch_token: randomUUID(),
  })
  let job, handle, nativeDone, nativeOutcome, failure, nativeFailure = false, claimAttempted = false, spawnAttempted = false
  try {
    job = await request('prepare', exec.signal)
    const deadline = AbortSignal.timeout(Math.max(0, Math.min(2_147_483_647, Math.floor(job.deadline_at * 1000 - Date.now()) || 0)))
    const running = exec.signal ? AbortSignal.any([exec.signal, deadline]) : deadline
    while (!job.result_ready) {
      if (job.state === 'finalizing')
        return await published(request, job, exec.signal)
      checkRunning(job, running)
      if (job.ready_to_spawn) {
        claimAttempted = true
        job = await request('claim', running)
        checkRunning(job, running)
        if (job.owns_launch && job.spawn) {
          const spec = spawnSpec(job.spawn, running)
          // Never retry spawn, including a synchronous/ambiguous provider failure.
          spawnAttempted = true
          handle = subprocess.spawn(spec)
          nativeDone = handle.done.then(value => ({ value }), error => ({ error }))
          // Status commits the bootstrap identity and authorizes its run gate.
          job = await request('status', running)
          while (true) {
            checkRunning(job, running)
            const settled = await waitForOutcome(nativeDone, POLL_MS, running)
            if (settled) {
              if (settled.error) { nativeFailure = true; throw settled.error }
              nativeOutcome = settled.value
              break
            }
            job = await request('status', running)
          }
          break
        }
      }
      if (!job.result_ready) {
        await delay(POLL_MS, running)
        job = await request('status', running)
      }
    }
    if (!handle && job.result_ready) return job.result
  } catch (error) { failure = error }

  // done describes the direct command only. Even exit zero must terminate any
  // residual descendants and observe an empty provider-managed range.
  let processTreeExited = !spawnAttempted
  if (handle) {
    const cleanup = AbortSignal.timeout(EXIT_MS)
    try {
      handle.terminate()
      processTreeExited = await handle.waitForExit(cleanup)
      if (processTreeExited && !nativeOutcome) {
        const settled = await waitForOutcome(nativeDone, EXIT_MS, cleanup)
        if (settled?.value) nativeOutcome = settled.value
        else if (settled?.error) failure ||= settled.error
      }
    } catch (error) {
      processTreeExited = false
      failure ||= error
    }
    if (!processTreeExited) failure = new Error('Light CPU process range exit is unconfirmed')
  }

  const facts = {
    exit_code: nativeOutcome?.exitCode ?? null, process_tree_exited: processTreeExited,
  }
  if (!failure && !exec.signal?.aborted) {
    try {
      job = await request('complete', exec.signal, facts)
      // Artifact publication may outlast the computation. Keep each request
      // short and cancellable without imposing another whole-job deadline.
      return await published(request, job, exec.signal)
    } catch (error) { failure = error }
  }

  const cancelled = Boolean(exec.signal?.aborted)
  const outcome = {
    ...facts,
    ...(failure ? { error: String(failure.message || failure).slice(0, 1_000) } : {}),
    ...(cancelled ? { cancelled: true } : {}),
  }
  const cleanup = AbortSignal.timeout(CLEANUP_MS)
  try {
    let cancellationError
    if (cancelled || !processTreeExited || (failure && !nativeFailure)) {
      try { job = await request('cancel', cleanup, outcome) }
      catch (error) { cancellationError = error }
    }
    // Claim and cancellation ACKs can both be lost. This invocation still knows
    // whether it called spawn; the backend fences completion by its launch token.
    if (claimAttempted || job?.owns_launch) job = await request('complete', cleanup, outcome)
    else if (cancellationError) throw cancellationError
    if (!processTreeExited) throw failure || new Error('Light CPU process range exit is unconfirmed')
    if (job) {
      const result = await published(request, job, cleanup)
      if (exec.signal?.aborted) throw exec.signal.reason
      if (failure) throw failure
      return result
    }
  } catch (error) {
    throw executionError(failure || error, job)
  }
  throw executionError(failure || new Error('Light CPU result publication is unavailable'), job)
}
