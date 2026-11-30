import type { ChildProcessWithoutNullStreams } from 'node:child_process'
import { createOutputSink } from '@orca/process-host/bounded-output-sink'
import {
  nativeExecutableResolver,
  type NativeExecutableSelection
} from '@orca/process-host/native-executable-resolution'
import { createPosixGroupTermination } from '@orca/process-host/posix-group-termination'
import { forceTerminateProcessTree } from '@orca/process-host/process-tree-termination'
import { spawnProcess } from '@orca/process-host'
import { endSubprocessStdin } from '../../shared/process-streams/subprocess-stdin-write'
import {
  nonInteractiveGitEnv,
  untranslatedGitOutputEnv
} from '../git/command-runner/git-environment/git-process-env'
import type {
  WorkerChildEnvPreset,
  WorkerThreadChildErrorPayload,
  WorkerThreadChildEvent,
  WorkerThreadChildRequest,
  WorkerThreadExecResult
} from './worker-thread-child-process-protocol'
import { spawnWorkerThreadProviderOwner } from './worker-thread-provider-owner-server'

// Worker-thread half; must stay electron-free (plain-Node entry guard).
const OUTPUT_HIGH_WATER_BYTES = 256 * 1024

export type WorkerThreadChildPort = {
  on(event: 'message', listener: (request: WorkerThreadChildRequest) => void): unknown
  postMessage(event: WorkerThreadChildEvent, transferList?: ArrayBuffer[]): void
}

function toErrorPayload(error: unknown): WorkerThreadChildErrorPayload {
  if (!(error instanceof Error)) {
    return { message: String(error) }
  }
  const { code, errno, syscall, path }: NodeJS.ErrnoException = error
  return {
    message: error.message,
    ...(typeof code === 'string' ? { code } : {}),
    ...(typeof errno === 'number' ? { errno } : {}),
    ...(typeof syscall === 'string' ? { syscall } : {}),
    ...(typeof path === 'string' ? { path } : {})
  }
}

function buildEnvPreset(
  preset: WorkerChildEnvPreset,
  baseEnv: NodeJS.ProcessEnv
): NodeJS.ProcessEnv {
  switch (preset) {
    case 'non-interactive-git':
      return nonInteractiveGitEnv(baseEnv)
    case 'untranslated-git':
      return untranslatedGitOutputEnv(baseEnv)
    case 'non-interactive-gh':
      return {
        ...baseEnv,
        GH_PROMPT_DISABLED: baseEnv.GH_PROMPT_DISABLED ?? '1',
        GH_TELEMETRY: baseEnv.GH_TELEMETRY ?? 'false'
      }
  }
}

function emptyExecOutput(encoding: 'buffer' | BufferEncoding): string | Uint8Array {
  return encoding === 'buffer' ? new Uint8Array(0) : ''
}

function normalizeExecEncoding(encoding: 'buffer' | BufferEncoding): 'buffer' | BufferEncoding {
  return encoding.toLowerCase() === 'utf-8' ? 'utf8' : encoding
}

export function serveWorkerThreadChildProcesses(port: WorkerThreadChildPort): void {
  let baseEnv: NodeJS.ProcessEnv = { ...process.env }
  let cachedPresets: Partial<Record<WorkerChildEnvPreset, NodeJS.ProcessEnv>> = {}

  const resolveEnv = (spec: {
    env?: Record<string, string | undefined>
    envPreset?: WorkerChildEnvPreset
  }): Record<string, string | undefined> => {
    if (spec.env !== undefined) {
      return spec.env
    }
    if (spec.envPreset) {
      return (cachedPresets[spec.envPreset] ??= buildEnvPreset(spec.envPreset, baseEnv))
    }
    return baseEnv
  }

  const children = new Map<
    number,
    {
      child: ChildProcessWithoutNullStreams
      pendingOutputBytes: number
      group?: ReturnType<typeof createPosixGroupTermination>
      stopping: boolean
      closed: boolean
      groupTerminated: boolean
      stopUnverified: boolean
      discarding?: { stdout?: boolean; stderr?: boolean }
    }
  >()

  const execs = new Map<number, { cancel: () => void }>()

  const postExecResult = (id: number, result: WorkerThreadExecResult): void => {
    const transfer: ArrayBuffer[] = []
    if (result.stdout instanceof Uint8Array && result.stdout.byteLength > 0) {
      transfer.push(result.stdout.buffer)
    }
    if (result.stderr instanceof Uint8Array && result.stderr.byteLength > 0) {
      transfer.push(result.stderr.buffer)
    }
    if (transfer.length > 0) {
      port.postMessage({ type: 'exec-result', id, result }, transfer)
    } else {
      port.postMessage({ type: 'exec-result', id, result })
    }
  }

  const execChild = (
    { id, spec }: Extract<WorkerThreadChildRequest, { type: 'exec' }>,
    env: Record<string, string | undefined>,
    selection: NativeExecutableSelection | undefined
  ): void => {
    const encoding = normalizeExecEncoding(spec.encoding)
    const ownedPosixGroup =
      process.platform !== 'win32' &&
      (spec.ownedPosixGroup === true || spec.terminationBarrier === true)
    let child: ChildProcessWithoutNullStreams
    try {
      child = spawnProcess(
        {
          program: spec.program,
          args: spec.args,
          cwd: spec.cwd,
          env,
          stdio: ['pipe', 'pipe', 'pipe'],
          ...(ownedPosixGroup ? { terminationBarrier: true as const } : {})
        },
        selection
      )
    } catch (error) {
      postExecResult(id, {
        stdout: emptyExecOutput(encoding),
        stderr: emptyExecOutput(encoding),
        code: null,
        signal: null,
        timedOut: false,
        outputTruncated: false,
        error: toErrorPayload(error)
      })
      return
    }

    const stdoutSink = createOutputSink(spec.maxBuffer)
    const stderrSink = createOutputSink(spec.maxBuffer)
    let settled = false
    let stopping = false
    let groupTerminated = false
    let retainedSent = false
    let timeoutTimer: ReturnType<typeof setTimeout> | null = null

    const clearDeadline = (): void => {
      if (timeoutTimer) {
        clearTimeout(timeoutTimer)
        timeoutTimer = null
      }
    }

    const encode = (bytes: Buffer): string | Uint8Array =>
      encoding === 'buffer' ? new Uint8Array(bytes) : bytes.toString(encoding)

    const settle = (fields: {
      code: number | null
      signal: NodeJS.Signals | null
      timedOut: boolean
      outputTruncated: boolean
      aborted?: boolean
      error?: WorkerThreadChildErrorPayload
      retainedGroup?: boolean
    }): void => {
      if (settled) {
        return
      }
      settled = true
      clearDeadline()
      postExecResult(id, {
        stdout: encode(stdoutSink.buffer()),
        stderr: encode(stderrSink.buffer()),
        ...fields
      })
    }

    const finishRetainedGroup = (): void => {
      if (groupTerminated) {
        return
      }
      groupTerminated = true
      if (retainedSent) {
        execs.delete(id)
        port.postMessage({ type: 'exec-terminated', id })
      }
    }

    const group = ownedPosixGroup
      ? createPosixGroupTermination(child, finishRetainedGroup)
      : undefined

    const stopExec = (reason: 'timeout' | 'abort' | 'overflow'): void => {
      if (settled || stopping) {
        return
      }
      stopping = true
      clearDeadline()
      if (group) {
        retainedSent = !groupTerminated
        if (!retainedSent) {
          execs.delete(id)
        }
        void group.stop().finally(finishRetainedGroup)
        settle({
          code: child.exitCode,
          signal: child.signalCode,
          timedOut: reason === 'timeout',
          outputTruncated: reason === 'overflow',
          ...(reason === 'abort' ? { aborted: true } : {}),
          ...(retainedSent ? { retainedGroup: true } : {})
        })
        return
      }
      void forceTerminateProcessTree(child)
        .catch(() => false)
        .finally(() => {
          execs.delete(id)
          settle({
            code: child.exitCode,
            signal: child.signalCode,
            timedOut: reason === 'timeout',
            outputTruncated: reason === 'overflow',
            ...(reason === 'abort' ? { aborted: true } : {})
          })
        })
    }

    execs.set(id, { cancel: () => stopExec('abort') })

    if (spec.timeoutMs && spec.timeoutMs > 0) {
      timeoutTimer = setTimeout(() => stopExec('timeout'), spec.timeoutMs)
    }

    const collect = (sink: typeof stdoutSink, chunk: Buffer): void => {
      if (settled || stopping) {
        return
      }
      sink.write(chunk)
      if (sink.truncated()) {
        stopExec('overflow')
      }
    }
    child.stdout?.on('data', (chunk: Buffer) => collect(stdoutSink, chunk))
    child.stderr?.on('data', (chunk: Buffer) => collect(stderrSink, chunk))
    child.stdout?.on('error', () => {})
    child.stderr?.on('error', () => {})
    child.on('error', (error: NodeJS.ErrnoException) => {
      if (settled || error.syscall === 'write') {
        return
      }
      execs.delete(id)
      settle({
        code: child.exitCode,
        signal: child.signalCode,
        timedOut: false,
        outputTruncated: false,
        error: toErrorPayload(error)
      })
    })
    child.once('close', (code, signal) => {
      clearDeadline()
      if (stopping) {
        group?.close()
        return
      }
      execs.delete(id)
      settle({
        code,
        signal,
        timedOut: false,
        outputTruncated: false
      })
    })
    endSubprocessStdin(child.stdin, spec.stdin ?? '')
  }

  const spawnChild = (
    { id, spec }: Extract<WorkerThreadChildRequest, { type: 'spawn' }>,
    env: Record<string, string | undefined>,
    selection: NativeExecutableSelection | undefined
  ): void => {
    let child: ChildProcessWithoutNullStreams
    try {
      child = spawnProcess({ ...spec, env, stdio: ['pipe', 'pipe', 'pipe'] }, selection)
    } catch (error) {
      port.postMessage({ type: 'spawn-error', id, error: toErrorPayload(error) })
      return
    }
    // A failed creation has no pid and reports through 'error'; Node's own 'spawn' event would come a turn later.
    if (child.pid !== undefined) {
      port.postMessage({ type: 'spawn', id, pid: child.pid })
    }
    const state: NonNullable<ReturnType<typeof children.get>> = {
      child,
      pendingOutputBytes: 0,
      stopping: false,
      closed: false,
      groupTerminated: false,
      stopUnverified: false
    }
    if (spec.terminationBarrier && process.platform !== 'win32') {
      state.group = createPosixGroupTermination(child, () => {
        state.groupTerminated = true
        if (state.closed) {
          children.delete(id)
        }
        port.postMessage({ type: 'group-terminated', id })
      })
    }
    children.set(id, state)
    const postOutput = (type: 'stdout' | 'stderr', chunk: Buffer): void => {
      if (state.discarding?.[type]) {
        return
      }
      state.pendingOutputBytes += chunk.byteLength
      if (state.pendingOutputBytes >= OUTPUT_HIGH_WATER_BYTES) {
        // A discarded stream keeps draining here; pausing it could fill the pipe and stall the child.
        if (!state.discarding?.stdout) {
          child.stdout?.pause()
        }
        if (!state.discarding?.stderr) {
          child.stderr?.pause()
        }
      }
      // Own the pipe chunk before transfer; a pooled Buffer may share its backing allocation.
      const bytes = new Uint8Array(chunk)
      port.postMessage({ type, id, chunk: bytes }, [bytes.buffer])
    }
    const postError = (error: Error): void =>
      port.postMessage({ type: 'error', id, error: toErrorPayload(error) })
    child.stdout?.on('data', (chunk: Buffer) => postOutput('stdout', chunk))
    child.stderr?.on('data', (chunk: Buffer) => postOutput('stderr', chunk))
    // An unhandled stream error would take the whole worker, and every other child, down.
    child.stdout?.on('error', () => {})
    child.stderr?.on('error', () => {})
    // The stand-in surfaces stdin failures as child errors; its caller treats both alike.
    child.stdin?.on('error', postError)
    child.on('error', postError)
    child.on('exit', (code, signal) => port.postMessage({ type: 'exit', id, code, signal }))
    child.on('close', (code, signal) => {
      state.closed = true
      if (state.stopping) {
        state.group?.close()
      }
      const retained = Boolean(state.group) && !state.groupTerminated && !state.stopUnverified
      if (!retained) {
        children.delete(id)
      }
      port.postMessage({ type: 'close', id, code, signal, ...(retained ? { retained: true } : {}) })
    })
  }

  // Each launch waits a turn so cancels queued behind a slow CreateProcess can withdraw it first.
  type QueuedLaunch = {
    request: Extract<WorkerThreadChildRequest, { type: 'spawn' | 'exec' }>
    env: Record<string, string | undefined>
    early: WorkerThreadChildRequest[]
    selection?: NativeExecutableSelection
  }
  const queued = new Map<number, QueuedLaunch>()
  // Launches whose PATH lookup settled, in that order; a withdrawn one is skipped when reached.
  const startable: QueuedLaunch[] = []
  let launching = false
  const launchNext = (): void => {
    let entry = startable.shift()
    while (entry && queued.get(entry.request.id) !== entry) {
      entry = startable.shift()
    }
    if (!entry) {
      launching = false
      return
    }
    queued.delete(entry.request.id)
    if (entry.request.type === 'exec') {
      execChild(entry.request, entry.env, entry.selection)
    } else {
      spawnChild(entry.request, entry.env, entry.selection)
      for (const request of entry.early) {
        handle(request)
      }
    }
    setImmediate(launchNext)
  }
  const makeStartable = (entry: QueuedLaunch): void => {
    startable.push(entry)
    if (!launching) {
      launching = true
      setImmediate(launchNext)
    }
  }

  const enqueueLaunch = (
    request: Extract<WorkerThreadChildRequest, { type: 'spawn' | 'exec' }>
  ): void => {
    const env = resolveEnv(request.spec)
    const entry: QueuedLaunch = { request, env, early: [] }
    queued.set(request.id, entry)
    if (process.platform !== 'darwin') {
      makeStartable(entry)
      return
    }
    // macOS resolves PATH itself; each launch looks up async so a slow PATH directory blocks no other child.
    void nativeExecutableResolver
      .resolveAsync(request.spec.program, env)
      .then(
        (selection) => {
          entry.selection = selection
        },
        () => {}
      )
      .then(() => {
        if (queued.get(request.id) === entry) {
          makeStartable(entry)
        }
      })
  }

  const handle = (request: WorkerThreadChildRequest): void => {
    if (request.type === 'sync-env') {
      baseEnv = request.env
      cachedPresets = {}
      return
    }
    if (request.type === 'spawn-provider-owner') {
      void spawnWorkerThreadProviderOwner(port, request.id, request.spec)
      return
    }
    if (request.type === 'spawn' || request.type === 'exec') {
      enqueueLaunch(request)
      return
    }
    if (request.type === 'cancel-exec') {
      const waitingExec = queued.get(request.id)
      if (waitingExec && waitingExec.request.type === 'exec') {
        queued.delete(request.id)
        const encoding = normalizeExecEncoding(waitingExec.request.spec.encoding)
        postExecResult(request.id, {
          stdout: emptyExecOutput(encoding),
          stderr: emptyExecOutput(encoding),
          code: null,
          signal: 'SIGTERM',
          timedOut: false,
          outputTruncated: false,
          aborted: true
        })
        return
      }
      execs.get(request.id)?.cancel()
      return
    }
    const waiting = queued.get(request.id)
    // Any stop of a launch that has not started withdraws it; nothing is created only to be killed.
    if (
      waiting &&
      waiting.request.type === 'spawn' &&
      (request.type === 'cancel-spawn' ||
        request.type === 'kill' ||
        request.type === 'stop-owned-group')
    ) {
      queued.delete(request.id)
      const signal = (request.type === 'kill' && request.signal) || 'SIGTERM'
      // A group that was never created has ended, which an owned-group stop waits to hear.
      if (waiting.request.spec.terminationBarrier) {
        port.postMessage({ type: 'group-terminated', id: request.id })
      }
      port.postMessage({ type: 'exit', id: request.id, code: null, signal })
      port.postMessage({ type: 'close', id: request.id, code: null, signal })
      return
    }
    if (waiting) {
      waiting.early.push(request)
      return
    }
    const state = children.get(request.id)
    if (!state || request.type === 'cancel-spawn') {
      return
    }
    const { child } = state
    try {
      if (request.type === 'stop-owned-group') {
        if (state.group) {
          state.stopping = true
          void state.group.stop().then((verified) => {
            if (!verified) {
              state.stopUnverified = true
              if (state.closed) {
                children.delete(request.id)
              }
              port.postMessage({ type: 'group-stop-unverified', id: request.id })
            }
          })
          if (state.closed) {
            state.group.close()
          }
        }
      } else if (request.type === 'release') {
        if (!state.stopping && state.closed) {
          children.delete(request.id)
        }
      } else if (request.type === 'output-consumed') {
        state.pendingOutputBytes = Math.max(0, state.pendingOutputBytes - request.bytes)
        if (state.pendingOutputBytes < OUTPUT_HIGH_WATER_BYTES) {
          child.stdout?.resume()
          child.stderr?.resume()
        }
      } else if (request.type === 'discard-output') {
        if (request.stream) {
          state.discarding = { ...state.discarding, [request.stream]: true }
          child[request.stream]?.resume()
        } else {
          state.discarding = { stdout: true, stderr: true }
          state.pendingOutputBytes = 0
          child.stdout?.resume()
          child.stderr?.resume()
        }
      } else if (request.type === 'stdin-write') {
        child.stdin?.write(request.data)
      } else if (request.type === 'stdin-end') {
        child.stdin?.end()
      } else {
        child.kill(request.signal)
        if (child.exitCode !== null || child.signalCode !== null) {
          // Like execFile's kill: a descendant still holding an exited root's pipes must not keep close away.
          child.stdout?.destroy()
          child.stderr?.destroy()
        }
      }
    } catch {
      // Races with exit; the exit/close events still reach the stand-in.
    }
  }
  port.on('message', handle)
  port.postMessage({ type: 'ready' })
}
