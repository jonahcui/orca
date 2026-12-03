/** A foreground candidate leaves no slot PID file, so its journal entry names the exact process. Only that process is ever signaled. */
import { setTimeout as delay } from 'node:timers/promises'
import { isProcessAlive } from '../../daemon/endpoint/identity/daemon-process-inspection'
import {
  compareOrcadProcessIdentity,
  readOrcadProcessIncarnation,
  readOrcadProcessStartedAtMs,
  type OrcadRecordedIdentity
} from '../../orcad/instance-lock/orcad-process-start-time'

export type OrcadCandidateProcess = { pid: number } & Pick<
  OrcadRecordedIdentity,
  'startedAtMs' | 'linuxStartTicks' | 'bootId'
>

const EXIT_POLL_MS = 100
/** A killed process still needs a moment to leave the process table. */
const KILL_SETTLE_MS = 5_000

/** Null when the process cannot be told apart from a later one reusing its pid. */
export function readOrcadCandidateProcess(pid: number): OrcadCandidateProcess | null {
  const incarnation = readOrcadProcessIncarnation(pid)
  const startedAtMs = readOrcadProcessStartedAtMs(pid)
  return incarnation || startedAtMs !== null ? { pid, startedAtMs, ...incarnation } : null
}

const isThatProcess = (candidate: OrcadCandidateProcess): boolean =>
  isProcessAlive(candidate.pid) &&
  compareOrcadProcessIdentity(candidate.pid, candidate) === 'matches'

/** `not-this-process` covers a reused pid and an unreadable identity: neither is signaled. */
export async function stopRecordedOrcadCandidate(
  candidate: OrcadCandidateProcess,
  killAfterMs: number
): Promise<'exited' | 'not-this-process' | 'still-running'> {
  if (!isProcessAlive(candidate.pid)) {
    return 'exited'
  }
  if (!isThatProcess(candidate)) {
    return 'not-this-process'
  }
  const signal = (name: NodeJS.Signals): void => {
    try {
      process.kill(candidate.pid, name)
    } catch {
      // Gone between the check and the signal.
    }
  }
  signal('SIGTERM')
  const killAt = Date.now() + killAfterMs
  let killed = false
  // Identity is rechecked every round so a pid reused mid-wait is never forced.
  while (isThatProcess(candidate)) {
    if (!killed && Date.now() >= killAt) {
      signal('SIGKILL')
      killed = true
    } else if (killed && Date.now() >= killAt + KILL_SETTLE_MS) {
      return 'still-running'
    }
    await delay(EXIT_POLL_MS)
  }
  return 'exited'
}
