import { spawn, type ChildProcess } from 'node:child_process'
import { existsSync } from 'node:fs'
import { readFile, rm, writeFile } from 'node:fs/promises'
import { join } from 'node:path'
import { afterEach, describe, expect, it, vi } from 'vitest'
import type { ProcessSpec } from '@orca/process-host/process-spec'
import type { OrcadCandidateProcess } from '../../../../main/managed-server/activation/orcad-foreground-candidate-process'
import {
  captureOrcadActivationSnapshot,
  createOrcadActivationTransaction,
  readOrcadActivationRecordStrict,
  readOrcadCandidateProcess,
  withActivatedVersion,
  withOrcadActivationCandidateProcess,
  withOrcadActivationCandidateReady,
  withOrcadActivationIncumbentStopped,
  withOrcadActivationLock,
  withOrcadActivationSnapshot,
  writeOrcadActivationRecord,
  writeOrcadActivationTransaction
} from '../../../../main/managed-server/orcad-serve-update-runtime'
import type { OrcadHostTransport } from '../../../../main/managed-server/install/orcad-host-transport'
import { SINGLE_INSTANCE_ALREADY_RUNNING_EXIT_CODE } from '../../../../shared/app-lifecycle/launch/single-instance-exit-code'
import {
  requestSupervisedServeStop,
  resetSupervisedServeStop
} from '../supervision/serve-supervised-stop'
import { executeSupervisedOrcadCutover } from './serve-orcad-activation'
import { stopServeChildAndWait } from './serve-orcad-candidate-launch'
import type { ServeChildExit } from './serve-orcad-pending-intent'
import { supervisedOrcadSlotOptions } from './serve-orcad-slot-selection'
import {
  ACTIVE,
  createProfile,
  HOST,
  installSlot,
  PROFILE_MEMBER,
  recordingTransport
} from './testing/supervised-orcad-profile-fixture'

const CANDIDATE = '0.1.0+cccccccccccc'
const BUILD_HASH = 'feedfacefeedface'
const INCUMBENT_PID = 2 ** 22 + 4242
/** Every host command of a settlement runs under the fence; one after it is work the supervisor waits on. */
const FENCED_COMMAND = '.orca-fence-owner'
const CLEAN_EXIT: ServeChildExit = { pid: INCUMBENT_PID, code: 0, signal: null }

/** A real server stand-in: takes the profile only when armed, reports health, and records what the record said when told to serve. */
const FAKE_SERVER = `
const fs = require('node:fs'); const { join } = require('node:path');
const txn = process.env.ORCA_SERVE_CANDIDATE_TXN, root = process.env.ORCA_USER_DATA;
const mode = process.env.FAKE_CANDIDATE, lock = join(root, 'orcad.lock');
const send = (body) => process.send({ type: 'orca:serve-supervisor', txn, ...body });
const leave = () => { try { fs.rmSync(lock) } catch {} process.exit(0) };
process.on('disconnect', leave); process.on('SIGTERM', leave);
setInterval(() => {}, 1000);
process.on('message', (m) => {
  if (m.txn !== txn) return;
  if (m.kind === 'arm') {
    fs.writeFileSync(lock, JSON.stringify({ pid: process.pid }));
    if (mode === 'changes-state' || mode === 'loses-snapshot') fs.writeFileSync(join(root, 'orca-data.json'), '{"state":"candidate"}\\n');
    if (mode === 'loses-snapshot') { const snaps = join(root, '.orca-remote', 'orcad-state-snapshots');
      for (const dir of fs.readdirSync(snaps)) fs.rmSync(join(snaps, dir, 'state.tar'), { force: true }); }
    if (mode === 'never-binds') return;
    const daemon = mode === 'healthy' || mode === 'exits-after-bound' ? 'live' : 'absent';
    send({ kind: 'bound', bound: { pid: process.pid, runtimeId: 'candidate', boundEndpoint: 'ws://127.0.0.1:1',
      health: { buildHash: '${BUILD_HASH}', buildVersion: '${CANDIDATE}', terminalDaemon: { state: daemon,
        ownsFreshSessions: true, selfTest: { ok: true, coverage: 'pty-spawn', verdict: 'healthy', durationMs: 1 } } } } });
    if (mode === 'exits-after-bound') setTimeout(leave, 20);
  }
  if (m.kind === 'commit') fs.copyFileSync(join(root, '.orca-remote', 'orcad-active.json'), join(root, 'record-when-serving'));
});
`
/** Holds the profile like a server whose supervisor is gone. */
const STRANDED_SERVER = `
const fs = require('node:fs'); const lock = process.argv[1];
fs.writeFileSync(lock, JSON.stringify({ pid: process.pid }));
process.on('SIGTERM', () => { fs.rmSync(lock); process.exit(0) });
setInterval(() => {}, 1000);
`

const children: ChildProcess[] = []
afterEach(() => {
  resetSupervisedServeStop()
  for (const child of children.splice(0)) {
    child.kill('SIGKILL')
  }
})

const alive = (pid: number): boolean => {
  try {
    process.kill(pid, 0)
    return true
  } catch {
    return false
  }
}

async function createCutoverProfile(options: { fromBase?: boolean } = {}) {
  const profile = await createProfile()
  const remote = join(profile.userDataPath, '.orca-remote')
  const candidateDir = await installSlot(profile.userDataPath, CANDIDATE)
  await writeFile(join(candidateDir, 'orcad-server.js'), FAKE_SERVER)
  if (options.fromBase) {
    await profile.writeRecord({ active: null, previous: null, activatedAt: null, snapshot: null })
  }
  const paths = {
    intent: join(remote, 'orcad-pending-activation.json'),
    notice: join(remote, 'orcad-update-notice.json'),
    journal: join(remote, '.orcad-activation-transaction', 'transaction.json'),
    fence: join(remote, '.orcad-activation-transaction'),
    lock: join(profile.userDataPath, 'orcad.lock')
  }
  const writeIntent = (incumbentPid = INCUMBENT_PID): Promise<void> =>
    writeFile(
      paths.intent,
      JSON.stringify({
        schemaVersion: 1,
        candidateVersion: CANDIDATE,
        candidateAppVersion: '1.4.301',
        buildHash: BUILD_HASH,
        fromVersion: '1.4.300',
        requestedAt: '2026-12-01T00:00:00.000Z',
        incumbentPid
      })
    )
  await writeIntent()
  let candidate: ChildProcess | undefined
  const cutover = (
    mode: string,
    overrides: { exit?: ServeChildExit; conn?: OrcadHostTransport } = {}
  ) =>
    executeSupervisedOrcadCutover({
      appRoot: profile.appRoot,
      userDataPath: profile.userDataPath,
      args: { supervise: true },
      baseEnv: { ...process.env, FAKE_CANDIDATE: mode },
      exit: overrides.exit ?? CLEAN_EXIT,
      conn: overrides.conn ?? profile.conn,
      host: HOST,
      spawnChild: (spec: ProcessSpec) => {
        candidate = spawn(spec.program, spec.args ?? [], {
          cwd: spec.cwd,
          env: spec.env,
          stdio: ['ignore', 'ignore', 'inherit', 'ipc']
        })
        children.push(candidate)
        return candidate
      },
      readinessTimeoutMs: 20_000,
      log: () => {}
    })
  const record = async () => JSON.parse(await readFile(profile.recordPath, 'utf8'))
  const notice = async () => JSON.parse(await readFile(paths.notice, 'utf8'))
  return {
    ...profile,
    candidateDir,
    paths,
    writeIntent,
    cutover,
    record,
    notice,
    candidate: () => candidate
  }
}

type CutoverProfile = Awaited<ReturnType<typeof createCutoverProfile>>

/** The durable state a supervisor killed mid-cutover leaves behind, with a server still holding the profile. */
async function strandCutover(
  profile: CutoverProfile,
  options: {
    committed?: boolean
    identity?: (real: OrcadCandidateProcess) => OrcadCandidateProcess
    /** Written once the snapshot exists, as a starting server writes its own state. */
    changesState?: boolean
  }
) {
  const stranded = spawn(process.execPath, ['-e', STRANDED_SERVER, profile.paths.lock], {
    stdio: 'ignore'
  })
  children.push(stranded)
  await vi.waitFor(() => expect(existsSync(profile.paths.lock)).toBe(true))
  const slotOpts = supervisedOrcadSlotOptions({ ...profile, host: HOST })
  const real = readOrcadCandidateProcess(stranded.pid!)!
  await withOrcadActivationLock(
    slotOpts,
    async (lock) => {
      const recordBefore = await readOrcadActivationRecordStrict(slotOpts)
      const now = new Date('2026-12-01T00:00:00.000Z')
      let transaction = withOrcadActivationIncumbentStopped(
        createOrcadActivationTransaction({
          transactionId: '0b6f1c57-51b3-4b7e-8f0e-3f1c2d9a7e55',
          candidateVersion: CANDIDATE,
          appVersion: '1.4.301',
          recordBefore,
          snapshotDirName: 'before-candidate',
          now
        }),
        now
      )
      const captured = await captureOrcadActivationSnapshot(slotOpts, transaction, recordBefore)
      expect(captured.state).toBe('captured')
      transaction = withOrcadActivationCandidateProcess(
        withOrcadActivationSnapshot(transaction, 'captured', now),
        options.identity?.(real) ?? real,
        now
      )
      if (options.committed && captured.state === 'captured') {
        const after = withActivatedVersion(
          recordBefore,
          CANDIDATE,
          captured.snapshot,
          now,
          '1.4.301'
        )
        transaction = withOrcadActivationCandidateReady(transaction, after, now)
        await writeOrcadActivationRecord(slotOpts, after)
      }
      await writeOrcadActivationTransaction(slotOpts, transaction)
      if (options.changesState) {
        await writeFile(join(profile.userDataPath, PROFILE_MEMBER), '{"state":"candidate"}\n')
      }
      lock.retain()
    },
    () => {
      throw new Error('fence unexpectedly held')
    }
  )
  profile.commands.length = 0
  return stranded
}

describe.skipIf(process.platform === 'win32')('supervised server cutover', () => {
  it('commits a first cutover with the base identity before the candidate serves, and collects nothing', async () => {
    const profile = await createCutoverProfile({ fromBase: true })
    const result = await profile.cutover('healthy')
    expect(result).toMatchObject({
      kind: 'activated',
      maintenance: { settled: 'activated', candidateVersion: CANDIDATE }
    })
    const committed = await profile.record()
    expect(committed).toMatchObject({
      active: CANDIDATE,
      previous: null,
      activeAppVersion: '1.4.301',
      previousBase: { orcadVersion: '0.1.0+111111111111' }
    })
    // The candidate is told to serve only once the record names it.
    await vi.waitFor(() =>
      expect(existsSync(join(profile.userDataPath, 'record-when-serving'))).toBe(true)
    )
    expect(
      JSON.parse(await readFile(join(profile.userDataPath, 'record-when-serving'), 'utf8')).active
    ).toBe(CANDIDATE)
    expect(existsSync(profile.paths.fence)).toBe(false)
    expect(existsSync(profile.paths.intent)).toBe(false)
    // Slots no record pins any more are left for the serving generation to retire.
    expect(existsSync(profile.activeDir) && existsSync(profile.previousDir)).toBe(true)
    expect(profile.commands.at(-1)).toContain(FENCED_COMMAND)
    if (result.kind !== 'activated' || !result.running) {
      throw new Error('expected a running candidate')
    }
    expect(result.running.handoff.observedExit()).toBeNull()
    result.running.handoff.release()
    await stopServeChildAndWait(result.running.child)

    // The recorded base identity is what lets a later boot leave a broken slot for the base build.
    await rm(join(profile.candidateDir, 'daemon-entry.js'))
    expect(await profile.select()).toEqual({ kind: 'base', reason: 'rolled-back' })
  })

  it('rolls an unhealthy candidate back, reports the failure for its version, and collects nothing', async () => {
    const profile = await createCutoverProfile()
    const before = await profile.record()
    const result = await profile.cutover('unhealthy')
    expect(result).toEqual({
      kind: 'rolled-back',
      maintenance: {
        transactionId: expect.any(String),
        settled: 'rolled-back',
        candidateVersion: CANDIDATE
      }
    })
    expect(await profile.record()).toEqual(before)
    expect(await profile.notice()).toMatchObject({
      failurePhase: 'install',
      targetVersion: '1.4.301',
      message: expect.stringContaining('rolled back to 1.4.300')
    })
    expect(existsSync(join(profile.userDataPath, 'record-when-serving'))).toBe(false)
    expect(profile.candidate()?.exitCode).toBe(0)
    expect(existsSync(profile.paths.fence)).toBe(false)
    expect(existsSync(profile.candidateDir)).toBe(true)
    expect(profile.commands.at(-1)).toContain(FENCED_COMMAND)
    expect(await profile.select()).toMatchObject({ kind: 'active', slot: { version: ACTIVE } })
  })

  it('puts the snapshot back over what a rejected candidate wrote while it was starting', async () => {
    const profile = await createCutoverProfile()
    const before = await profile.record()
    expect(await profile.cutover('changes-state')).toMatchObject({ kind: 'rolled-back' })
    expect(await readFile(join(profile.userDataPath, PROFILE_MEMBER), 'utf8')).toContain(
      'before-update'
    )
    expect(await profile.record()).toEqual(before)
    expect(existsSync(profile.paths.fence)).toBe(false)
  })

  it('keeps fence, journal and snapshot when the state a rejected candidate changed cannot be restored', async () => {
    const profile = await createCutoverProfile()
    const before = await profile.record()
    const result = await profile.cutover('loses-snapshot')
    const journal = JSON.parse(await readFile(profile.paths.journal, 'utf8'))
    expect(result).toMatchObject({ kind: 'fenced' })
    const reason = result.kind === 'fenced' ? result.reason : ''
    expect(reason).toContain(`candidate slot ${CANDIDATE} is stopped`)
    expect(reason).toContain(`snapshot ${journal.snapshot.dirName} are retained`)
    expect(await profile.record()).toEqual(before)
    expect(await profile.notice()).toMatchObject({ targetVersion: '1.4.301' })
    // The same refusal on every later start: nothing boots against the changed state.
    expect(await profile.select()).toMatchObject({ kind: 'blocked', retry: false })
    expect(await readFile(join(profile.userDataPath, PROFILE_MEMBER), 'utf8')).toContain(
      'candidate'
    )
  })

  it('boots the committed slot when the candidate dies while its commit is being written', async () => {
    const profile = await createCutoverProfile()
    const exited = Promise.withResolvers<void>()
    const conn = recordingTransport([], undefined, (command) =>
      profile.candidate() && command.includes('orcad-active.json') ? exited.promise : undefined
    )
    const pending = profile.cutover('exits-after-bound', { conn })
    await vi.waitFor(() => expect(profile.candidate()).toBeDefined())
    // The launcher's own exit listener was attached first, so it has seen the exit before the write resumes.
    const child = profile.candidate()!
    if (child.exitCode !== null || child.signalCode !== null) {
      exited.resolve()
    } else {
      child.once('exit', () => exited.resolve())
    }
    expect(await pending).toMatchObject({ kind: 'activated', running: null })
    expect(await profile.record()).toMatchObject({ active: CANDIDATE, previous: ACTIVE })
    expect(existsSync(profile.paths.fence)).toBe(false)
    expect(await profile.select()).toMatchObject({ kind: 'active', slot: { version: CANDIDATE } })
  })

  it('settles an operator stop during the cutover without leaving a journal behind', async () => {
    const profile = await createCutoverProfile()
    const before = await profile.record()
    const pending = profile.cutover('never-binds')
    // Armed and holding the profile, but it never reports: only the stop can end this cutover.
    await vi.waitFor(() => expect(existsSync(profile.paths.lock)).toBe(true))
    requestSupervisedServeStop()
    expect(await pending).toEqual({ kind: 'interrupted' })
    expect(await profile.record()).toEqual(before)
    expect(existsSync(profile.paths.fence)).toBe(false)
    expect(await profile.notice()).toMatchObject({ targetVersion: '1.4.301' })
  })

  it('honors an intent only from the exact server that asked and then exited cleanly', async () => {
    const profile = await createCutoverProfile()
    const before = await profile.record()
    // Ended by a signal after asking: the next server must report the failed install.
    expect(
      await profile.cutover('healthy', {
        exit: { pid: INCUMBENT_PID, code: null, signal: 'SIGKILL' }
      })
    ).toEqual({ kind: 'none' })
    expect(await profile.notice()).toMatchObject({
      targetVersion: '1.4.301',
      message: expect.stringContaining('SIGKILL')
    })
    expect(existsSync(profile.paths.intent)).toBe(false)

    // Left by an earlier server that is gone: reported, never executed by a later exit.
    await rm(profile.paths.notice)
    await profile.writeIntent()
    expect(await profile.cutover('healthy', { exit: { pid: 1, code: 0, signal: null } })).toEqual({
      kind: 'none'
    })
    expect(await profile.notice()).toMatchObject({ targetVersion: '1.4.301' })
    expect(existsSync(profile.paths.intent)).toBe(false)

    // Another server that is still alive owns its own request.
    await rm(profile.paths.notice)
    await profile.writeIntent(process.pid)
    for (const exit of [
      { pid: 1, code: 0, signal: null },
      { pid: process.pid, code: SINGLE_INSTANCE_ALREADY_RUNNING_EXIT_CODE, signal: null }
    ]) {
      expect(await profile.cutover('healthy', { exit })).toEqual({ kind: 'none' })
    }
    expect(existsSync(profile.paths.intent)).toBe(true)
    expect(existsSync(profile.paths.notice)).toBe(false)
    expect(profile.candidate()).toBeUndefined()
    expect(await profile.record()).toEqual(before)
  })
})

describe.skipIf(process.platform === 'win32')(
  'recovery after the supervisor is lost mid-cutover',
  () => {
    it('stops the journaled candidate and returns the profile to the incumbent', async () => {
      const profile = await createCutoverProfile()
      const before = await profile.record()
      const stranded = await strandCutover(profile, { changesState: true })
      expect(await profile.select()).toMatchObject({ kind: 'active', slot: { version: ACTIVE } })
      expect(await readFile(join(profile.userDataPath, PROFILE_MEMBER), 'utf8')).toContain(
        'before-update'
      )
      expect(alive(stranded.pid!)).toBe(false)
      expect(existsSync(profile.paths.lock)).toBe(false)
      expect(existsSync(profile.paths.fence)).toBe(false)
      expect(await profile.record()).toEqual(before)
    })

    it('never signals a process that only reuses the journaled pid, and keeps the fence', async () => {
      const profile = await createCutoverProfile()
      const stranded = await strandCutover(profile, {
        identity: (real) => ({
          pid: real.pid,
          startedAtMs: 1,
          linuxStartTicks: '1',
          bootId: 'another-boot'
        })
      })
      expect(await profile.select()).toMatchObject({ kind: 'blocked', retry: false })
      expect(alive(stranded.pid!)).toBe(true)
      expect(existsSync(profile.paths.journal)).toBe(true)
    })

    it('stops a committed candidate that never heard its commit, then boots the committed slot', async () => {
      const profile = await createCutoverProfile()
      const stranded = await strandCutover(profile, { committed: true })
      expect(await profile.select()).toMatchObject({ kind: 'active', slot: { version: CANDIDATE } })
      expect(alive(stranded.pid!)).toBe(false)
      expect(existsSync(profile.paths.fence)).toBe(false)
      expect(await profile.record()).toMatchObject({ active: CANDIDATE, previous: ACTIVE })
    })
  }
)
