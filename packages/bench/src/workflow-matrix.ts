import { isMark, markTime } from 'harness-world';
import type { EveClient } from './eve.ts';
import {
  BENCH_CADENCES,
  BENCH_CASES,
  type BenchCadence,
  type BenchCase,
  type BenchLane,
  type BenchModelSpan,
  type BenchToolSpan,
  expectedToolCount,
  formatBenchPrompt,
} from './fixture-contract.ts';
import { Recorder } from './recorder.ts';
import {
  bootstrapMedianCI95,
  bootstrapPairedMedianRatioCI95,
  quantile,
  type Summary,
  summarizeWithP95,
} from './stats.ts';

export type WorkflowMatrixLane = Extract<BenchLane, 'L' | 'W1' | 'W4'>;

export type ReconnectStatus = 'verified' | 'failed' | 'skipped';

export interface WorkflowMatrixSample {
  readonly round: number;
  readonly blockOrder: readonly WorkflowMatrixLane[];
  readonly lane: WorkflowMatrixLane;
  readonly caseName: BenchCase;
  readonly cadence: BenchCadence;
  readonly runId: string;
  readonly sessionId?: string;
  readonly at: string;
  readonly metrics: {
    readonly rawTtftMs?: number;
    readonly rawFirstOutputMs?: number;
    readonly rawTurnMs?: number;
    readonly providerFirstFrameMs?: number;
    readonly providerTotalMs?: number;
    readonly toolWorkMs?: number;
    readonly callerModelTtftMs?: number;
    readonly callerModelTotalMs?: number;
    /** `rawFirstOutputMs - providerFirstFrameMs` (subtracts only actual provider work). */
    readonly ttftOverheadMs?: number;
    /** `rawTurnMs - providerTotalMs - toolWorkMs` (subtracts only actual provider + tool work). */
    readonly turnOverheadMs?: number;
    /** Same-process monotonic `nextModelStartPerfMs - toolEndPerfMs` median across hops (undefined when cross-process). */
    readonly toolEndToNextModelSendP50Ms?: number;
    /** Same-process monotonic sum across all hops in the turn (undefined if any hop crossed processes). */
    readonly toolEndToNextModelSendSumMs?: number;
    /** Client-clock `(toolStart[i+1] - toolEnd[i]) - providerTotalMs[i+1]` median across hops (`tool-10`). */
    readonly toolEndToNextToolMinusModelP50Ms?: number;
    readonly toolEndToNextToolMinusModelSumMs?: number;
    readonly notReadyMs?: number;
  };
  /** Individual same-process tool-end -> next-model-send gaps (ms) observed in this turn. */
  readonly toolEndToNextModelSendGapsMs?: readonly number[];
  readonly modelCalls: number;
  readonly toolCalls: number;
  /** Distinct Vercel Workflow step IDs observed in this turn (0 for local `L`). */
  readonly workflowSteps: number;
  /** Distinct `(workflowStepId, workflowAttempt)` step retries with `attempt > 1`. */
  readonly retriedSteps: number;
  /** Total model calls that ran inside a retried step (`attempt > 1`). */
  readonly replayedModelCalls: number;
  /** Per-step retry evidence separating step retries from calls re-executed within each retried step. */
  readonly stepRetryDetails: readonly {
    readonly stepId: string;
    readonly maxAttempt: number;
    readonly callsInRetriedStep: number;
  }[];
  readonly callerProcessNonces: readonly string[];
  readonly fixtureProcessNonces: readonly string[];
  readonly warmHit: boolean;
  readonly reconnectStatus: ReconnectStatus;
  /** Strictly `true` only when `reconnectStatus === 'verified'` (never when skipped). */
  readonly reconnectVerified: boolean;
  readonly retries: number;
  readonly timedOut: boolean;
  readonly error?: string;
}

export interface WorkflowMatrixCellSummary {
  readonly lane: WorkflowMatrixLane;
  readonly caseName: BenchCase;
  readonly cadence: BenchCadence;
  readonly n: number;
  readonly ok: number;
  readonly failures: number;
  readonly retries: number;
  readonly timeouts: number;
  readonly warmHits: number;
  readonly uniqueCallerNonces: number;
  readonly uniqueFixtureNonces: number;
  readonly reconnectVerifiedCount: number;
  readonly reconnectFailedCount: number;
  readonly reconnectSkippedCount: number;
  readonly workflowStepsP50: number;
  readonly workflowStepsMax: number;
  readonly totalRetriedSteps: number;
  readonly totalReplayedModelCalls: number;
  /** Stats across all successful samples (warm + cold). */
  readonly stats: Record<string, Summary>;
  /** Stats restricted strictly to warm successful samples (`warmHit === true`). */
  readonly warmStats: Record<string, Summary>;
}

export interface PairedBootstrapDiff {
  readonly caseName: BenchCase;
  readonly cadence: BenchCadence;
  readonly metric: string;
  readonly target: WorkflowMatrixLane;
  readonly baseline: WorkflowMatrixLane;
  readonly pairedN: number;
  readonly diffP50Ms: number;
  readonly diffCi95Ms: { readonly lo: number; readonly hi: number };
  readonly ratio?: { readonly ratio: number; readonly lo: number; readonly hi: number };
}

export type GateCheckStatus = 'pass' | 'fail' | 'insufficient_data';

export interface WorkflowMatrixGateCheck {
  readonly lane: 'W1' | 'W4';
  readonly status: GateCheckStatus;
  readonly meetsAllWarmTargets: boolean;
  readonly checks: readonly {
    readonly name: string;
    readonly measured: string;
    readonly target: string;
    readonly status: GateCheckStatus;
    readonly pass: boolean;
  }[];
}

export interface WorkflowMatrixReport {
  readonly schema: 'durable-harness-workflow-matrix-v1';
  readonly fixtureOnly: true;
  readonly matrix: 'workflow';
  readonly meta: {
    readonly startedAt: string;
    readonly finishedAt: string;
    readonly runner: string;
    readonly seed: number;
    readonly n: number;
    readonly warmup: number;
    readonly lanes: readonly WorkflowMatrixLane[];
    readonly cases: readonly BenchCase[];
    readonly cadences: readonly BenchCadence[];
    readonly origin?: string;
    readonly fixtureOrigin?: string;
    readonly laneOrigins?: Partial<Record<WorkflowMatrixLane, { readonly origin: string; readonly prefix?: string; readonly agentName?: string; readonly model?: string }>>;
    readonly deploymentId?: string | null;
    readonly sha?: string | null;
    readonly region?: string | null;
    readonly eveVersion?: string | null;
    readonly rttMs?: { readonly p50: number; readonly p90: number; readonly p95?: number };
    readonly note?: string;
  };
  readonly summaries: readonly WorkflowMatrixCellSummary[];
  readonly paired: readonly PairedBootstrapDiff[];
  readonly stopRule1: readonly WorkflowMatrixGateCheck[];
  readonly samples: readonly WorkflowMatrixSample[];
}

export interface WorkflowMatrixOptions {
  readonly lanes?: readonly WorkflowMatrixLane[];
  readonly cases?: readonly BenchCase[];
  readonly cadences?: readonly BenchCadence[];
  readonly n?: number;
  readonly warmup?: number;
  readonly seed?: number;
  readonly pauseMs?: number;
  readonly sampleTimeoutMs?: number;
  readonly verifyReconnect?: boolean;
  readonly clients: Partial<Record<WorkflowMatrixLane, EveClient>>;
  readonly meta?: Partial<WorkflowMatrixReport['meta']>;
  readonly onProgress?: (info: {
    readonly warmup: boolean;
    readonly round: number;
    readonly totalRounds: number;
    readonly sample: WorkflowMatrixSample;
  }) => void;
}

const sleep = (ms: number) => new Promise<void>((resolve) => setTimeout(resolve, ms));
const round3 = (n: number) => Math.round(n * 1000) / 1000;

function seededRng(seed: number) {
  let x = seed >>> 0 || 1;
  return () => {
    x ^= x << 13;
    x ^= x >>> 17;
    x ^= x << 5;
    return (x >>> 0) / 4294967296;
  };
}

function shuffled<T>(items: readonly T[], rand: () => number): T[] {
  const out = [...items];
  for (let i = out.length - 1; i > 0; i--) {
    const j = Math.floor(rand() * (i + 1));
    [out[i], out[j]] = [out[j]!, out[i]!];
  }
  return out;
}

const isText = (e: any) => e?.type === 'text';
const isToolStart = (e: any) => e?.type === 'tool_start';
const isToolEnd = (e: any) => e?.type === 'tool_end';
const isIdle = (e: any) => isMark(e) && e.name === 'idle';

function withDeadline<T>(promise: Promise<T>, remainingMs: number, what: string): Promise<T> {
  if (remainingMs <= 0) return Promise.reject(new Error(`timed out waiting for ${what}`));
  return new Promise<T>((resolve, reject) => {
    const timer = setTimeout(() => reject(new Error(`timed out waiting for ${what}`)), remainingMs);
    promise.then(
      (v) => {
        clearTimeout(timer);
        resolve(v);
      },
      (err) => {
        clearTimeout(timer);
        reject(err);
      }
    );
  });
}

async function runSingleSample(args: {
  client: EveClient;
  lane: WorkflowMatrixLane;
  caseName: BenchCase;
  cadence: BenchCadence;
  round: number;
  blockOrder: readonly WorkflowMatrixLane[];
  timeoutMs: number;
  verifyReconnect: boolean;
  seenCallerNonces: Set<string>;
}): Promise<WorkflowMatrixSample> {
  const runId = `${args.lane.toLowerCase()}_${args.caseName}_${args.cadence}_r${args.round}_${globalThis.crypto.randomUUID().slice(0, 8)}`;
  const prompt = formatBenchPrompt({ runId, caseName: args.caseName, cadence: args.cadence });
  const at = new Date().toISOString();
  const sampleDeadline = performance.now() + args.timeoutMs;
  const remaining = () => Math.max(0, Math.ceil(sampleDeadline - performance.now()));
  let sessionId: string | undefined;
  let retries = 0;
  let timedOut = false;

  let rec: Recorder | undefined;
  try {
    sessionId = await withDeadline(args.client.start('eve'), remaining(), 'session start');
    rec = new Recorder(args.client, sessionId);
    await withDeadline(rec.ready, remaining(), 'stream ready');

    const from = rec.cursor;
    const sentAt = markTime();
    const receipt = await withDeadline(args.client.send(sessionId, prompt, 'prompt'), remaining(), 'prompt send');
    const notReadyMs = receipt?.notReadyMs ?? 0;
    const notReadyRetries = receipt?.notReadyRetries ?? (notReadyMs > 0 ? 1 : 0);
    retries += notReadyRetries;
    const t0 = sentAt + notReadyMs;

    const firstOutput = await rec.waitFor((e) => isText(e) || isToolStart(e), {
      from,
      timeoutMs: Math.max(1, remaining()),
      what: 'first output',
    });
    const idle = await rec.waitFor(isIdle, {
      from: firstOutput.index,
      timeoutMs: Math.max(1, remaining()),
      what: 'turn completion (idle)',
    });

    const firstText = rec.find(isText, from);
    const modelSpans = rec
      .all((e) => e?.type === 'bench_model_span', from)
      .filter((s) => s.index <= idle.index)
      .map((s) => s.event.span as BenchModelSpan);
    const toolSpans = rec
      .all((e) => e?.type === 'bench_tool_span', from)
      .filter((s) => s.index <= idle.index)
      .map((s) => s.event.span as BenchToolSpan);
    const toolStarts = rec.all(isToolStart, from).filter((s) => s.index <= idle.index);
    const toolEnds = rec.all(isToolEnd, from).filter((s) => s.index <= idle.index);

    const expectedTools = expectedToolCount(args.caseName);
    if (toolSpans.length !== expectedTools) {
      throw new Error(`Expected ${expectedTools} tool calls for ${args.caseName}, observed ${toolSpans.length}`);
    }
    if (modelSpans.length !== expectedTools + 1) {
      throw new Error(`Expected ${expectedTools + 1} correlated model spans for ${args.caseName}, observed ${modelSpans.length}`);
    }
    for (let idx = 0; idx < modelSpans.length; idx++) {
      const s = modelSpans[idx]!;
      if (
        s.runId !== runId ||
        s.lane !== args.lane ||
        s.caseName !== args.caseName ||
        s.cadence !== args.cadence ||
        s.callIndex !== idx
      ) {
        throw new Error(
          `Model span correlation mismatch at index ${idx}: expected run=${runId} lane=${args.lane} case=${args.caseName} cadence=${args.cadence} call=${idx}, got run=${s.runId} lane=${s.lane} case=${s.caseName} cadence=${s.cadence} call=${s.callIndex}`
        );
      }
    }

    const rawFirstOutputMs = round3(firstOutput.at - t0);
    const rawTtftMs = firstText ? round3(firstText.at - t0) : undefined;
    const rawTurnMs = round3(idle.at - t0);

    const firstSpan = modelSpans[0]!;
    const providerFirstFrameMs = firstSpan.providerFirstFrameMs;
    const providerTotalMs = round3(modelSpans.reduce((acc, s) => acc + s.providerTotalMs, 0));
    const toolWorkMs = round3(toolSpans.reduce((acc, s) => acc + s.toolMs, 0));
    const callerModelTtftMs = firstSpan.callerFirstFrameMs;
    const callerModelTotalMs = round3(modelSpans.reduce((acc, s) => acc + s.callerTotalMs, 0));

    // Subtract ONLY actual provider + tool work on the critical path.
    // For `chat`, first text streams at `providerFirstFrameMs`; for tool cases,
    // `actions.requested` (`tool_start`) is emitted once the first model call
    // completes (`providerTotalMs`).
    const firstOutputProviderWorkMs = args.caseName === 'chat' ? firstSpan.providerFirstFrameMs : firstSpan.providerTotalMs;
    const ttftOverheadMs = round3((args.caseName === 'chat' && rawTtftMs !== undefined ? rawTtftMs : rawFirstOutputMs) - firstOutputProviderWorkMs);
    const turnOverheadMs = round3(rawTurnMs - providerTotalMs - toolWorkMs);

    // Same-process monotonic tool-end -> next-model-send gaps (never subtract unsynchronized clocks).
    const sameProcGaps: number[] = [];
    let allSameProc = toolSpans.length > 0;
    for (let i = 0; i < toolSpans.length; i++) {
      const tool = toolSpans[i]!;
      const nextModel = modelSpans[i + 1];
      if (nextModel && tool.toolProcessNonce === nextModel.callerProcessNonce) {
        const gap = nextModel.callerStartPerfMs - tool.toolEndPerfMs;
        if (gap >= 0) sameProcGaps.push(round3(gap));
        else allSameProc = false;
      } else {
        allSameProc = false;
      }
    }

    // Tool-end -> next-tool-start minus model work (client monotonic clock minus fixture monotonic work).
    const toolToToolMinusModel: number[] = [];
    for (let i = 0; i < toolEnds.length - 1 && i + 1 < toolStarts.length && i + 1 < modelSpans.length; i++) {
      const clientDelta = toolStarts[i + 1]!.at - toolEnds[i]!.at;
      const modelWork = modelSpans[i + 1]!.providerTotalMs;
      toolToToolMinusModel.push(round3(clientDelta - modelWork));
    }

    const callerProcessNonces = [...new Set(modelSpans.map((s) => s.callerProcessNonce))];
    const fixtureProcessNonces = [...new Set(modelSpans.map((s) => s.fixtureProcessNonce))];
    const warmHit = callerProcessNonces.length > 0 && callerProcessNonces.every((n) => args.seenCallerNonces.has(n));
    for (const n of callerProcessNonces) args.seenCallerNonces.add(n);

    const stepIds = new Set(modelSpans.map((s) => s.workflowStepId).filter((id): id is string => typeof id === 'string' && id.length > 0));
    const retriedStepAttempts = new Set<string>();
    const retriedByStep = new Map<string, { maxAttempt: number; callsInRetriedStep: number }>();
    let replayedModelCalls = 0;
    for (const s of modelSpans) {
      if (typeof s.workflowAttempt === 'number' && s.workflowAttempt > 1) {
        replayedModelCalls++;
        const sid = s.workflowStepId && s.workflowStepId.length > 0 ? s.workflowStepId : `unknown_step_${s.callIndex}`;
        retriedStepAttempts.add(`${sid}#${s.workflowAttempt}`);
        const prev = retriedByStep.get(sid);
        retriedByStep.set(sid, {
          maxAttempt: Math.max(prev?.maxAttempt ?? 0, s.workflowAttempt),
          callsInRetriedStep: (prev?.callsInRetriedStep ?? 0) + 1,
        });
      }
    }
    const retriedSteps = retriedStepAttempts.size;
    const stepRetryDetails = [...retriedByStep.entries()].map(([stepId, info]) => ({
      stepId,
      maxAttempt: info.maxAttempt,
      callsInRetriedStep: info.callsInRetriedStep,
    }));

    let reconnectStatus: ReconnectStatus = 'skipped';
    if (args.verifyReconnect && args.client.verifyReconnect) {
      const ok = await withDeadline(args.client.verifyReconnect(sessionId, Math.max(1, remaining())), remaining(), 'reconnect verification');
      reconnectStatus = ok ? 'verified' : 'failed';
    }
    const reconnectVerified = reconnectStatus === 'verified';

    const sortedSameProc = [...sameProcGaps].sort((a, b) => a - b);
    const sortedToolToTool = [...toolToToolMinusModel].sort((a, b) => a - b);

    return {
      round: args.round,
      blockOrder: args.blockOrder,
      lane: args.lane,
      caseName: args.caseName,
      cadence: args.cadence,
      runId,
      sessionId,
      at,
      metrics: {
        rawTtftMs,
        rawFirstOutputMs,
        rawTurnMs,
        providerFirstFrameMs,
        providerTotalMs,
        toolWorkMs,
        callerModelTtftMs,
        callerModelTotalMs,
        ttftOverheadMs,
        turnOverheadMs,
        ...(sortedSameProc.length > 0
          ? {
              toolEndToNextModelSendP50Ms: round3(quantile(sortedSameProc, 0.5)),
              ...(allSameProc ? { toolEndToNextModelSendSumMs: round3(sameProcGaps.reduce((a, b) => a + b, 0)) } : {}),
            }
          : {}),
        ...(sortedToolToTool.length > 0
          ? {
              toolEndToNextToolMinusModelP50Ms: round3(quantile(sortedToolToTool, 0.5)),
              toolEndToNextToolMinusModelSumMs: round3(toolToToolMinusModel.reduce((a, b) => a + b, 0)),
            }
          : {}),
        ...(args.lane !== 'L' ? { notReadyMs } : {}),
      },
      ...(sameProcGaps.length > 0 ? { toolEndToNextModelSendGapsMs: sameProcGaps.map(round3) } : {}),
      modelCalls: modelSpans.length,
      toolCalls: toolSpans.length,
      workflowSteps: stepIds.size,
      retriedSteps,
      replayedModelCalls,
      stepRetryDetails,
      callerProcessNonces,
      fixtureProcessNonces,
      warmHit,
      reconnectStatus,
      reconnectVerified,
      retries,
      timedOut: false,
    };
  } catch (err) {
    const msg = err instanceof Error ? err.message : String(err);
    if (/timed out/i.test(msg)) timedOut = true;
    return {
      round: args.round,
      blockOrder: args.blockOrder,
      lane: args.lane,
      caseName: args.caseName,
      cadence: args.cadence,
      runId,
      sessionId,
      at,
      metrics: {},
      modelCalls: 0,
      toolCalls: 0,
      workflowSteps: 0,
      retriedSteps: 0,
      replayedModelCalls: 0,
      stepRetryDetails: [],
      callerProcessNonces: [],
      fixtureProcessNonces: [],
      warmHit: false,
      reconnectStatus: args.verifyReconnect ? 'failed' : 'skipped',
      reconnectVerified: false,
      retries,
      timedOut,
      error: msg,
    };
  } finally {
    rec?.close();
  }
}

export async function runWorkflowMatrix(options: WorkflowMatrixOptions): Promise<WorkflowMatrixReport> {
  const lanes: WorkflowMatrixLane[] = [...(options.lanes ?? (['L', 'W1', 'W4'] as const))];
  const cases: BenchCase[] = [...(options.cases ?? BENCH_CASES)];
  const cadences: BenchCadence[] = [...(options.cadences ?? BENCH_CADENCES)];
  const n = options.n ?? 20;
  const warmup = options.warmup ?? 2;
  const seed = options.seed ?? 20261227;
  const pauseMs = options.pauseMs ?? 150;
  const timeoutMs = options.sampleTimeoutMs ?? 90_000;
  const verifyReconnect = options.verifyReconnect ?? true;

  for (const lane of lanes) {
    if (!options.clients[lane]) {
      throw new Error(`Missing bench client for lane ${lane}`);
    }
  }

  const startedAt = new Date().toISOString();
  const rand = seededRng(seed);
  const seenCallerNoncesByLane = new Map<WorkflowMatrixLane, Set<string>>(lanes.map((l) => [l, new Set()]));
  const samples: WorkflowMatrixSample[] = [];

  for (const cadence of cadences) {
    for (const caseName of cases) {
      for (let round = -warmup; round < n; round++) {
        const order = shuffled(lanes, rand);
        for (const lane of order) {
          const sample = await runSingleSample({
            client: options.clients[lane]!,
            lane,
            caseName,
            cadence,
            round,
            blockOrder: order,
            timeoutMs,
            verifyReconnect,
            seenCallerNonces: seenCallerNoncesByLane.get(lane)!,
          });
          options.onProgress?.({ warmup: round < 0, round, totalRounds: n, sample });
          if (round >= 0) samples.push(sample);
          if (pauseMs > 0) await sleep(pauseMs);
        }
      }
    }
  }

  const summaries: WorkflowMatrixCellSummary[] = [];
  for (const cadence of cadences) {
    for (const caseName of cases) {
      for (const lane of lanes) {
        const cellSamples = samples.filter((s) => s.cadence === cadence && s.caseName === caseName && s.lane === lane);
        const okSamples = cellSamples.filter((s) => !s.error);
        const warmOkSamples = okSamples.filter((s) => s.warmHit);
        const summarizeMetricMap = (subset: readonly WorkflowMatrixSample[]) => {
          const metricKeys = [...new Set(subset.flatMap((s) => Object.keys(s.metrics)))];
          const out: Record<string, Summary> = {};
          for (const key of metricKeys) {
            const vals = subset
              .map((s) => (s.metrics as Record<string, number | undefined>)[key])
              .filter((v): v is number => typeof v === 'number' && Number.isFinite(v));
            const sum = summarizeWithP95(vals);
            if (sum) out[key] = sum;
          }
          const individualGaps = subset
            .flatMap((s) => s.toolEndToNextModelSendGapsMs ?? [])
            .filter((v): v is number => typeof v === 'number' && Number.isFinite(v));
          const gapSum = summarizeWithP95(individualGaps);
          if (gapSum) out.toolEndToNextModelSendGapMs = gapSum;
          return out;
        };
        const stats = summarizeMetricMap(okSamples);
        const warmStats = summarizeMetricMap(warmOkSamples);
        const stepsSorted = okSamples.map((s) => s.workflowSteps).sort((a, b) => a - b);
        summaries.push({
          lane,
          caseName,
          cadence,
          n: cellSamples.length,
          ok: okSamples.length,
          failures: cellSamples.length - okSamples.length,
          retries: cellSamples.reduce((a, s) => a + s.retries, 0),
          timeouts: cellSamples.filter((s) => s.timedOut).length,
          warmHits: warmOkSamples.length,
          uniqueCallerNonces: new Set(okSamples.flatMap((s) => s.callerProcessNonces)).size,
          uniqueFixtureNonces: new Set(okSamples.flatMap((s) => s.fixtureProcessNonces)).size,
          reconnectVerifiedCount: cellSamples.filter((s) => s.reconnectStatus === 'verified').length,
          reconnectFailedCount: cellSamples.filter((s) => s.reconnectStatus === 'failed').length,
          reconnectSkippedCount: cellSamples.filter((s) => s.reconnectStatus === 'skipped').length,
          workflowStepsP50: stepsSorted.length ? Math.round(quantile(stepsSorted, 0.5)) : 0,
          workflowStepsMax: stepsSorted.length ? stepsSorted.at(-1)! : 0,
          totalRetriedSteps: okSamples.reduce((a, s) => a + s.retriedSteps, 0),
          totalReplayedModelCalls: okSamples.reduce((a, s) => a + s.replayedModelCalls, 0),
          stats,
          warmStats,
        });
      }
    }
  }

  // Paired 95% bootstrap CIs across matched warm rounds (excludes cold boots).
  const paired: PairedBootstrapDiff[] = [];
  const pairSpecs: readonly [WorkflowMatrixLane, WorkflowMatrixLane][] = [
    ['W1', 'L'],
    ['W4', 'L'],
    ['W4', 'W1'],
  ];
  const pairMetrics = ['rawTtftMs', 'ttftOverheadMs', 'turnOverheadMs', 'toolEndToNextModelSendP50Ms', 'toolEndToNextToolMinusModelP50Ms'] as const;

  for (const cadence of cadences) {
    for (const caseName of cases) {
      for (const [target, baseline] of pairSpecs) {
        if (!lanes.includes(target) || !lanes.includes(baseline)) continue;
        for (const metric of pairMetrics) {
          const pairs: [number, number][] = [];
          const diffs: number[] = [];
          for (let r = 0; r < n; r++) {
            const a = samples.find((s) => s.cadence === cadence && s.caseName === caseName && s.round === r && s.lane === target && !s.error && s.warmHit);
            const b = samples.find((s) => s.cadence === cadence && s.caseName === caseName && s.round === r && s.lane === baseline && !s.error && s.warmHit);
            const va = (a?.metrics as Record<string, number | undefined> | undefined)?.[metric];
            const vb = (b?.metrics as Record<string, number | undefined> | undefined)?.[metric];
            if (typeof va === 'number' && typeof vb === 'number' && Number.isFinite(va) && Number.isFinite(vb)) {
              pairs.push([va, vb]);
              diffs.push(va - vb);
            }
          }
          if (diffs.length === 0) continue;
          const ci = bootstrapMedianCI95(diffs);
          if (!ci) continue;
          const ratio = bootstrapPairedMedianRatioCI95(pairs);
          paired.push({
            caseName,
            cadence,
            metric,
            target,
            baseline,
            pairedN: diffs.length,
            diffP50Ms: Math.round(ci.median),
            diffCi95Ms: { lo: Math.round(ci.lo), hi: Math.round(ci.hi) },
            ...(ratio ? { ratio } : {}),
          });
        }
      }
    }
  }

  // Evaluate Phase 0 Stop Rule 1: require complete warm evidence for EVERY
  // required case (chat, tool-1, tool-10) and cadence; never drop a missing or
  // all-cold/timed-out check.
  const stopRule1: WorkflowMatrixGateCheck[] = [];
  for (const lane of ['W1', 'W4'] as const) {
    if (!lanes.includes(lane)) continue;
    const checks: { name: string; measured: string; target: string; status: GateCheckStatus; pass: boolean }[] = [];
    for (const cadence of BENCH_CADENCES) {
      // 1. chat warm first text above L (p50 <= 50 ms, p95 <= 100 ms)
      const chatPaired = paired.find((p) => p.cadence === cadence && p.caseName === 'chat' && p.metric === 'rawTtftMs' && p.target === lane && p.baseline === 'L');
      const chatSummary = summaries.find((s) => s.cadence === cadence && s.caseName === 'chat' && s.lane === lane);
      const chatL = summaries.find((s) => s.cadence === cadence && s.caseName === 'chat' && s.lane === 'L');
      if (chatPaired && chatSummary?.warmStats.rawTtftMs && chatL?.warmStats.rawTtftMs) {
        const p95AboveL = (chatSummary.warmStats.rawTtftMs.p95 ?? chatSummary.warmStats.rawTtftMs.p90) - (chatL.warmStats.rawTtftMs.p95 ?? chatL.warmStats.rawTtftMs.p90);
        const pass = chatPaired.diffP50Ms <= 50 && p95AboveL <= 100;
        checks.push({
          name: `chat/${cadence} warm first text above L`,
          measured: `p50 +${chatPaired.diffP50Ms} ms (95% CI ${chatPaired.diffCi95Ms.lo}..${chatPaired.diffCi95Ms.hi}, warm n=${chatPaired.pairedN}), p95 +${p95AboveL} ms`,
          target: 'p50 ≤ 50 ms, p95 ≤ 100 ms',
          status: pass ? 'pass' : 'fail',
          pass,
        });
      } else {
        checks.push({
          name: `chat/${cadence} warm first text above L`,
          measured: `insufficient warm data (${lane} warm=${chatSummary?.warmHits ?? 0}, L warm=${chatL?.warmHits ?? 0}, pairedWarm=${chatPaired?.pairedN ?? 0})`,
          target: 'p50 ≤ 50 ms, p95 ≤ 100 ms',
          status: 'insufficient_data',
          pass: false,
        });
      }

      // 2. tool-1 warm saved overhead (p50 <= 200 ms, p95 <= 400 ms)
      const tool1 = summaries.find((s) => s.cadence === cadence && s.caseName === 'tool-1' && s.lane === lane);
      if (tool1?.warmStats.turnOverheadMs) {
        const p50 = tool1.warmStats.turnOverheadMs.p50;
        const p95 = tool1.warmStats.turnOverheadMs.p95 ?? tool1.warmStats.turnOverheadMs.p90;
        const pass = p50 <= 200 && p95 <= 400;
        checks.push({
          name: `tool-1/${cadence} warm saved overhead`,
          measured: `p50 ${p50} ms, p95 ${p95} ms (warm n=${tool1.warmHits})`,
          target: 'p50 ≤ 200 ms, p95 ≤ 400 ms',
          status: pass ? 'pass' : 'fail',
          pass,
        });
      } else {
        checks.push({
          name: `tool-1/${cadence} warm saved overhead`,
          measured: `insufficient warm data (${lane} warm=${tool1?.warmHits ?? 0}, ok=${tool1?.ok ?? 0}, failures=${tool1?.failures ?? 0})`,
          target: 'p50 ≤ 200 ms, p95 ≤ 400 ms',
          status: 'insufficient_data',
          pass: false,
        });
      }

      // 3. tool-10 warm individual tool-end to next-model send gaps (p50 <= 10 ms, p95 <= 25 ms)
      const tool10 = summaries.find((s) => s.cadence === cadence && s.caseName === 'tool-10' && s.lane === lane);
      if (tool10?.warmStats.toolEndToNextModelSendGapMs) {
        const p50 = tool10.warmStats.toolEndToNextModelSendGapMs.p50;
        const p95 = tool10.warmStats.toolEndToNextModelSendGapMs.p95 ?? tool10.warmStats.toolEndToNextModelSendGapMs.p90;
        const pass = p50 <= 10 && p95 <= 25;
        checks.push({
          name: `tool-10/${cadence} tool-end to next-model send`,
          measured: `p50 ${p50} ms, p95 ${p95} ms (warm gaps n=${tool10.warmStats.toolEndToNextModelSendGapMs.n})`,
          target: 'p50 ≤ 10 ms, p95 ≤ 25 ms',
          status: pass ? 'pass' : 'fail',
          pass,
        });
      } else {
        checks.push({
          name: `tool-10/${cadence} tool-end to next-model send`,
          measured: `insufficient warm same-process data (${lane} warm=${tool10?.warmHits ?? 0}, ok=${tool10?.ok ?? 0}, failures=${tool10?.failures ?? 0})`,
          target: 'p50 ≤ 10 ms, p95 ≤ 25 ms',
          status: 'insufficient_data',
          pass: false,
        });
      }

      // 4. tool-10 warm ten-gap summed tool-end to next-model send (p50 <= 100 ms)
      if (tool10?.warmStats.toolEndToNextModelSendSumMs) {
        const p50 = tool10.warmStats.toolEndToNextModelSendSumMs.p50;
        const pass = p50 <= 100;
        checks.push({
          name: `tool-10/${cadence} ten-gap summed tool-end to next-model`,
          measured: `p50 ${p50} ms (warm n=${tool10.warmStats.toolEndToNextModelSendSumMs.n})`,
          target: 'p50 ≤ 100 ms',
          status: pass ? 'pass' : 'fail',
          pass,
        });
      } else {
        checks.push({
          name: `tool-10/${cadence} ten-gap summed tool-end to next-model`,
          measured: `insufficient warm same-process data (${lane} warm=${tool10?.warmHits ?? 0}, ok=${tool10?.ok ?? 0})`,
          target: 'p50 ≤ 100 ms',
          status: 'insufficient_data',
          pass: false,
        });
      }

      // 5. tool-10 warm tool-end to next-tool minus model (p50 <= 25 ms)
      if (tool10?.warmStats.toolEndToNextToolMinusModelP50Ms) {
        const p50 = tool10.warmStats.toolEndToNextToolMinusModelP50Ms.p50;
        const pass = p50 <= 25;
        checks.push({
          name: `tool-10/${cadence} tool-end to next-tool minus model`,
          measured: `p50 ${p50} ms (warm n=${tool10.warmHits})`,
          target: 'p50 ≤ 25 ms',
          status: pass ? 'pass' : 'fail',
          pass,
        });
      } else {
        checks.push({
          name: `tool-10/${cadence} tool-end to next-tool minus model`,
          measured: `insufficient warm data (${lane} warm=${tool10?.warmHits ?? 0}, ok=${tool10?.ok ?? 0}, failures=${tool10?.failures ?? 0})`,
          target: 'p50 ≤ 25 ms',
          status: 'insufficient_data',
          pass: false,
        });
      }
    }

    // 6. Recoverable terminal event verification across all scheduled samples for this lane.
    const laneCells = summaries.filter((s) => s.lane === lane);
    const totalScheduled = laneCells.reduce((a, c) => a + c.n, 0);
    const totalVerified = laneCells.reduce((a, c) => a + c.reconnectVerifiedCount, 0);
    const totalFailed = laneCells.reduce((a, c) => a + c.reconnectFailedCount, 0);
    const totalSkipped = laneCells.reduce((a, c) => a + c.reconnectSkippedCount, 0);
    if (totalFailed > 0) {
      checks.push({
        name: 'durable reconnect recovery',
        measured: `failed=${totalFailed}, verified=${totalVerified}/${totalScheduled}, skipped=${totalSkipped}`,
        target: '100% verified (0 failed, 0 skipped)',
        status: 'fail',
        pass: false,
      });
    } else if (totalScheduled === 0 || totalSkipped > 0 || totalVerified < totalScheduled) {
      checks.push({
        name: 'durable reconnect recovery',
        measured: `insufficient recovery proof (verified=${totalVerified}/${totalScheduled}, skipped=${totalSkipped})`,
        target: '100% verified (0 failed, 0 skipped)',
        status: 'insufficient_data',
        pass: false,
      });
    } else {
      checks.push({
        name: 'durable reconnect recovery',
        measured: `verified=${totalVerified}/${totalScheduled}`,
        target: '100% verified (0 failed, 0 skipped)',
        status: 'pass',
        pass: true,
      });
    }

    const hasFail = checks.some((c) => c.status === 'fail');
    const hasInsufficient = checks.some((c) => c.status === 'insufficient_data');
    const status: GateCheckStatus = hasFail ? 'fail' : hasInsufficient ? 'insufficient_data' : 'pass';
    stopRule1.push({
      lane,
      status,
      meetsAllWarmTargets: status === 'pass',
      checks,
    });
  }

  return {
    schema: 'durable-harness-workflow-matrix-v1',
    fixtureOnly: true,
    matrix: 'workflow',
    meta: {
      startedAt,
      finishedAt: new Date().toISOString(),
      runner: options.meta?.runner ?? 'scripts/bench.mjs --fixture-only --matrix workflow',
      seed,
      n,
      warmup,
      lanes,
      cases,
      cadences,
      ...options.meta,
    },
    summaries,
    paired,
    stopRule1,
    samples,
  };
}

export function formatWorkflowMatrixReport(report: WorkflowMatrixReport): string {
  const lines: string[] = [];
  const m = report.meta;
  lines.push(
    `durable-harness workflow matrix (fixture-only) · ${m.startedAt}` +
      (m.deploymentId ? ` · ${m.deploymentId}` : '') +
      (m.sha ? ` · ${m.sha.slice(0, 7)}` : '') +
      (m.region ? ` · ${m.region}` : '')
  );
  lines.push(
    `lanes=${m.lanes.join(',')} · cases=${m.cases.join(',')} · cadences=${m.cadences.join(',')} · n=${m.n} (+${m.warmup} warmup) · seed=${m.seed}` +
      (m.rttMs ? ` · RTT p50 ${m.rttMs.p50} ms` : '')
  );

  for (const cadence of m.cadences) {
    for (const caseName of m.cases) {
      const rows = report.summaries.filter((s) => s.cadence === cadence && s.caseName === caseName);
      if (!rows.length) continue;
      lines.push('', `## ${caseName} (${cadence})`);
      const header = ['lane', 'ok/n', 'warm', 'steps', 'stepRetries/replayed', 'rawTtft p50/p95', 'ttftOvh p50/p95', 'turnOvh p50/p95', 'gapModel p50', 'gapTool p50'];
      const fmt = (s?: Summary) => (s ? `${s.p50}/${s.p95 ?? s.p90}` : '–');
      const table = rows.map((r) => [
        r.lane,
        `${r.ok}/${r.n}${r.failures ? ` (${r.failures} err)` : ''}`,
        `${r.warmHits}/${r.ok} (${r.uniqueCallerNonces}p)`,
        r.lane === 'L' ? '–' : `${r.workflowStepsP50} (max ${r.workflowStepsMax})`,
        `${r.totalRetriedSteps}/${r.totalReplayedModelCalls}`,
        fmt(r.warmStats.rawTtftMs ?? r.stats.rawTtftMs),
        fmt(r.warmStats.ttftOverheadMs ?? r.stats.ttftOverheadMs),
        fmt(r.warmStats.turnOverheadMs ?? r.stats.turnOverheadMs),
        (r.warmStats.toolEndToNextModelSendP50Ms ?? r.stats.toolEndToNextModelSendP50Ms) ? `${(r.warmStats.toolEndToNextModelSendP50Ms ?? r.stats.toolEndToNextModelSendP50Ms)!.p50}` : '–',
        (r.warmStats.toolEndToNextToolMinusModelP50Ms ?? r.stats.toolEndToNextToolMinusModelP50Ms) ? `${(r.warmStats.toolEndToNextToolMinusModelP50Ms ?? r.stats.toolEndToNextToolMinusModelP50Ms)!.p50}` : '–',
      ]);
      lines.push(...renderTable([header, ...table]));
    }
  }

  if (report.paired.length) {
    lines.push('', '## paired 95% bootstrap CI (target - baseline, ms)');
    const header = ['case', 'cadence', 'metric', 'pair', 'n', 'diff p50', '95% CI', 'ratio (95% CI)'];
    const table = report.paired.map((p) => [
      p.caseName,
      p.cadence,
      p.metric,
      `${p.target} - ${p.baseline}`,
      String(p.pairedN),
      `${p.diffP50Ms >= 0 ? '+' : ''}${p.diffP50Ms}`,
      `${p.diffCi95Ms.lo}..${p.diffCi95Ms.hi}`,
      p.ratio ? `${p.ratio.ratio}x (${p.ratio.lo}..${p.ratio.hi})` : '–',
    ]);
    lines.push(...renderTable([header, ...table]));
  }

  if (report.stopRule1.length) {
    lines.push('', '## Phase 0 Stop Rule 1');
    for (const g of report.stopRule1) {
      const verdict =
        g.status === 'pass'
          ? 'MEETS ALL WARM TARGETS (stop before porting)'
          : g.status === 'insufficient_data'
            ? 'INSUFFICIENT WARM DATA (cannot recommend stopping)'
            : 'DOES NOT MEET ALL WARM TARGETS (proceed to Node/TSE actors)';
      lines.push(`${g.lane}: ${verdict}`);
      for (const c of g.checks) {
        const badge = c.status === 'pass' ? 'PASS' : c.status === 'insufficient_data' ? 'INSUFFICIENT_DATA' : 'FAIL';
        lines.push(`  [${badge}] ${c.name}: ${c.measured} (target: ${c.target})`);
      }
    }
  }

  return lines.join('\n');
}

function renderTable(rows: string[][]): string[] {
  const widths = rows[0]!.map((_, i) => Math.max(...rows.map((r) => (r[i] ?? '').length)));
  return rows.map((r) => r.map((c, i) => (c ?? '').padEnd(widths[i]!)).join('  ').trimEnd());
}
