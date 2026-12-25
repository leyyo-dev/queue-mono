import {
  asl,
  callSignal,
  type HandlerContext,
  Fqn,
  Input,
  Isolated,
  isolated,
  Lazy,
  logger,
  NotFoundError,
  Output,
} from '@leyyo/core';
import { OnJob, QUEUE_JOB, Worker } from '@leyyo/queue';

const log = logger.named('queue-test.IsolatedReportWorker');

/** A worker whose every job runs in a worker thread of its own. */
@Fqn('queue-test.IsolatedReportWorker')
@Lazy()
@Isolated()
@Worker()
export class IsolatedReportWorker {
  /** Logs what the worker thread saw of the job, or fails or waits as its data says. */
  @OnJob('reports.isolated-build')
  @Input('string')
  @Output('undefined')
  async build(data: string, ctx: HandlerContext): Promise<void> {
    const job = ctx.get(QUEUE_JOB);
    if (data === 'missing') {
      throw new NotFoundError({ entity: 'report', id: data });
    }
    if (data === 'finish') {
      await job.progress(10);
    }
    if (data === 'wait' || data === 'finish') {
      const signal = isolated.signal;
      await new Promise<void>((resolve) => {
        signal?.addEventListener('abort', () => {
          log.info('job aborted');
          resolve();
        });
      });
      if (data === 'finish') {
        // The rest of the job, after the stop: its calls are not cut.
        await new Promise((resolve) => setTimeout(resolve, 100));
        log.info('job finished', { isCut: callSignal.signal?.aborted ?? 'none' });
      }
      return;
    }
    await job.progress(50);
    log.info('job built', {
      data,
      isWorker: isolated.isWorker,
      jobId: job.id,
      correlationId: asl.correlationId ?? '',
    });
  }
}
