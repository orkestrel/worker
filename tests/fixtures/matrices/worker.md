# Worker

How does a `Worker` instance transition across queue and pool lifecycle operations?

## Reading

Each rule row checks every listed condition column under strong Kleene conjunction (blank imposes no check) and concludes its `to` state and `outcome` value. A row marked `holds` is true of the system today; a row marked `owed` names target behavior not yet delivered; a row marked `out` is explicitly retired.

## Axes

| column  | part      | from                                              |
| ------- | --------- | ------------------------------------------------- |
| from    | condition | `WORKER_LIFECYCLE_STATES` before the event runs   |
| event   | condition | `WORKER_LIFECYCLE_EVENTS` invoked on the worker   |
| to      | outcome   | `WORKER_LIFECYCLE_STATES` after the event settles |
| outcome | outcome   | Observed result of the lifecycle call             |

## Transitions

| id        | from           | event                                                         | to             | outcome   | why                                                                          | state | today |
| --------- | -------------- | ------------------------------------------------------------- | -------------- | --------- | ---------------------------------------------------------------------------- | ----- | ----- |
| worker-1  | running        | enqueue                                                       | running        | accepted  | Enqueuing into a running worker accepts the job and keeps running.           | holds |       |
| worker-2  | running        | pause                                                         | paused         | suspended | Pausing a running worker suspends dequeuing and enters paused.               | holds |       |
| worker-3  | running        | resume \| start \| clear                                      | running        | unchanged | Resume, start, and clear with empty backlog leave running unchanged.         | holds |       |
| worker-4  | running        | stop                                                          | stopped        | halted    | Stopping a running worker ends loops and enters stopped.                     | holds |       |
| worker-5  | running        | abort                                                         | aborted        | aborted   | Aborting a running worker cancels active and pending work into aborted.      | holds |       |
| worker-6  | running        | destroy                                                       | destroyed      | disposed  | Destroying a running worker tears down queue, pool, and emitter.             | holds |       |
| worker-7  | paused         | enqueue                                                       | paused         | queued    | Enqueuing while paused queues the entry without starting execution.          | holds |       |
| worker-8  | paused         | pause \| start                                                | paused         | unchanged | Pause and start on a paused worker preserve the paused state.                | holds |       |
| worker-9  | paused         | resume                                                        | running        | resumed   | Resuming a paused worker continues dequeuing in running state.               | holds |       |
| worker-10 | paused         | clear                                                         | paused         | cleared   | Clearing a paused worker drops pending work while remaining paused.          | holds |       |
| worker-11 | paused         | stop                                                          | stopped-paused | halted    | Stopping a paused worker halts loops while preserving the paused flag.       | holds |       |
| worker-12 | paused         | abort                                                         | aborted        | aborted   | Aborting a paused worker rejects pending work and latches aborted.           | holds |       |
| worker-13 | paused         | destroy                                                       | destroyed      | disposed  | Destroying a paused worker tears down queue, pool, and emitter.              | holds |       |
| worker-14 | stopped        | enqueue                                                       | stopped        | rejected  | Enqueuing into a stopped worker rejects with queue is stopped.               | holds |       |
| worker-15 | stopped        | pause \| resume \| stop \| clear                              | stopped        | unchanged | Pause, resume, stop, and clear on a stopped worker keep it stopped.          | holds |       |
| worker-16 | stopped        | start                                                         | running        | restarted | Starting a stopped worker clears stopped and returns to running.             | holds |       |
| worker-17 | stopped        | abort                                                         | aborted        | aborted   | Aborting a stopped worker latches aborted without reviving loops.            | holds |       |
| worker-18 | stopped        | destroy                                                       | destroyed      | disposed  | Destroying a stopped worker tears down queue, pool, and emitter.             | holds |       |
| worker-19 | stopped-paused | enqueue                                                       | stopped-paused | rejected  | Enqueuing into a stopped-paused worker rejects with queue is stopped.        | holds |       |
| worker-20 | stopped-paused | pause \| resume \| stop \| clear                              | stopped-paused | unchanged | Pause, resume, stop, and clear leave stopped-paused halted and paused.       | holds |       |
| worker-21 | stopped-paused | start                                                         | paused         | restarted | Starting a stopped-paused worker clears stopped while keeping paused active. | holds |       |
| worker-22 | stopped-paused | abort                                                         | aborted        | aborted   | Aborting a stopped-paused worker latches aborted.                            | holds |       |
| worker-23 | stopped-paused | destroy                                                       | destroyed      | disposed  | Destroying a stopped-paused worker tears down queue, pool, and emitter.      | holds |       |
| worker-24 | aborted        | enqueue                                                       | aborted        | rejected  | Enqueuing into an aborted worker rejects with queue is aborted.              | holds |       |
| worker-25 | aborted        | pause \| resume \| stop \| start \| clear \| abort            | aborted        | ignored   | Lifecycle calls after abort cannot restart or alter the aborted worker.      | holds |       |
| worker-26 | aborted        | destroy                                                       | destroyed      | disposed  | Destroying an aborted worker tears down queue, pool, and emitter.            | holds |       |
| worker-27 | destroyed      | enqueue                                                       | destroyed      | rejected  | Enqueuing into a destroyed worker rejects without starting loops.            | holds |       |
| worker-28 | destroyed      | pause \| resume \| stop \| start \| clear \| abort \| destroy | destroyed      | ignored   | Lifecycle calls and repeated destroy on a destroyed worker are ignored.      | holds |       |
