# Job

How do thread liveness, abort signal, and inbound wire messages determine `Job` settlement and thread eviction?

## Reading

Each rule row checks every listed condition column under strong Kleene conjunction (blank imposes no check) and concludes `settlement` and `threadEvicted`. A row marked `holds` is true of the system today; a row marked `owed` names target behavior not yet delivered; a row marked `out` is explicitly retired.

## Axes

| column        | part      | from                                                               |
| ------------- | --------- | ------------------------------------------------------------------ |
| threadState   | condition | `JOB_THREAD_STATES` (`alive` or `dead`) at dispatch                |
| signalState   | condition | `JOB_SIGNAL_STATES` (`active` or `aborted`)                        |
| inbound       | condition | `JOB_INBOUND_EVENTS` delivered to the job                          |
| settlement    | outcome   | Resulting `job.promise` settlement (`fulfilled` or `rejected`)     |
| threadEvicted | outcome   | Whether `Job` evicts and terminates the leased thread (`yes`/`no`) |

## Decisions

| id    | threadState | signalState | inbound                     | settlement | threadEvicted | why                                                                            | state | today |
| ----- | ----------- | ----------- | --------------------------- | ---------- | ------------- | ------------------------------------------------------------------------------ | ----- | ----- |
| job-1 | dead        |             | absent                      | rejected   | no            | A dead thread rejects at dispatch from its latched death without terminating.  | holds |       |
| job-2 | alive       | aborted     |                             | rejected   | yes           | An aborted signal evicts and terminates the thread before rejecting the job.   | holds |       |
| job-3 | alive       | active      | ok-valid                    | fulfilled  | no            | A valid reply satisfying the result guard fulfills and keeps the thread alive. | holds |       |
| job-4 | alive       | active      | ok-invalid \| error-reply   | rejected   | no            | A result-guard failure or worker error reply rejects while keeping the thread. | holds |       |
| job-5 | alive       | active      | malformed \| messageerror   | rejected   | yes           | A malformed reply or messageerror evicts and terminates the thread on reject.  | holds |       |
| job-6 | alive       | active      | thread-error \| thread-exit | rejected   | no            | A thread error or exit event rejects the job while the thread records death.   | holds |       |
