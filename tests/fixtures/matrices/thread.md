# Thread

How does a `Thread` transition across worker-thread startup, failures, eviction, and exit?

## Reading

Each rule row checks every listed condition column under strong Kleene conjunction (blank imposes no check) and concludes its `to` state, `readiness`, and `alive` status. A row marked `holds` is true of the system today; a row marked `owed` names target behavior not yet delivered; a row marked `out` is explicitly retired.

## Axes

| column    | part      | from                                                                        |
| --------- | --------- | --------------------------------------------------------------------------- |
| from      | condition | `THREAD_LIFECYCLE_STATES` before the event runs                             |
| event     | condition | `THREAD_LIFECYCLE_EVENTS` observed by the `Thread`                          |
| to        | outcome   | `THREAD_LIFECYCLE_STATES` after the event settles                           |
| readiness | outcome   | State of `thread.promise` (`pending`, `resolved`, `rejected`, or `latched`) |
| alive     | outcome   | Resulting `thread.alive` value (`yes` or `no`)                              |

## Transitions

| id       | from     | event                                            | to    | readiness | alive | why                                                                           | state | today |
| -------- | -------- | ------------------------------------------------ | ----- | --------- | ----- | ----------------------------------------------------------------------------- | ----- | ----- |
| thread-1 | spawning | online                                           | alive | resolved  | yes   | Receiving online during spawn resolves readiness and marks the thread alive.  | holds |       |
| thread-2 | spawning | error \| exit                                    | dead  | rejected  | no    | Receiving error or exit during spawn rejects readiness and latches dead.      | holds |       |
| thread-3 | spawning | messageerror \| evict                            | dead  | pending   | no    | Deserialization failure or eviction marks the spawning thread dead.           | holds |       |
| thread-4 | alive    | online                                           | alive | resolved  | yes   | Repeated online signals on an alive thread keep readiness resolved and alive. | holds |       |
| thread-5 | alive    | error \| messageerror \| exit \| evict           | dead  | resolved  | no    | Terminal error, messageerror, exit, or eviction transitions alive to dead.    | holds |       |
| thread-6 | dead     | online \| error \| messageerror \| exit \| evict | dead  | latched   | no    | Once dead, further events stay in dead and preserve the first death cause.    | holds |       |
