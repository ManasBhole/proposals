# Make the KafkaRoller backoff configurable

## Current situation

`KafkaRoller` checks each pod it might restart and retries the check when it cannot handle the pod yet.
Each pod gets its own `RestartContext` with a fresh `new BackOff(250, 2, 10)` from the hardcoded suppliers in `KafkaReconciler.maybeRollKafka()` and `CaReconciler.createKafkaRoller()`.
The first check is immediate and the nine scheduled waits double from 250 ms to 64 seconds, for a total of 127.75 seconds.
When the last attempt fails too, the roller logs `giving up after 10 attempts. Total delay between attempts 127750ms` and the roll fails. [RestartContext and retries](https://github.com/strimzi/strimzi-kafka-operator/blob/9be2b94b6d8d3c78b7b8764b169a8c37b7ef8022/cluster-operator/src/main/java/io/strimzi/operator/cluster/operator/resource/KafkaRoller.java#L298-L369)

Every exception from a check except `FatalProblem` uses up an attempt.
That includes a broker that cannot be restarted without reducing availability, a controller quorum that cannot lose a voter, a broker performing log recovery, the deferral of the active controller and Kafka Admin API errors.
`BackOff.done()` also gates two decisions on the last attempt:

* Force-rolling a pod after a `ForceableProblem`, which includes rolling the active controller although other pods still need checking. [Force-roll decision](https://github.com/strimzi/strimzi-kafka-operator/blob/9be2b94b6d8d3c78b7b8764b169a8c37b7ef8022/cluster-operator/src/main/java/io/strimzi/operator/cluster/operator/resource/KafkaRoller.java#L463-L481)
* Treating a node whose configuration cannot be read as needing a restart. [Config read](https://github.com/strimzi/strimzi-kafka-operator/blob/9be2b94b6d8d3c78b7b8764b169a8c37b7ef8022/cluster-operator/src/main/java/io/strimzi/operator/cluster/operator/resource/KafkaRoller.java#L608-L620)

`KafkaReconciler.maybeRollKafka()` serves both ordinary rolling updates and manual rolling updates, and `CaReconciler` uses its roller when the cluster CA key is replaced. [KafkaReconciler](https://github.com/strimzi/strimzi-kafka-operator/blob/9be2b94b6d8d3c78b7b8764b169a8c37b7ef8022/cluster-operator/src/main/java/io/strimzi/operator/cluster/operator/assembly/KafkaReconciler.java#L470-L491) · [CaReconciler](https://github.com/strimzi/strimzi-kafka-operator/blob/9be2b94b6d8d3c78b7b8764b169a8c37b7ef8022/cluster-operator/src/main/java/io/strimzi/operator/cluster/operator/assembly/CaReconciler.java#L492-L505)

## Motivation

Consider a partition with replicas on brokers 0, 1 and 2 and `min.insync.replicas=2`.
If broker 0 is Ready but still catching up, restarting broker 1 would leave only broker 2 in sync and stall writes with `acks=all`.
`KafkaRoller` correctly refuses to restart broker 1, but gives up once its 127.75 seconds of scheduled waits are used.
In the reported cluster, pod initialization alone could take five minutes before replica catch-up even started. [Issue #13058](https://github.com/strimzi/strimzi-kafka-operator/issues/13058)
Broker 2 exhausted its waits 9 minutes and 19 seconds after its first deferral, because elapsed time also includes readiness waits and rolling other pods. [Incident log](https://github.com/strimzi/strimzi-kafka-operator/discussions/12650#discussioncomment-16608056)
A later reconciliation can continue the roll, but a cluster that always recovers more slowly than the fixed schedule fails reconciliations until it does.

## Proposal

Expose the three inputs of the existing `BackOff` on the Cluster Operator deployment, with the current values as defaults.

### Configuration

| Environment variable | Default | Meaning |
| --- | --- | --- |
| `STRIMZI_KAFKA_ROLLER_BACKOFF_INITIAL_DELAY_MS` | `250` | Milliseconds before the first retry |
| `STRIMZI_KAFKA_ROLLER_BACKOFF_MULTIPLIER` | `2` | Integer factor applied to each successive wait (`1` gives a fixed interval) |
| `STRIMZI_KAFKA_ROLLER_BACKOFF_MAX_ATTEMPTS` | `10` | Total checks per pod in one roll, including the first one |

Each variable is optional and takes its default when absent or empty, like the other Cluster Operator variables.
Setting only `STRIMZI_KAFKA_ROLLER_BACKOFF_INITIAL_DELAY_MS=1200` gives 613.2 seconds of scheduled waits over ten attempts, with a final wait of 307.2 seconds.
Checks a minute apart for ten minutes use `60000`, `1` and `11`.
The settings apply to every Kafka cluster managed by the Cluster Operator and to ordinary, manual and cluster CA key rolls.

### Validation

The Cluster Operator validates the settings once, at startup, in `ClusterOperatorConfig.buildFromMap()`, which already parses every other Cluster Operator variable.
Environment variables only change when the pod restarts, so nothing is validated again during reconciliation.

Validation has two steps:

1. Each variable is parsed on its own.
   The delay uses the existing `strictlyPositive(LONG)` parser and the multiplier and attempt count use `strictlyPositive(INTEGER)`.
   A non-numeric, fractional, zero or negative value fails at this step.
2. The combination is checked by a new `validateKafkaRollerBackOff()` method, called after `ConfigParameter.define()`.
   It rejects more than 100 attempts.
   It then adds up the `MAX_ATTEMPTS - 1` scheduled waits, computing each wait from the previous one, and rejects the settings as soon as the total exceeds 3,600,000 ms (one hour).

One hour is about six times the ten minutes of waits that cover the reported cluster, while still bounding how long one pod can keep a roll, and the reconciliation lock, busy.
100 attempts is well above the 61 checks that one-minute intervals need to fill that hour.
Both limits are a starting point, and maintainers may prefer different values.

The check cannot overflow for any input.
Before each step, both the running total and the current wait are at most one hour, so adding the next wait or multiplying by an `int` multiplier stays far below `Long.MAX_VALUE`.
The method still uses `Math.addExact()` and `Math.multiplyExact()` to make this explicit.

The error names all three variables, their values and the limit that was exceeded, for example `STRIMZI_KAFKA_ROLLER_BACKOFF_INITIAL_DELAY_MS=60000, STRIMZI_KAFKA_ROLLER_BACKOFF_MULTIPLIER=1 and STRIMZI_KAFKA_ROLLER_BACKOFF_MAX_ATTEMPTS=62 schedule more than 3600000 ms of waits`.

The two limits replace the 32-attempt limit of the previous revision, which only protected the default multiplier.
Within them, the arithmetic in today's `BackOff` cannot overflow, so `BackOff` stays unchanged:

* With a multiplier of 2 or more, the `int` power in `BackOff.delay()` is at most the largest wait divided by the initial delay, which is below one hour in milliseconds and far below `Integer.MAX_VALUE`.
* With a multiplier of 1, the power is always 1.
* The `long` total returned by `BackOff.totalDelayMs()` is at most one hour.

The attempt limit also bounds the work in `BackOff.totalDelayMs()`, which the roller calls in its give-up log line and whose cost grows with the square of the attempt count.
Without it, a 1 ms delay with a multiplier of 1 would fit in one hour with 3.6 million attempts. [BackOff arithmetic](https://github.com/strimzi/strimzi-kafka-operator/blob/9be2b94b6d8d3c78b7b8764b169a8c37b7ef8022/operator-common/src/main/java/io/strimzi/operator/common/BackOff.java#L109-L147)

`Main.main()` builds the configuration before it starts the health server, leader election or any reconciliation. [Main](https://github.com/strimzi/strimzi-kafka-operator/blob/9be2b94b6d8d3c78b7b8764b169a8c37b7ef8022/cluster-operator/src/main/java/io/strimzi/operator/cluster/Main.java#L67-L71)
A rejected value therefore stops the Cluster Operator at startup with an `InvalidConfigurationException`, and Kubernetes restarts the container with the error in its log.
This is what happens today for an invalid value of any other variable, such as `STRIMZI_OPERATION_TIMEOUT_MS=abc`.
Running Kafka clusters keep running, but they are not reconciled until the value is fixed.
When the value is changed on an installation that uses the default `RollingUpdate` strategy with one replica, the new pod never becomes ready, so the previous Cluster Operator pod keeps running with its old settings.

### Impact of a longer backoff

A roll runs inside the reconciliation of its `Kafka` resource, which holds that resource's lock until the roll finishes or fails.
There is no overall reconciliation timeout.
Watch-triggered and periodic reconciliations of the same `Kafka` resource wait 10 seconds for the lock and are then skipped, which increments `strimzi_reconciliations_locked_total`. [Lock handling](https://github.com/strimzi/strimzi-kafka-operator/blob/9be2b94b6d8d3c78b7b8764b169a8c37b7ef8022/cluster-operator/src/main/java/io/strimzi/operator/cluster/operator/assembly/AbstractOperator.java#L364-L388)
Any change to the `Kafka` resource, including a fix for a bad configuration, is only applied by the first reconciliation after the roll ends.

A longer backoff makes this window longer.
Each pod that keeps being refused can extend the roll by up to the configured total of scheduled waits, on top of the readiness waits of up to `STRIMZI_OPERATION_TIMEOUT_MS` that rolls already include.
Because the settings are operator-wide, this applies to every Kafka cluster managed by the Cluster Operator and to cluster CA key rolls as well as ordinary and manual rolls.
Each roll has its own lock and its own roller thread, so a long roll of one cluster does not hold the lock or the roller thread of another.

Lowering the values also has a cost.
Fewer or shorter waits mean the roller reaches the last-attempt decisions listed in [Current situation](#current-situation) sooner.
With `STRIMZI_KAFKA_ROLLER_BACKOFF_MAX_ATTEMPTS=1` the first check is the last one, so a `ForceableProblem` such as an Admin API error goes straight to the force-roll decision and the active controller is never deferred.

The documentation of the variables will include a warning that:

* The reconciliation lock is held for the whole roll, so changes to the `Kafka` resource wait until the roll ends.
* The total should match how long the brokers take to return their replicas to the ISR after a restart, rather than being raised pre-emptively.
* Alerts on `strimzi_reconciliations_in_progress_start_time_seconds` from [proposal 145](./145-stuck-reconciliation-alerting.md) need a threshold above the longest expected roll.
* Values below the defaults weaken the safety behavior described above.

The [lock acquisition warnings](https://github.com/strimzi/strimzi-kafka-operator/blob/9be2b94b6d8d3c78b7b8764b169a8c37b7ef8022/documentation/modules/configuring/con-failed-lock-warnings.adoc) page says that a repeated `Reconciliation is in progress` message with the same reconciliation number might indicate a lock release error and suggests restarting the Cluster Operator.
During a long backoff that message is expected every minute, so the page will mention it to avoid unnecessary restarts that abandon the roll.

### Implementation

* `ClusterOperatorConfig` gets the three `ConfigParameter`s, the `validateKafkaRollerBackOff()` call in `buildFromMap()` and a `newKafkaRollerBackOff()` method that returns a fresh `new BackOff(initialDelayMs, multiplier, maxAttempts)` on each call.
* The `KafkaReconciler` and `CaReconciler` constructors already read `config.getOperationTimeoutMs()`.
  They will also keep `config::newKafkaRollerBackOff` and pass it to `KafkaRoller` instead of `() -> new BackOff(250, 2, 10)`.
* `KafkaRoller` and `BackOff` are unchanged, and each pod's `RestartContext` still gets its own `BackOff`.
* The variables and the warning are added to the Cluster Operator configuration reference in `con-configuring-cluster-operator.adoc`, with a Helm `extraEnvs` example, and the lock acquisition warnings page gets the note above.

### Testing

* `ClusterOperatorConfigTest` covers:
  * the defaults when the variables are absent or empty, and the values when they are set
  * parser rejections of non-numeric, fractional, zero and negative values
  * both limits at their boundaries: `(60000, 1, 61)` is accepted and `(60000, 1, 62)` rejected, `(1, 2, 22)` is accepted and `(1, 2, 23)` rejected, and `(1, 1, 100)` is accepted and `(1, 1, 101)` rejected
  * extreme values rejected without overflow, such as `(Long.MAX_VALUE, 1, 3)` and `(1, Integer.MAX_VALUE, 3)`
  * an error message that names all three variables
  * two `BackOff` instances from one configuration advancing independently
* The `KafkaReconciler` and `CaReconciler` tests build the roller from a configuration with `(1, 2, 3)` and one broker needing a restart.
  Two availability refusals followed by success restart it once on the third check, while three refusals fail with `UnforceableProblem` and leave it running.
* With the same settings, a configuration read that fails on every attempt for an otherwise rollable broker restarts it only on the third check, through the existing last-attempt handling. [Existing roller cases](https://github.com/strimzi/strimzi-kafka-operator/blob/268a06d6604a86db0e35ca72dd76c3dfe150add2/cluster-operator/src/test/java/io/strimzi/operator/cluster/operator/resource/KafkaRollerTest.java#L370-L505)

## Affected/not affected projects

This proposal affects the Cluster Operator in `strimzi-kafka-operator` and its documentation.
It does not change any custom resource API, the Topic Operator, the User Operator or the Helm chart templates, because `extraEnvs` already passes extra variables to the Cluster Operator.
Other users of `BackOff`, such as the Kafka Connect REST API client, keep their hardcoded backoffs.

## Compatibility

Without the new variables, the roller keeps its current schedule of ten attempts and 127.75 seconds of scheduled waits.
Downgrading to an operator without this change is safe even if the variables are still set, because `ClusterOperatorConfig.buildFromMap()` drops unknown variables before parsing them, as it does in 1.3.1.
A failed ordinary roll still fails the reconciliation, while a failed manual roll still only logs a warning and lets the reconciliation continue. [Manual rolling updates](./070-dont-fail-reconciliation-in-manual-rolling-update.md)

## Rejected alternatives

### A time budget for broker availability refusals

The first revision proposed a time budget just for broker availability refusals.
Fitting an exact duration while keeping the scheduled waits short required capping the exponential delays, shortening the final wait and treating broker refusals differently from other retryable errors.
The report asks for more time for replicas to catch up, which the existing backoff can already provide.

### A field in the `Kafka` custom resource

A field in the `Kafka` resource would let clusters under one Cluster Operator use different schedules.
This proposal starts with the deployment settings because the reported case can use them without a CRD change.

### Reusing `STRIMZI_OPERATION_TIMEOUT_MS`

Reusing `STRIMZI_OPERATION_TIMEOUT_MS` would also change readiness timeouts for users who only want to tune the intervals between checks.

### Falling back to the defaults for invalid values

Logging a warning and using the defaults would keep the Cluster Operator running.
However, the next roll would then silently use a different schedule from the configured one, which users would likely only notice during an incident.
Failing at startup matches how the Cluster Operator handles every other invalid variable.
