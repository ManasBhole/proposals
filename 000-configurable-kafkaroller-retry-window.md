# Make the number of KafkaRoller attempts configurable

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

A pod's attempts are counted across the whole roll, so a pod waiting for its turn uses them up while every broker ahead of it restarts and catches up.
In the reported cluster with nine brokers, brokers were rolled at 22:45:01, 22:48:33, 22:53:11 and 22:57:39, about four minutes apart, mostly spent waiting for each restarted pod to become ready. [Incident log](https://github.com/strimzi/strimzi-kafka-operator/discussions/12650#discussioncomment-16608056)
The waiting brokers ran out of attempts between 22:57:38 and 23:01:00, the first of them 9 minutes and 19 seconds after its first deferral, and the reconciliation failed.
Rolling the last of the nine brokers in one reconciliation would need about 32 minutes, for eight restarts of about four minutes each.

That cluster ran Strimzi 0.40.0, where each failed reconciliation also rolled brokers that had already been rolled for the clients CA key replacement, which [strimzi-kafka-operator#10814](https://github.com/strimzi/strimzi-kafka-operator/pull/10814) fixed in 0.45.0.
With that fix, the next reconciliation continues with the remaining brokers.
However, each reconciliation that runs out of attempts still fails and reports an error although nothing is wrong, and the roll only continues in a later reconciliation. [Issue #13058](https://github.com/strimzi/strimzi-kafka-operator/issues/13058)

## Proposal

Make the maximum number of attempts configurable through one Cluster Operator environment variable, and keep the current initial delay of 250 ms and multiplier of 2.

### Configuration

| Environment variable | Default | Allowed values |
| --- | --- | --- |
| `STRIMZI_KAFKA_ROLLER_BACKOFF_MAX_ATTEMPTS` | `10` | `1` to `14` |

The value is the total number of checks per pod in one roll, including the first one.
The variable is optional and takes its default when absent or empty, like the other Cluster Operator variables.
Because each wait doubles, each additional attempt doubles the scheduled waits, and the final wait is half of the total:

| Maximum attempts | Scheduled waits | Final wait |
| --- | --- | --- |
| `10` (default) | 2.1 minutes | 64 seconds |
| `11` | 4.3 minutes | 2.1 minutes |
| `12` | 8.5 minutes | 4.3 minutes |
| `13` | 17.1 minutes | 8.5 minutes |
| `14` | 34.1 minutes | 17.1 minutes |

For the reported cluster, `14` covers the roughly 32 minutes needed, because the elapsed time is never shorter than the scheduled waits.
Each wait only starts after the previous check finishes, and it can be stretched further while the roller is busy with other pods.

The setting applies to every Kafka cluster managed by the Cluster Operator and to ordinary, manual and cluster CA key rolls.
The variable name keeps the `BACKOFF_` prefix so that the initial delay and multiplier can be added next to it later, as described in [Rejected alternatives](#rejected-alternatives).

### Validation

The Cluster Operator parses and validates the variable once, at startup, in `ClusterOperatorConfig.buildFromMap()`, together with every other Cluster Operator variable.
Environment variables only change when the pod restarts, so nothing is validated again during reconciliation.
A new parser accepts integers from 1 to 14 and rejects anything else with an `InvalidConfigurationException` that names the variable, the value and the allowed range.
The upper limit keeps the scheduled waits within one hour, because 15 attempts would schedule 68.3 minutes of waits with a final wait of 34.1 minutes.

Within this range `BackOff` cannot overflow, so it stays unchanged.
The largest power it computes is 2^12, the total is at most 2,047,750 ms, and `BackOff.totalDelayMs()` adds at most 14 values. [BackOff arithmetic](https://github.com/strimzi/strimzi-kafka-operator/blob/9be2b94b6d8d3c78b7b8764b169a8c37b7ef8022/operator-common/src/main/java/io/strimzi/operator/common/BackOff.java#L109-L147)
With the initial delay and multiplier fixed, there is no combination of values to check.

`Main.main()` builds the configuration before it starts the health server, leader election or any reconciliation. [Main](https://github.com/strimzi/strimzi-kafka-operator/blob/9be2b94b6d8d3c78b7b8764b169a8c37b7ef8022/cluster-operator/src/main/java/io/strimzi/operator/cluster/Main.java#L67-L71)
A rejected value therefore stops the Cluster Operator at startup, and Kubernetes restarts the container with the error in its log.
This is what happens today for an invalid value of any other variable, such as `STRIMZI_OPERATION_TIMEOUT_MS=abc`.
Running Kafka clusters keep running, but they are not reconciled until the value is fixed.
When the value is changed on an installation that uses the default `RollingUpdate` strategy with one replica, the new pod never becomes ready, so the previous Cluster Operator pod keeps running with its old settings.

### Impact of a longer backoff

A roll runs inside the reconciliation of its `Kafka` resource, which holds that resource's lock until the roll finishes or fails.
There is no overall reconciliation timeout.
Watch-triggered and periodic reconciliations of the same `Kafka` resource wait 10 seconds for the lock and are then skipped, which increments `strimzi_reconciliations_locked_total`. [Lock handling](https://github.com/strimzi/strimzi-kafka-operator/blob/9be2b94b6d8d3c78b7b8764b169a8c37b7ef8022/cluster-operator/src/main/java/io/strimzi/operator/cluster/operator/assembly/AbstractOperator.java#L364-L388)
Any change to the `Kafka` resource, including a fix for a bad configuration, is only applied by the first reconciliation after the roll ends.

A larger maximum makes this window longer.
Each pod that keeps being refused can extend the roll by up to the scheduled waits in the table above, on top of the readiness waits of up to `STRIMZI_OPERATION_TIMEOUT_MS` that rolls already include.
Because the final wait is half of the total, a broker that becomes safe to restart just after a check can wait up to the final wait for the next one, up to 17.1 minutes with `14`, while the reconciliation keeps the lock.
Because the setting is operator-wide, this applies to every Kafka cluster managed by the Cluster Operator and to cluster CA key rolls as well as ordinary and manual rolls.
Each roll has its own lock and its own roller thread, so a long roll of one cluster does not hold the lock or the roller thread of another.

Values below the default also have a cost, because the roller reaches the last-attempt decisions listed in [Current situation](#current-situation) sooner.
With `1`, the first check is the last one, so a `ForceableProblem` such as an Admin API error goes straight to the force-roll decision and the active controller is never deferred.

The documentation of the variable will include a warning that:

* The reconciliation lock is held for the whole roll, so changes to the `Kafka` resource wait until the roll ends.
* The value should be the smallest one whose scheduled waits cover a full roll of the cluster, rather than the maximum.
* Alerts on `strimzi_reconciliations_in_progress_start_time_seconds` from [proposal 145](./145-stuck-reconciliation-alerting.md) need a threshold above the longest expected roll.
* Values below the default weaken the safety behavior described above.

The [lock acquisition warnings](https://github.com/strimzi/strimzi-kafka-operator/blob/9be2b94b6d8d3c78b7b8764b169a8c37b7ef8022/documentation/modules/configuring/con-failed-lock-warnings.adoc) page says that a repeated `Reconciliation is in progress` message with the same reconciliation number might indicate a lock release error and suggests restarting the Cluster Operator.
During a long roll that message is expected every minute, so the page will mention it to avoid unnecessary restarts that abandon the roll.

### Implementation

* `ClusterOperatorConfig` gets a `ConfigParameter<Integer>` for `STRIMZI_KAFKA_ROLLER_BACKOFF_MAX_ATTEMPTS` with default `10` and the new range parser, and a `newKafkaRollerBackOff()` method that returns a fresh `new BackOff(250, 2, maxAttempts)` on each call.
* The `KafkaReconciler` and `CaReconciler` constructors already read `config.getOperationTimeoutMs()`.
  They will also keep `config::newKafkaRollerBackOff` and pass it to `KafkaRoller` instead of `() -> new BackOff(250, 2, 10)`.
* `KafkaRoller` and `BackOff` are unchanged, and each pod's `RestartContext` still gets its own `BackOff`.
* The variable and the warning are added to the Cluster Operator configuration reference in `con-configuring-cluster-operator.adoc`, with a Helm `extraEnvs` example, and the lock acquisition warnings page gets the note above.

### Testing

* `ClusterOperatorConfigTest` covers:
  * the default of `10` when the variable is absent or empty, and the value when it is set
  * `1` and `14` accepted
  * `0`, `-1`, `15`, a non-numeric value and a fractional value rejected with a message that names the variable and the allowed range
  * two `BackOff` instances from one configuration advancing independently
* The `KafkaReconciler` and `CaReconciler` tests build the roller from a configuration with a maximum of `3` attempts and one broker needing a restart.
  Two availability refusals followed by success restart it once on the third check, while three refusals fail with `UnforceableProblem` and leave it running.
* With the same setting, a configuration read that fails on every attempt for an otherwise rollable broker restarts it only on the third check, through the existing last-attempt handling. [Existing roller cases](https://github.com/strimzi/strimzi-kafka-operator/blob/268a06d6604a86db0e35ca72dd76c3dfe150add2/cluster-operator/src/test/java/io/strimzi/operator/cluster/operator/resource/KafkaRollerTest.java#L370-L505)

## Affected/not affected projects

This proposal affects the Cluster Operator in `strimzi-kafka-operator` and its documentation.
It does not change any custom resource API, the Topic Operator, the User Operator or the Helm chart templates, because `extraEnvs` already passes extra variables to the Cluster Operator.
Other users of `BackOff`, such as the Kafka Connect REST API client, keep their hardcoded backoffs.

## Compatibility

Without the new variable, the roller keeps its current schedule of ten attempts and 127.75 seconds of scheduled waits.
Downgrading to an operator without this change is safe even if the variable is still set, because `ClusterOperatorConfig.buildFromMap()` drops unknown variables before parsing them, as it does in 1.3.1.
A failed ordinary roll still fails the reconciliation, while a failed manual roll still only logs a warning and lets the reconciliation continue. [Manual rolling updates](./070-dont-fail-reconciliation-in-manual-rolling-update.md)

## Rejected alternatives

### Configuring the initial delay and multiplier as well

The previous revision also made the initial delay and multiplier configurable.
That allows finer steps and shorter final waits, for example checks one minute apart.
Following the community call on 10 December 2026, this proposal keeps to the maximum number of attempts, which covers the reported case and needs no validation across variables.
The other two can be added next to `STRIMZI_KAFKA_ROLLER_BACKOFF_MAX_ATTEMPTS` later if the long final waits turn out to be a problem.

### A time budget for broker availability refusals

The first revision proposed a time budget just for broker availability refusals.
Fitting an exact duration while keeping the scheduled waits short required capping the exponential delays, shortening the final wait and treating broker refusals differently from other retryable errors.
The report asks for more time for replicas to catch up, which the existing backoff can already provide.

### A field in the `Kafka` custom resource

A field in the `Kafka` resource would let clusters under one Cluster Operator use different values.
This proposal starts with the deployment setting because the reported case can use it without a CRD change.

### Reusing `STRIMZI_OPERATION_TIMEOUT_MS`

Reusing `STRIMZI_OPERATION_TIMEOUT_MS` would also change readiness timeouts for users who only want the roller to retry for longer.

### Falling back to the default for invalid values

Logging a warning and using the default would keep the Cluster Operator running.
However, the next roll would then silently use a different number of attempts from the configured one, which users would likely only notice during an incident.
Failing at startup matches how the Cluster Operator handles every other invalid variable.
