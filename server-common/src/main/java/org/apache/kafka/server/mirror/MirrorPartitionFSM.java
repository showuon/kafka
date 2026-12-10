/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements. See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License. You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.kafka.server.mirror;

import java.util.Optional;

/**
 * The finite state machine (FSM) of a mirror partition, as defined in KIP-1279.
 *
 * <p>The transitions between states other than {@code FAILED} are:
 * <pre>{@code
 *                                         +---------------+  +--------------+
 *                                         | EPOCH_FENCING |  | ULE_RECOVERY |
 *                                         +---------------+  +--------------+
 *                                            ^         |        ^        |
 *                                            |         v        |        v
 *  +---------+     +---------------+      +----------------------------------+
 *  | UNKNOWN |---->| LOG_ALIGNMENT |----->|            MIRRORING             |
 *  +---------+     +---------------+      +----------------------------------+
 *                      ^         |           |       |              ^
 *                      |         |           |       v              |
 *                      |         |           |   +---------+    +--------+
 *                      |         |           |   | PAUSING |--->| PAUSED |
 *                      |         |           |   +---------+    +--------+
 *                      |         |           v                      |
 *                      |         |      +----------+                |
 *                      |         |      | STOPPING |<---------------+
 *                      |         |      +----------+
 *                      |         |           |
 *                      |         |           |
 *                      |         v           v
 *                      |    +-------------------+
 *                      +----|      STOPPED      |
 *                           +-------------------+
 * }</pre>
 *
 * <p>Any state except {@code UNKNOWN} can transition to {@code FAILED}, which can only be left for:
 * <pre>{@code
 * FAILED ---> previous state  (automatic retry or manual recovery)
 * FAILED ---> STOPPING        (previous state MIRRORING or PAUSED)
 * FAILED ---> STOPPED         (previous state LOG_ALIGNMENT)
 * }</pre>
 *
 * <p>Self-transitions are always valid.
 */
public final class MirrorPartitionFSM {
    private MirrorPartitionFSM() { }

    /**
     * Checks whether a transition from {@code currentState} to {@code targetState} is valid. Enforced by the
     * coordinator when writing a transition (through {@link MirrorPartitionMetadata#applyStateTransition}) and
     * by the broker when validating admin requests, so the two cannot drift apart.
     *
     * <p>Self-transitions are always valid. They let a new leader reassert the current state with its epoch,
     * update mirror metadata without changing state (repeated failures, retry resets), re-trigger side effects
     * (e.g. a mirror config change that requires a reconnect), and resend after an ambiguous failure.
     *
     * <p>{@code FAILED} is a single state for failures in any other state, but the ways out of it depend on where
     * the partition failed. Recording the previous state avoids one failed state per origin. It is ignored unless
     * the current state is {@code FAILED}.
     *
     * <p>Direct transitions to {@code STOPPED} are valid only from {@code STOPPING}, and from {@code LOG_ALIGNMENT},
     * which abandons an alignment with nothing to clean up: nothing has been mirrored since the last stop, so the
     * partition can be stopped even while the source cluster is unreachable.
     *
     * @param previousState   the state recorded before entering {@code FAILED}.
     * @param currentState    the current state.
     * @param targetState     the desired target state.
     * @return {@code true} if the transition is valid, {@code false} otherwise.
     */
    @SuppressWarnings({"NPathComplexity", "CyclomaticComplexity"})
    public static boolean isValidTransition(MirrorPartitionState previousState,
                                            MirrorPartitionState currentState,
                                            MirrorPartitionState targetState) {
        if (currentState == null || targetState == null) {
            return false;
        }

        if (currentState == targetState) {
            return true;
        }

        if (currentState == MirrorPartitionState.FAILED) {
            if (previousState == null || previousState == MirrorPartitionState.UNKNOWN) {
                return false;
            }
            if (targetState == previousState) {
                return true;
            }
            return switch (targetState) {
                // Stop without recovering to a state that may fail again (e.g. the source is unreachable)
                case STOPPING -> previousState == MirrorPartitionState.MIRRORING
                        || previousState == MirrorPartitionState.PAUSED;
                // Abandon the alignment, which has nothing to clean up
                case STOPPED -> previousState == MirrorPartitionState.LOG_ALIGNMENT;
                default -> false;
            };
        }

        return switch (targetState) {
            case LOG_ALIGNMENT -> currentState == MirrorPartitionState.UNKNOWN
                    || currentState == MirrorPartitionState.STOPPED;
            case EPOCH_FENCING, ULE_RECOVERY, PAUSING -> currentState == MirrorPartitionState.MIRRORING;
            case MIRRORING -> currentState == MirrorPartitionState.LOG_ALIGNMENT
                    || currentState == MirrorPartitionState.EPOCH_FENCING
                    || currentState == MirrorPartitionState.PAUSED
                    || currentState == MirrorPartitionState.ULE_RECOVERY;
            case PAUSED -> currentState == MirrorPartitionState.PAUSING;
            case STOPPING -> currentState == MirrorPartitionState.MIRRORING
                    || currentState == MirrorPartitionState.PAUSED;
            case STOPPED -> currentState == MirrorPartitionState.STOPPING
                    || currentState == MirrorPartitionState.LOG_ALIGNMENT;
            case FAILED -> currentState != MirrorPartitionState.UNKNOWN;
            case UNKNOWN -> false;
        };
    }

    /**
     * Returns the transition that moves a partition towards the desired state of its topic, or empty if the
     * partition is already there or no valid transition exists from the current state. The broker leading the
     * partition uses it for reconciliation, both when the desired state changes and whenever the partition
     * reaches a state from which a parked request can be applied.
     *
     * <p>The desired state is the intent of the last admin request (start, stop, pause, resume), recorded
     * durably by the controller, while the current state is where the partition is. Both are needed because
     * the next step depends on the intent (e.g. MIRRORING moves to PAUSING for a pause, to STOPPING for a
     * stop, and stays for a resume), and because a request made during a transient or FAILED state may only
     * become applicable once the partition progresses or recovers (e.g. a pause during EPOCH_FENCING waits
     * for MIRRORING).
     *
     * <p>The returned transition is always valid and never a self-transition.
     *
     * @param previousState the state recorded before entering {@code FAILED}.
     * @param currentState  the current state.
     * @param desiredState  the desired state of the topic.
     * @return the transition towards the desired state, or empty if there is none from the current state.
     */
    public static Optional<MirrorPartitionState> nextState(MirrorPartitionState previousState,
                                                           MirrorPartitionState currentState,
                                                           MirrorPartitionState desiredState) {
        return switch (desiredState) {
            case STOPPED -> {
                if (currentState == MirrorPartitionState.STOPPED || currentState == MirrorPartitionState.STOPPING) {
                    yield Optional.empty();
                } else if (isValidTransition(previousState, currentState, MirrorPartitionState.STOPPING)) {
                    yield Optional.of(MirrorPartitionState.STOPPING);
                } else if (isValidTransition(previousState, currentState, MirrorPartitionState.STOPPED)) {
                    yield Optional.of(MirrorPartitionState.STOPPED);
                }
                yield Optional.empty();
            }
            case PAUSED -> currentState == MirrorPartitionState.MIRRORING
                    ? Optional.of(MirrorPartitionState.PAUSING) : Optional.empty();
            case MIRRORING -> switch (currentState) {
                case PAUSED -> Optional.of(MirrorPartitionState.MIRRORING);
                case STOPPED, UNKNOWN -> Optional.of(MirrorPartitionState.LOG_ALIGNMENT);
                default -> Optional.empty();
            };
            default -> Optional.empty();
        };
    }
}
