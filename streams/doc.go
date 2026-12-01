// Package streams is a small stream processing library on top of the
// stream.forge client: stateless stages, event time windows (tumbling,
// sliding, session), incremental aggregation, per partition watermarks,
// late event handling with a dead letter topic, checkpointed state and
// backpressure.
//
// # Model
//
// Time is event time in Unix milliseconds. A WatermarkTracker derives a
// watermark from the event times it has seen (the highest time per partition
// minus a bound for out of order arrival, minimum over partitions). A Windower
// groups events into windows and emits the aggregate of a window once the
// watermark passes the window end; an event that arrives after its window was
// emitted is applied again and re-emitted as a refinement while it is within the
// allowed lateness, and is rejected as late afterwards.
//
// # Guarantees
//
// A Runner processes one job with one instance: it reads all partitions of its
// source topics, applies a Processor, writes results with an idempotent
// producer and checkpoints. A checkpoint flushes all output, then stores the
// processor state, the watermark state and the read positions in one record of a
// compacted topic. After a crash the runner restores that record and resumes from
// the recorded positions, so output produced after the last checkpoint is
// produced again: delivery of results is at least once. Results carry a
// deterministic key (for a window, the key and the window bounds), so a
// compacted output topic converges to one value per window. There is no
// exactly-once claim and no state sharding across instances.
//
// # Backpressure
//
// The Runner does not poll while it cannot hand results to the producer: when the
// producer's bounded buffer is full, Emit waits (and counts the wait), the
// runner stops polling, and the consumer's own bounded fetch buffer stops
// fetching. Memory use is bounded by the two buffer sizes, not by the lag.
package streams
