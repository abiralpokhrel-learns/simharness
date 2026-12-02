# consumer_sink

Reference pipeline with planted bugs, built in M5.

Nodes: `producer`, `broker` (partitioned log and committed offsets, durable on its disk),
`consumer` (reads batches, transforms, writes the sink, commits), and `sink` (row store,
durable on its disk).

Variants: `correct`, `commit_before_write`, `non_idempotent_write`, `no_fsync_sink`.
