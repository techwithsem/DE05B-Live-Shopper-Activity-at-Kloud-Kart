"""where a topic stream has read up to, as it recorded in the same transaction as its batches.

the streaming job writes the position (topic_offsets, adr 06). a new stream reads an old
one's position to start exactly where the old one stopped (RESUME_FROM), and the freshness
alert reads it to measure a topic stream's lag. no spark here, so the alert can use it too.
"""

from __future__ import annotations

import json

from kloudkart.db import connect

STREAM_POSITION = """
SELECT topic, topic_partition, next_offset FROM topic_offsets WHERE stream_name = %(stream)s
"""

# the new stream's starting point is recorded at once, as batch -1, so the alert measures
# its lag from where it really starts, even before its first batch. a stream that already
# has a position keeps it: on a restart spark carries on from the stream's own checkpoint.
RECORD_START = """
INSERT INTO topic_offsets (stream_name, topic, topic_partition, next_offset, batch_id)
SELECT %(stream)s, topic, topic_partition, next_offset, -1
FROM topic_offsets
WHERE stream_name = %(old_stream)s
ON CONFLICT (stream_name, topic, topic_partition) DO NOTHING
"""


def stream_position(stream: str) -> dict[str, dict[str, int]]:
    """the next offset to read in each partition of each topic, as the stream last wrote it.

    Returns:
        {topic: {partition: next offset}}, empty when the stream has written no batch.
    """
    with connect() as conn:
        rows = conn.execute(STREAM_POSITION, {"stream": stream}).fetchall()
    position: dict[str, dict[str, int]] = {}
    for topic, partition, offset in rows:
        position.setdefault(str(topic), {})[str(partition)] = int(offset)
    return position


def resume_position(stream: str, old_stream: str) -> str:
    """start a new stream where an old one stopped: record that start, and return it for spark.

    the old stream must be stopped first, or both would read the same messages (runbook,
    section 9).

    Returns:
        startingOffsets json, such as {"shopper-events": {"0": 4313, "1": 4184, "2": 4124}}.

    Raises:
        ValueError: the old stream has recorded no position, so there is nowhere to resume from.
    """
    position = stream_position(old_stream)
    if not position:
        msg = (
            f"RESUME_FROM={old_stream}: that stream has recorded no position in topic_offsets. "
            "check the name, or leave RESUME_FROM out to start from the oldest message kept"
        )
        raise ValueError(msg)
    with connect() as conn:
        conn.execute(RECORD_START, {"stream": stream, "old_stream": old_stream})
    return json.dumps(position, sort_keys=True)
