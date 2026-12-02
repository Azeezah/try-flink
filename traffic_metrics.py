"""Fixed-width traffic samples shared by the simulator and dashboard."""

import os
import struct

# The header is "traffic metrics v1" + 3 reserved bytes.
HEADER = b'TRFM\x01\x00\x00\x00'
# The record is little-endian: UTC epoch seconds (float64), then four unsigned 32-bit counts.
RECORD = struct.Struct('<dIIII')


def pack_sample(sample, wall_time):
    return RECORD.pack(
        wall_time, sample['expected'], sample['attempted'], sample['acked'], sample['errors']
    )


def read_recent(path, limit=900):
    """Read only the requested tail, excluding a record still being written."""
    if limit < 0:
        raise ValueError('Sample limit must be nonnegative')
    try:
        with open(path, 'rb', buffering=0) as metrics_file:
            header = metrics_file.read(len(HEADER))
            if len(header) < len(HEADER):
                # Silently return an empty file as there are no metrics available yet.
                # The file is only partially written.
                return HEADER
            if header != HEADER:
                raise ValueError('Unsupported traffic metrics format')
            end = metrics_file.seek(0, os.SEEK_END)
            complete_records = max(0, (end - len(HEADER)) // RECORD.size)
            count = min(limit, complete_records)
            metrics_file.seek(len(HEADER) + (complete_records - count) * RECORD.size)
            data = metrics_file.read(count * RECORD.size)
            # A new simulation can truncate the file during a dashboard refresh.
            return HEADER + data[:len(data) // RECORD.size * RECORD.size]
    except FileNotFoundError:
        # Silently return an empty file as there are no metrics available yet.
        return HEADER


def read_range(path, start=None, end=None, window_seconds=900, points=600):
    """Return min/max samples for a time range, using bounded memory."""
    if points < 1 or window_seconds <= 0:
        raise ValueError('Points and window must be positive')

    try:
        with open(path, 'rb', buffering=0) as metrics_file:
            header = metrics_file.read(len(HEADER))
            if len(header) < len(HEADER):
                return {'series': {}, 'available_start': None, 'available_end': None, 'sample_count': 0}
            if header != HEADER:
                raise ValueError('Unsupported traffic metrics format')

            end_offset = metrics_file.seek(0, os.SEEK_END)
            record_count = max(0, (end_offset - len(HEADER)) // RECORD.size)
            if not record_count:
                return {'series': {}, 'available_start': None, 'available_end': None, 'sample_count': 0}

            metrics_file.seek(len(HEADER))
            first_record = metrics_file.read(RECORD.size)
            if len(first_record) != RECORD.size:
                return {'series': {}, 'available_start': None, 'available_end': None, 'sample_count': 0}
            first = RECORD.unpack(first_record)[0]
            metrics_file.seek(len(HEADER) + (record_count - 1) * RECORD.size)
            latest_record = metrics_file.read(RECORD.size)
            if len(latest_record) != RECORD.size:
                return {'series': {}, 'available_start': first, 'available_end': None, 'sample_count': 0}
            latest = RECORD.unpack(latest_record)[0]
            selected_end = min(float(end) if end is not None else latest, latest)
            selected_start = max(float(start) if start is not None else selected_end - window_seconds, first)
            if selected_start > selected_end:
                return {
                    'series': {}, 'available_start': first, 'available_end': latest,
                    'start': selected_start, 'end': selected_end, 'sample_count': 0,
                }

            bucket_width = max((selected_end - selected_start) / points, 1e-9)
            buckets = {}
            sample_count = 0
            metrics_file.seek(len(HEADER))
            chunk_size = RECORD.size * 4096
            while True:
                chunk = metrics_file.read(chunk_size)
                if not chunk:
                    break
                usable = len(chunk) - len(chunk) % RECORD.size
                for offset in range(0, usable, RECORD.size):
                    sample = RECORD.unpack_from(chunk, offset)
                    timestamp, expected, attempted, acked, _errors = sample
                    if timestamp < selected_start or timestamp > selected_end:
                        continue
                    sample_count += 1
                    index = min(points - 1, int((timestamp - selected_start) / bucket_width))
                    bucket = buckets.setdefault(index, {})
                    for name, value in (('expected', expected), ('attempted', attempted), ('acked', acked)):
                        extrema = bucket.setdefault(name, [None, None])
                        if extrema[0] is None or value < extrema[0][1]:
                            extrema[0] = (timestamp, value)
                        if extrema[1] is None or value > extrema[1][1]:
                            extrema[1] = (timestamp, value)

            series = {}
            for name in ('expected', 'attempted', 'acked'):
                by_time = {}
                for bucket in buckets.values():
                    for point in bucket[name]:
                        if point is not None:
                            by_time[point[0]] = point[1]
                series[name] = [{'time': timestamp, 'value': value} for timestamp, value in sorted(by_time.items())]
            return {
                'series': series,
                'available_start': first,
                'available_end': latest,
                'start': selected_start,
                'end': selected_end,
                'sample_count': sample_count,
            }
    except FileNotFoundError:
        return {'series': {}, 'available_start': None, 'available_end': None, 'sample_count': 0}
