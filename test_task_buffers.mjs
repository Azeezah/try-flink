import assert from 'node:assert/strict';
import {test} from 'node:test';
import {loadMissingQueueSizes, taskBuffers} from './static/task-buffers.mjs';

function task(id, inputs, input, output) {
  return {id, name: id, inputs, parallelism: 1, subtasks: [{input_queue_bytes: input, output_queue_bytes: output}]};
}

test('local task-to-task buffers use each upstream queue once, including unioned outputs', () => {
  const source = task('source', [], 0, 8192);
  const window = task('window', ['source'], 0, 16384);
  const sink = task('sink', ['window', 'window'], 0, 0);
  const flink = {cluster: {taskmanagers: 1}, vertices: [source, window, sink]};
  const rows = taskBuffers(flink);
  assert.deepEqual(rows.get('source'), {name: 'source', out: 8192});
  assert.deepEqual(rows.get('window'), {name: 'window', in: 8192, out: 16384});
  assert.deepEqual(rows.get('sink'), {name: 'sink', in: 16384});

  source.subtasks[0].output_queue_bytes = 0;
  window.subtasks[0].output_queue_bytes = null;
  const missing = taskBuffers(flink);
  assert.equal(missing.get('window').in, 0);
  assert.equal(missing.get('sink').in, null);
});

test('independent input gauges and complete parallel subtask totals', () => {
  const source = task('source', [], 0, 10);
  const sink = task('sink', ['source'], 4, 0);
  source.parallelism = 2;
  const flink = {cluster: {taskmanagers: 2}, vertices: [source, sink]};
  assert.equal(taskBuffers(flink).get('source').out, null);
  source.subtasks.push({output_queue_bytes: 20});
  const rows = taskBuffers(flink);
  assert.equal(rows.get('source').out, 30);
  assert.equal(rows.get('sink').in, 4);
});

test('an older dashboard reads missing queue gauges from Flink and preserves zero and unknown', async () => {
  const flink = {job: {id: 'job'}, cluster: {taskmanagers: 1}, vertices: [
    task('source', [], 0, 0), task('window', ['source'], 0, 0), task('sink', ['window'], null, null),
  ]};
  for (const vertex of flink.vertices.slice(0, 2)) vertex.subtasks = [{subtask: 0}];
  const reads = [];
  await loadMissingQueueSizes(flink, 'http://localhost:8081', async url => {
    reads.push(url.pathname);
    assert.equal(url.searchParams.get('get'), 'buffers.inputQueueSize,buffers.outputQueueSize');
    if (url.pathname.includes('/window/')) throw new Error('Subtask is restarting');
    return {ok: true, json: async () => [{id: 'buffers.outputQueueSize', value: '0'}]};
  });
  assert.deepEqual(reads, [
    '/jobs/job/vertices/source/subtasks/0/metrics', '/jobs/job/vertices/window/subtasks/0/metrics',
  ]);
  const rows = taskBuffers(flink);
  assert.equal(rows.get('source').out, 0);
  assert.deepEqual(rows.get('window'), {name: 'window', in: 0, out: null});
  assert.equal(rows.get('sink').in, null);
});
