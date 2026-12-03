import assert from 'node:assert/strict';
import {test} from 'node:test';
import {taskBuffers} from './frontend/src/lib/taskBuffers.js';

function task(id, inputs, input, output) {
  return {id, name: id, inputs, parallelism: 1, subtasks: [{input_queue_bytes: input, output_queue_bytes: output}]};
}

function rowById(rows, id) {
  return rows.find(row => row.id === id);
}

test('local task-to-task buffers count each upstream queue once', () => {
  const source = task('source', [], 0, 8192);
  const window = task('window', ['source'], 0, 16384);
  const sink = task('sink', ['window', 'window'], 0, 0);
  const flink = {cluster: {taskmanagers: 1}, vertices: [source, window, sink]};
  let rows = taskBuffers(flink);
  assert.equal(rowById(rows, 'source').out, 8192);
  assert.equal(rowById(rows, 'window').in, 8192);
  assert.equal(rowById(rows, 'window').out, 16384);
  assert.equal(rowById(rows, 'sink').in, 16384);

  source.subtasks[0].output_queue_bytes = 0;
  window.subtasks[0].output_queue_bytes = null;
  rows = taskBuffers(flink);
  assert.equal(rowById(rows, 'window').in, 0);
  assert.equal(rowById(rows, 'sink').in, null);
});

test('uses per-subtask input gauges and requires complete parallel output totals', () => {
  const source = task('source', [], 0, 10);
  const sink = task('sink', ['source'], 4, 0);
  source.parallelism = 2;
  const flink = {cluster: {taskmanagers: 2}, vertices: [source, sink]};
  assert.equal(rowById(taskBuffers(flink), 'source').out, null);
  source.subtasks.push({output_queue_bytes: 20});
  const rows = taskBuffers(flink);
  assert.equal(rowById(rows, 'source').out, 30);
  assert.equal(rowById(rows, 'sink').in, 4);
});
