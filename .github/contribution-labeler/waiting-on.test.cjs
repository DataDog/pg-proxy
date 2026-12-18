// Unless explicitly stated otherwise all files in this repository are licensed
// under the Apache-2.0 License.
// This product includes software developed at Datadog (https://www.datadoghq.com/)
// Copyright 2026-Present Datadog, Inc.

const assert = require('node:assert/strict');
const test = require('node:test');
const labelWaitingOn = require('./waiting-on.cjs');

const repo = { owner: 'example-org', repo: 'example-project' };
const maintainer = 'waiting-on:maintainer';
const contributor = 'waiting-on:contributor';
const workflow = 'github-actions[bot]';

function connection(nodes) {
  return { nodes, totalCount: nodes.length };
}

function pull(number, overrides = {}) {
  return {
    number,
    author: { __typename: 'User' },
    isDraft: false,
    mergeable: 'MERGEABLE',
    mergeStateStatus: 'BLOCKED',
    reviewDecision: 'REVIEW_REQUIRED',
    reviewRequests: connection([]),
    latestOpinionatedReviews: connection([]),
    labels: { nodes: [] },
    ...overrides,
  };
}

function request(login) {
  return { requestedReviewer: { login } };
}

function changesRequested(login) {
  return { author: { login }, authorCanPushToRepository: true, state: 'CHANGES_REQUESTED' };
}

function appliedLabel(name, actor, id = 1) {
  return { event: 'labeled', id, label: { name }, actor: { login: actor } };
}

function fixture(pages, { events = {}, runs = [], missingLabels = [] } = {}) {
  const changes = [];
  const created = [];
  const cursors = [];
  const runQueries = [];
  const listEvents = () => {};
  const listWorkflowRunsForRepo = () => {};
  const github = {
    graphql: async (query, { owner, name, cursor }) => {
      assert.match(query, /states: OPEN/);
      assert.equal(owner, repo.owner);
      assert.equal(name, repo.repo);
      const page = cursors.length;
      cursors.push(cursor);
      return {
        repository: {
          pullRequests: {
            nodes: pages[page],
            pageInfo: { hasNextPage: page + 1 < pages.length, endCursor: String(page + 1) },
          },
        },
      };
    },
    paginate: async (method, options) => {
      if (method === listEvents) {
        return events[options.issue_number] ?? [];
      }
      assert.equal(method, listWorkflowRunsForRepo);
      runQueries.push(options);
      return runs;
    },
    rest: {
      actions: { listWorkflowRunsForRepo },
      issues: {
        listEvents,
        getLabel: async ({ name }) => {
          if (missingLabels.includes(name)) {
            throw Object.assign(new Error('Missing label'), { status: 404 });
          }
        },
        createLabel: async ({ name }) => created.push(name),
        addLabels: async ({ issue_number, labels }) => changes.push(['add', issue_number, ...labels]),
        removeLabel: async ({ issue_number, name }) => changes.push(['remove', issue_number, name]),
      },
    },
  };
  return { run: () => labelWaitingOn({ github, repo }), changes, created, cursors, runQueries };
}

test('routes explicit review, contributor work, and manual merge actions across all open pages', async () => {
  const reviewRequests = connection([request('reviewer')]);
  const { run, changes, created, cursors } = fixture([
    [
      pull(1, { reviewRequests }),
      pull(2, { isDraft: true, reviewRequests }),
      pull(3, { mergeable: 'CONFLICTING', reviewRequests }),
      pull(4, { reviewDecision: 'APPROVED', mergeStateStatus: 'CLEAN' }),
    ],
    [
      pull(5, { reviewDecision: 'APPROVED', mergeStateStatus: 'CLEAN', isInMergeQueue: true }),
      pull(6, { reviewDecision: 'APPROVED', mergeStateStatus: 'CLEAN', autoMergeRequest: {} }),
      pull(7),
      pull(8, { author: { __typename: 'Bot' }, isDraft: true, reviewRequests }),
      pull(9, { author: { __typename: 'Bot' }, reviewRequests }),
      pull(10, { reviewDecision: 'APPROVED', reviewRequests }),
      pull(11, { reviewDecision: null, reviewRequests }),
      pull(12, { reviewDecision: null }),
    ],
  ], { missingLabels: [contributor] });

  await run();

  assert.deepEqual(cursors, [null, '1']);
  assert.deepEqual(created, [contributor]);
  assert.deepEqual(changes, [
    ['add', 1, maintainer],
    ['add', 2, contributor],
    ['add', 3, contributor],
    ['add', 4, maintainer],
    ['add', 7, maintainer],
    ['add', 9, maintainer],
    ['add', 11, maintainer],
  ]);
});

test('hands requested changes back only after every blocking reviewer is re-requested', async () => {
  const review = {
    reviewDecision: 'CHANGES_REQUESTED',
    latestOpinionatedReviews: connection([changesRequested('reviewer'), changesRequested('other')]),
  };
  const { run, changes } = fixture([[
    pull(1, { ...review, reviewRequests: connection([request('reviewer')]) }),
    pull(2, { ...review, reviewRequests: connection([request('reviewer'), request('other')]) }),
    pull(3, { ...review, reviewRequests: { nodes: [], totalCount: 42 } }),
  ]]);

  await run();

  assert.deepEqual(changes, [['add', 1, contributor], ['add', 2, maintainer]]);
});

test('checks the latest fork workflow run for the PR head', async () => {
  const repoName = 'example-user/example-project';
  const fork = {
    reviewDecision: null,
    isCrossRepository: true,
    headRepository: { nameWithOwner: repoName },
    headRefName: 'example-branch',
    headRefOid: 'abc123',
  };
  const approval = {
    id: 1,
    workflow_id: 5,
    status: 'completed',
    conclusion: 'action_required',
    head_repository: { full_name: repoName },
    head_branch: 'example-branch',
    pull_requests: [],
  };
  for (const [runs, expected] of [
    [[approval], [['add', 1, maintainer]]],
    [[approval, { ...approval, id: 2, conclusion: 'success' }], []],
    [[{ ...approval, pull_requests: [{ number: 12 }] }], []],
    [[{ ...approval, head_repository: { full_name: 'another/example-project' } }], []],
  ]) {
    const { run, changes, runQueries } = fixture([[pull(1, fork)]], { runs });

    await run();

    assert.deepEqual(runQueries, [{ ...repo, event: 'pull_request', head_sha: 'abc123', per_page: 100 }]);
    assert.deepEqual(changes, expected);
  }
});

test('preserves manual labels, clears obsolete automated ones, and switches automated handoffs', async () => {
  const both = { nodes: [{ name: maintainer }, { name: contributor }, { name: 'external' }] };
  const waiting = { nodes: [{ name: contributor }] };
  const reviewRequests = connection([request('reviewer')]);
  const { run, changes } = fixture([[
    pull(1, { isDraft: true, labels: both }),
    pull(2, { reviewDecision: null, labels: waiting }),
    pull(3, { reviewRequests, labels: waiting }),
    pull(4, { reviewRequests, labels: waiting }),
    pull(5, { reviewRequests, labels: waiting }),
  ]], { events: {
    1: [appliedLabel(maintainer, 'reviewer'), appliedLabel(contributor, workflow)],
    2: [appliedLabel(contributor, workflow)],
    3: [appliedLabel(contributor, workflow)],
    4: [appliedLabel(contributor, 'reviewer', 9), appliedLabel(contributor, workflow, 5)],
  } });

  await run();

  assert.deepEqual(changes, [
    ['remove', 1, contributor],
    ['remove', 2, contributor],
    ['remove', 3, contributor],
    ['add', 3, maintainer],
  ]);
});
