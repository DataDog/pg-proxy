// Unless explicitly stated otherwise all files in this repository are licensed
// under the Apache-2.0 License.
// This product includes software developed at Datadog (https://www.datadoghq.com/)
// Copyright 2026-Present Datadog, Inc.

const assert = require('node:assert/strict');
const test = require('node:test');
const labelExternalContributions = require('./label.cjs');

const repo = { owner: 'example-org', repo: 'example-project' };
const label = 'external';

function pull(number, login, labelNames = [], type = 'User') {
  return {
    number,
    user: login ? { login, type } : null,
    labels: labelNames.map((name) => ({ name })),
  };
}

function fixture(pulls, statuses, { labelExists = true, createError } = {}) {
  const checks = [];
  const added = [];
  const removed = [];
  const created = [];
  const list = () => {};
  return {
    checks,
    added,
    removed,
    created,
    run: () => labelExternalContributions({
      repo,
      apiURL: 'https://api.example.com',
      membershipToken: 'example-token',
      fetchMembership: async (url, options) => {
        const path = new URL(url).pathname;
        const username = path.split('/').at(-1);
        assert.equal(new URL(url).origin, 'https://api.example.com');
        assert.equal(path, `/orgs/example-org/members/${username}`);
        assert.equal(options.redirect, 'manual');
        assert.equal(options.headers.authorization, 'Bearer example-token');
        assert.ok(Object.hasOwn(statuses, username), `Unexpected membership lookup for ${username}`);
        checks.push(username);
        return { status: statuses[username] };
      },
      github: {
        paginate: async (method, options) => {
          assert.equal(method, list);
          assert.deepEqual(options, { ...repo, state: 'open', per_page: 100 });
          return pulls;
        },
        rest: {
          pulls: { list },
          issues: {
            getLabel: async (options) => {
              assert.deepEqual(options, { ...repo, name: label });
              if (!labelExists) {
                throw Object.assign(new Error('Missing label'), { status: 404 });
              }
            },
            createLabel: async (options) => {
              assert.equal(options.name, label);
              created.push(options);
              if (createError) {
                throw createError;
              }
            },
            addLabels: async (options) => added.push(options),
            removeLabel: async (options) => removed.push(options),
          },
        },
      },
    }),
  };
}

test('labels nonmembers and removes the label from verified members', async () => {
  const { run, checks, added, removed, created } = fixture([
    pull(1, 'outside', ['bug']),
    pull(2, 'member', [label, 'bug']),
    pull(3, 'outside', [label]),
    pull(4, 'member'),
    pull(5, 'example-bot', [], 'Bot'),
    pull(6, null),
    pull(7, 'outside'),
  ], { outside: 404, member: 204 });

  await run();

  assert.deepEqual(checks, ['outside', 'member']);
  assert.deepEqual(added, [
    { ...repo, issue_number: 1, labels: [label] },
    { ...repo, issue_number: 7, labels: [label] },
  ]);
  assert.deepEqual(removed, [{ ...repo, issue_number: 2, name: label }]);
  assert.deepEqual(created, []);
});

test('leaves labels alone if the membership endpoint redirects or denies access', async () => {
  for (const status of [302, 403, 429, 500]) {
    const { run, added, removed, created } = fixture([
      pull(1, 'outside'),
      pull(2, 'unknown', [label]),
    ], { outside: 404, unknown: status }, { labelExists: false });

    await assert.rejects(run, { message: `Organization membership check returned HTTP ${status}` });
    assert.deepEqual(added, []);
    assert.deepEqual(removed, []);
    assert.deepEqual(created, []);
  }
});

test('creates the label when needed and tolerates concurrent creation', async () => {
  const alreadyExists = Object.assign(new Error('Duplicate label'), {
    status: 422,
    response: { data: { errors: [{ code: 'already_exists' }] } },
  });
  for (const createError of [undefined, alreadyExists]) {
    const { run, added, created } = fixture([
      pull(1, 'outside'),
    ], { outside: 404 }, { labelExists: false, createError });

    await run();

    assert.equal(created.length, 1);
    assert.deepEqual(added, [{ ...repo, issue_number: 1, labels: [label] }]);
  }
});
