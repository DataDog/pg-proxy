// Unless explicitly stated otherwise all files in this repository are licensed
// under the Apache-2.0 License.
// This product includes software developed at Datadog (https://www.datadoghq.com/)
// Copyright 2026-Present Datadog, Inc.

const { ensureLabel, removeLabel } = require('./labels.cjs');

const maintainer = {
  name: 'waiting-on:maintainer',
  color: '5319e7',
  description: 'The next action is with a maintainer',
};
const contributor = {
  name: 'waiting-on:contributor',
  color: 'fbca04',
  description: 'The next action is with the pull request author',
};
const waitingLabels = [maintainer, contributor];

const openPullRequests = `
  query($owner: String!, $name: String!, $cursor: String) {
    repository(owner: $owner, name: $name) {
      pullRequests(first: 50, after: $cursor, states: OPEN) {
        pageInfo { endCursor hasNextPage }
        nodes {
          number
          author { __typename }
          isDraft
          mergeable
          mergeStateStatus
          autoMergeRequest { enabledAt }
          isInMergeQueue
          reviewDecision
          reviewRequests(first: 25) {
            totalCount
            nodes { requestedReviewer { ... on User { login } } }
          }
          latestOpinionatedReviews(first: 25) {
            totalCount
            nodes { authorCanPushToRepository author { login } state }
          }
          isCrossRepository
          headRepository { nameWithOwner }
          headRefName
          headRefOid
          labels(first: 100) { nodes { name } }
        }
      }
    }
  }
`;

async function listOpenPulls(github, repo) {
  const pulls = [];
  let cursor = null;
  do {
    const data = await github.graphql(openPullRequests, { owner: repo.owner, name: repo.repo, cursor });
    const page = data.repository.pullRequests;
    pulls.push(...page.nodes);
    cursor = page.pageInfo.hasNextPage ? page.pageInfo.endCursor : null;
  } while (cursor);
  return pulls;
}

function requestedChangesOwner(pull) {
  const { latestOpinionatedReviews: reviews, reviewRequests: requests } = pull;
  if (reviews.totalCount > reviews.nodes.length || requests.totalCount > requests.nodes.length) {
    return null;
  }

  const changes = reviews.nodes.filter(
    (review) => review.state === 'CHANGES_REQUESTED' && review.authorCanPushToRepository,
  );
  if (changes.length === 0) {
    return null;
  }

  const reviewers = new Set(requests.nodes.map((request) => request.requestedReviewer?.login));
  // A re-request for every reviewer who asked for changes is an explicit handoff.
  if (changes.every((review) => review.author?.login && reviewers.has(review.author.login))) {
    return maintainer;
  }
  return pull.author?.__typename === 'User' ? contributor : null;
}

async function needsForkApproval(github, repo, pull) {
  if (!pull.isCrossRepository || !pull.headRepository || !pull.headRefOid) {
    return false;
  }

  const runs = await github.paginate(github.rest.actions.listWorkflowRunsForRepo, {
    ...repo,
    event: 'pull_request',
    head_sha: pull.headRefOid,
    per_page: 100,
  });
  const latestByWorkflow = new Map();
  for (const run of runs) {
    // Fork runs can have an empty pull_requests list. Match their head branch
    // and repository, then use the newest run for each workflow.
    if (run.head_repository?.full_name !== pull.headRepository.nameWithOwner ||
        run.head_branch !== pull.headRefName ||
        (run.pull_requests.length > 0 && !run.pull_requests.some(({ number }) => number === pull.number))) {
      continue;
    }
    const previous = latestByWorkflow.get(run.workflow_id);
    if (!previous || previous.id < run.id) {
      latestByWorkflow.set(run.workflow_id, run);
    }
  }
  return [...latestByWorkflow.values()].some(
    (run) => run.status === 'action_required' || run.conclusion === 'action_required',
  );
}

async function waitingOn(github, repo, pull) {
  if (pull.isDraft || pull.mergeable === 'CONFLICTING') {
    return pull.author?.__typename === 'User' ? contributor : null;
  }
  if (pull.reviewDecision === 'CHANGES_REQUESTED') {
    return requestedChangesOwner(pull);
  }
  if (pull.reviewDecision === 'APPROVED' && pull.mergeStateStatus === 'CLEAN') {
    return pull.autoMergeRequest || pull.isInMergeQueue ? null : maintainer;
  }
  if (pull.reviewDecision === 'REVIEW_REQUIRED' ||
      (pull.reviewDecision === null && pull.reviewRequests.totalCount > 0)) {
    return maintainer;
  }
  return await needsForkApproval(github, repo, pull) ? maintainer : null;
}

async function automatedLabels(github, pull, current) {
  if (current.length === 0) {
    return [];
  }

  const events = await github.paginate(github.rest.issues.listEvents, { ...pull, per_page: 100 });
  const latest = new Map();
  for (const event of events) {
    if (event.event === 'labeled' && current.includes(event.label.name.toLowerCase())) {
      const name = event.label.name.toLowerCase();
      const previous = latest.get(name);
      if (!previous || previous.id < event.id) {
        latest.set(name, event);
      }
    }
  }
  return current.filter((name) => latest.get(name)?.actor?.login === 'github-actions[bot]');
}

module.exports = async function labelWaitingOn({ github, repo }) {
  const pulls = await listOpenPulls(github, repo);
  const { issues } = github.rest;
  const changes = [];
  for (const pull of pulls) {
    const issue = { ...repo, issue_number: pull.number };
    const current = pull.labels.nodes
      .map(({ name }) => name.toLowerCase())
      .filter((name) => waitingLabels.some((label) => label.name === name));
    const automated = await automatedLabels(github, issue, current);
    // Labels set by maintainers can record informal requests. They take priority
    // until removed. Also preserve labels with no recorded application event.
    const next = automated.length === current.length ? await waitingOn(github, repo, pull) : null;
    const add = next && !current.includes(next.name) ? next.name : null;
    const remove = automated.filter((name) => name !== next?.name);
    if (add || remove.length > 0) {
      changes.push({ issue, add, remove });
    }
  }

  for (const label of waitingLabels) {
    if (changes.some(({ add }) => add === label.name)) {
      await ensureLabel(issues, repo, label);
    }
  }
  for (const { issue, add, remove } of changes) {
    for (const name of remove) {
      await removeLabel(issues, issue, name);
    }
    if (add) {
      await issues.addLabels({ ...issue, labels: [add] });
    }
  }
};
