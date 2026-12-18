// Unless explicitly stated otherwise all files in this repository are licensed
// under the Apache-2.0 License.
// This product includes software developed at Datadog (https://www.datadoghq.com/)
// Copyright 2026-Present Datadog, Inc.

const label = 'external';

async function isMember(fetchMembership, apiURL, org, username, token) {
  const url = `${apiURL}/orgs/${encodeURIComponent(org)}/members/${encodeURIComponent(username)}`;
  const response = await fetchMembership(url, {
    headers: {
      accept: 'application/vnd.github+json',
      authorization: `Bearer ${token}`,
      'X-GitHub-Api-Version': '2026-03-10',
    },
    // GitHub redirects callers without organization access to the public endpoint.
    redirect: 'manual',
  });

  if (response.status === 204) {
    return true;
  }
  if (response.status === 404) {
    return false;
  }
  throw new Error(`Organization membership check returned HTTP ${response.status}`);
}

async function ensureLabel(issues, repo) {
  try {
    await issues.getLabel({ ...repo, name: label });
    return;
  } catch (error) {
    if (error.status !== 404) {
      throw error;
    }
  }

  try {
    await issues.createLabel({
      ...repo,
      name: label,
      color: '1d76db',
      description: 'Opened by a contributor outside the organization',
    });
  } catch (error) {
    const alreadyExists = error.status === 422 && error.response?.data?.errors?.some(
      (detail) => detail.code === 'already_exists',
    );
    if (!alreadyExists) {
      throw error;
    }
  }
}

module.exports = async function labelExternalContributions({
  github,
  repo,
  apiURL,
  membershipToken,
  fetchMembership = globalThis.fetch,
}) {
  const { pulls, issues } = github.rest;
  const openPulls = await github.paginate(pulls.list, { ...repo, state: 'open', per_page: 100 });
  const membership = new Map();
  const changes = [];

  // Verify all authors before changing any labels.
  for (const pull of openPulls) {
    if (pull.user?.type !== 'User' || !pull.user.login) {
      continue;
    }
    const username = pull.user.login;
    if (!membership.has(username)) {
      membership.set(username, await isMember(fetchMembership, apiURL, repo.owner, username, membershipToken));
    }
    const external = !membership.get(username);
    const hasLabel = pull.labels.some(({ name }) => name.toLowerCase() === label);
    if (external !== hasLabel) {
      changes.push({ number: pull.number, external });
    }
  }

  if (changes.some(({ external }) => external)) {
    await ensureLabel(issues, repo);
  }
  for (const { number, external } of changes) {
    const pull = { ...repo, issue_number: number };
    if (external) {
      await issues.addLabels({ ...pull, labels: [label] });
    } else {
      await issues.removeLabel({ ...pull, name: label }).catch((error) => {
        if (error.status !== 404) {
          throw error;
        }
      });
    }
  }
};
