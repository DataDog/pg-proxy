// Unless explicitly stated otherwise all files in this repository are licensed
// under the Apache-2.0 License.
// This product includes software developed at Datadog (https://www.datadoghq.com/)
// Copyright 2026-Present Datadog, Inc.

async function ensureLabel(issues, repo, label) {
  try {
    await issues.getLabel({ ...repo, name: label.name });
    return;
  } catch (error) {
    if (error.status !== 404) {
      throw error;
    }
  }

  try {
    await issues.createLabel({ ...repo, ...label });
  } catch (error) {
    const alreadyExists = error.status === 422 && error.response?.data?.errors?.some(
      (detail) => detail.code === 'already_exists',
    );
    if (!alreadyExists) {
      throw error;
    }
  }
}

async function removeLabel(issues, pull, name) {
  try {
    await issues.removeLabel({ ...pull, name });
  } catch (error) {
    if (error.status !== 404) {
      throw error;
    }
  }
}

module.exports = { ensureLabel, removeLabel };
