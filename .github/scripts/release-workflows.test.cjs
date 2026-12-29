// Copyright (C) 2026 ScyllaDB
const {test} = require('node:test');
const assert = require('node:assert/strict');
const {readFileSync} = require('node:fs');
const {join} = require('node:path');
const {spawnSync} = require('node:child_process');
const yaml = require('js-yaml');

const root = join(__dirname, '../..');
const load = path => yaml.load(readFileSync(join(root, path), 'utf8'));
const workflows = ['release', 'release-dry-run'].map(name =>
  load(`.github/workflows/${name}.yml`));
const releasePR = load('.github/workflows/release-pr.yml');
const validation = load('.github/actions/release-validate/action.yml');
const preparation = load('.github/actions/release-prepare/action.yml');
const action = (job, name) => job.steps.find(step =>
  step.uses === `./.github/actions/${name}`);
const expanded = job => job.steps.flatMap(step => step.uses?.startsWith('./')
  ? load(`${step.uses}/action.yml`).runs.steps : [step]);

test('release entry points expose only their applicable inputs and steps', () => {
  const [release, dryRun] = workflows;
  assert.deepEqual(release.on.push, {branches: ['main'], paths: ['pom.xml']});
  assert.deepEqual(Object.keys(release.on), ['push', 'workflow_dispatch']);
  assert.deepEqual(Object.keys(dryRun.on), ['workflow_dispatch']);
  assert.deepEqual(Object.keys(release.on.workflow_dispatch.inputs), ['pr']);
  assert.equal(release.on.workflow_dispatch.inputs.pr.required, true);
  assert.deepEqual(Object.keys(dryRun.on.workflow_dispatch.inputs),
    ['release-version']);

  const drySteps = Object.values(dryRun.jobs).flatMap(expanded);
  const drySource = JSON.stringify(drySteps);
  for (const irrelevant of ['check-blockers.sh', 'github-release', 'git push',
    'action-send-mail', 'gh issue create', 'EMAIL_USERNAME', 'EMAIL_PASSWORD']) {
    assert.ok(!drySource.includes(irrelevant), irrelevant);
  }
  assert.ok(drySteps.some(step => step.run === 'python3 scripts/release/pipeline.py preview'));
  assert.ok(!drySource.includes('secrets.'));
  assert.equal(Object.keys(dryRun.jobs).length, 1);
  assert.ok(!expanded(release.jobs.release).some(step =>
    step.run?.endsWith(' release-dry-run')));
  assert.ok(expanded(release.jobs.release).some(step => step.run?.endsWith(' release')));
  for (const workflow of workflows) {
    assert.ok(!JSON.stringify(workflow).includes('inputs.dry-run'));
  }
});

test('project tests are mandatory in unsigned validation', () => {
  const [, dryRun] = workflows;
  const checks = releasePR.jobs.checks.steps.find(step =>
    step.name === 'Test and build without release credentials');
  assert.match(checks.run, /-Prelease -Dgpg.skip=true verify$/);
  assert.ok(!checks.if);
  assert.ok(!checks.env);
  assert.ok(!JSON.stringify(releasePR).includes('skipTests'));
  assert.ok(!Object.hasOwn(action(dryRun.jobs.validate, 'release-validate').with,
    'skip-tests'));
  assert.equal(validation.inputs['skip-tests'].default, 'false');
  const build = validation.runs.steps.find(step =>
    step.name === 'Validate target without release credentials');
  assert.equal(build.env.RELEASE_SKIP_TESTS, '${{ inputs.skip-tests }}');
  assert.match(build.run, /-Prelease -Dgpg.skip=true verify/);
  assert.ok(!build.if);
});

const maven = job => job.steps.filter(step =>
  step.uses?.startsWith('actions/upload-artifact@') && step.with.path.includes('release-logs'));

test('credentials are used only by the approved release job', () => {
  const [published, dryRun] = workflows;
  const {handoff, release} = published.jobs;
  const {validate} = dryRun.jobs;
  for (const job of [handoff, validate]) {
    assert.equal(job.permissions.contents, 'read');
    assert.ok(!Object.values(job.permissions).includes('write'));
    assert.ok(!job.concurrency);
    assert.ok(!job.environment);
    assert.ok(!JSON.stringify(job).includes('secrets.'));
  }
  assert.match(handoff.if, /github\.ref == 'refs\/heads\/main'$/);
  assert.equal(validate.if, "github.ref == 'refs/heads/main'");
  for (const workflow of workflows) assert.equal(workflow.permissions.contents, 'read');
  // An ordinary push must not queue behind, or replace, a waiting release.
  assert.ok(!published.concurrency);
  for (const group of [release.concurrency, dryRun.concurrency]) {
    assert.deepEqual(group, {group: 'repository-release', 'cancel-in-progress': false});
  }
  assert.equal(release.needs, 'handoff');
  assert.equal(release.environment, 'release');
  assert.ok(!JSON.stringify(release).includes('cache'));
  const prepare = action(release, 'release-prepare');
  assert.equal(prepare.with['signing-private-key'], '${{ secrets.GPG_PRIVATE_KEY }}');
  assert.equal(prepare.with['signing-passphrase'], '${{ secrets.GPG_PASSPHRASE }}');
  const validateCall = action(validate, 'release-validate');
  assert.equal(validateCall.id, 'target');
  assert.equal(validateCall.with['target-tag'], 'main');
  assert.equal(validateCall.with['release-version'], '${{ inputs.release-version }}');
  for (const job of [handoff, release, validate]) {
    assert.equal(job.steps[0].with.ref, '${{ github.sha }}');
    assert.equal(job.steps[0].with['persist-credentials'], false);
  }
  for (const job of [release, validate]) {
    assert.deepEqual(maven(job).map(step => step.with.path),
      ['${{ runner.temp }}/release-logs/stdout.log', '${{ runner.temp }}/release-logs/stderr.log']);
    assert.ok(maven(job).every(step => step.if === 'always()'));
  }
  assert.deepEqual(validate.permissions, {contents: 'read'});
  assert.equal(validation.outputs['target-sha'].value, '${{ steps.target.outputs.sha }}');
});

test('publication uses only the merged and validated release pull request', () => {
  const {handoff, release} = workflows[0].jobs;
  assert.deepEqual(handoff.permissions, {actions: 'read', contents: 'read', 'pull-requests': 'read'});
  assert.equal(handoff.outputs.release, '${{ steps.landing.outputs.release }}');
  assert.equal(release.if, "needs.handoff.outputs.release == 'true'");
  const prepare = action(release, 'release-prepare');
  assert.equal(prepare.with['target-tag'], 'release-pr');
  assert.equal(prepare.with['target-sha'], '${{ steps.landed.outputs.base }}');
  assert.equal(prepare.with['release-version'], '${{ steps.landed.outputs.version }}');
  const pushes = expanded(release).filter(step => step.run?.includes('git push'));
  assert.equal(pushes.length, 1);
  assert.match(pushes[0].run, /^gh auth setup-git\ngit push origin "refs\/tags\/\$VERSION"\n$/);
});

test('release pull requests are checked on their exact head without credentials', () => {
  assert.deepEqual(Object.keys(releasePR.on), ['pull_request']);
  assert.deepEqual(releasePR.permissions, {contents: 'read', issues: 'read'});
  const {candidate, checks, validation: gate} = releasePR.jobs;
  assert.equal(candidate.steps[0].with.ref, '${{ github.event.pull_request.base.sha }}');
  assert.equal(checks.steps[0].with.ref, '${{ needs.candidate.outputs.target }}');
  assert.deepEqual(gate.needs, Object.keys(releasePR.jobs).filter(name => name !== 'validation'));
  for (const result of Object.values(gate.steps[0].env)) {
    assert.match(result, /^\$\{\{ needs\.[a-z-]+\.result \}\}$/);
  }
  assert.equal(Object.keys(gate.steps[0].env).length, gate.needs.length);
  for (const job of Object.values(releasePR.jobs)) {
    assert.ok(!job.environment);
    assert.ok(!JSON.stringify(job).includes('secrets'));
  }
});

test('release gates recheck blockers and the source at each publication boundary', () => {
  const [release, dryRun] = workflows;
  const names = expanded(dryRun.jobs.validate).map(step => step.name);
  assert.ok(names.indexOf('Validate release inputs') < names.indexOf('Set up validation Java'));
  assert.ok(names.indexOf('Recheck main before approval') >
    names.indexOf('Validate target without release credentials'));
  const releaseSteps = release.jobs.release.steps;
  const publish = releaseSteps.findIndex(step => step.name === 'Perform release');
  assert.equal(releaseSteps[publish - 2].name, 'Recheck for open release blockers');
  assert.equal(releaseSteps[publish - 1].name, 'Require the prepared tag to match the merged PR');
  assert.equal(releaseSteps[publish - 1].if, undefined);
  assert.equal(releaseSteps[publish + 1].name, 'Push signed release tag');
  const blockers = steps => steps.filter(step => step.run?.includes('check-blockers.sh')).length;
  assert.equal(blockers(releaseSteps), 2);
  assert.equal(blockers(releasePR.jobs.checks.steps), 1);
});

test('credential policy CI has read-only permissions and pinned actions', () => {
  const policy = load('.github/workflows/release-credential-safety.yml');
  assert.deepEqual(policy.permissions, {contents: 'read'});
  assert.deepEqual(policy.on.push.branches, ['main']);
  const steps = policy.jobs['release-credential-safety'].steps;
  assert.ok(steps.some(step => step.run === 'python3 scripts/release/guard.py check'));
  for (const step of steps) {
    if (step.uses) assert.match(step.uses, /@[0-9a-f]{40}$/);
  }
});

test('shared actions use pinned dependencies and valid bash without shell input interpolation', () => {
  for (const workflow of [...workflows, releasePR]) {
    for (const job of Object.values(workflow.jobs)) {
      for (const step of job.steps) {
        if (step.uses && !step.uses.startsWith('./')) assert.match(step.uses, /@[0-9a-f]{40}$/);
        if (step.run) assert.ok(!step.run.includes('${{ inputs.'), step.name);
      }
    }
  }
  for (const composite of [validation, preparation]) {
    assert.equal(composite.runs.using, 'composite');
    for (const step of composite.runs.steps) {
      if (step.uses) assert.match(step.uses, /@[0-9a-f]{40}$/);
      if (step.run) {
        assert.equal(step.shell, 'bash');
        assert.ok(!step.run.includes('${{'), step.name);
        const parsed = spawnSync('bash', ['-n'], {input: step.run, encoding: 'utf8'});
        assert.equal(parsed.status, 0, `${step.name}: ${parsed.stderr}`);
      }
    }
  }
  const steps = preparation.runs.steps;
  const position = name => steps.findIndex(step => step.name === name);
  assert.ok(position('Checkout release target') <
    position('Check release credential safety before importing credentials'));
  assert.ok(position('Check release credential safety before importing credentials') <
    position('Reject missing or placeholder Sonatype tokens'));
  assert.ok(position('Reject missing or placeholder Sonatype tokens') <
    position('Prepare release'));
  const prepare = steps.find(step => step.name === 'Prepare release');
  assert.equal(prepare.env.RELEASE_GPG_PRIVATE_KEY, '${{ inputs.signing-private-key }}');
  assert.equal(prepare.env.MAVEN_GPG_PASSPHRASE, '${{ inputs.signing-passphrase }}');
});


test('Java 25 validation includes the existing CCM suite before approval', () => {
  for (const composite of [validation, preparation]) {
    const java = composite.runs.steps.find(step => step.uses?.startsWith('actions/setup-java@'));
    assert.equal(java.with['java-version'], '25');
    assert.ok(composite.runs.steps.some(step => step.name === 'Set up Maven 3.9.16'));
  }
  const integration = validation.runs.steps.find(step =>
    step.name === 'Run CCM integration tests without release credentials');
  assert.equal(integration.run, 'make test-integration');
  assert.equal(integration.if, "inputs.skip-tests != 'true'");
  assert.ok(!JSON.stringify(validation).includes('secrets.'));
  assert.ok(validation.runs.steps.indexOf(integration) <
    validation.runs.steps.findIndex(step => step.name === 'Recheck main before approval'));
  const checks = releasePR.jobs.checks.steps;
  assert.equal(checks.find(step => step.uses?.startsWith('actions/setup-java@')).with['java-version'], '25');
  const suite = checks.find(step =>
    step.name === 'Run CCM integration tests without release credentials');
  assert.equal(suite.run, 'make test-integration');
  assert.ok(!suite.if);
  const prepare = preparation.runs.steps.find(step => step.name === 'Prepare release');
  assert.equal(prepare.env.SONATYPE_TOKEN_USERNAME, '${{ inputs.sonatype-token-username }}');
  assert.equal(prepare.env.SONATYPE_TOKEN_PASSWORD, '${{ inputs.sonatype-token-password }}');
});


test('dry-run version input uses the documented release interface', () => {
  assert.deepEqual(workflows[1].on.workflow_dispatch.inputs['release-version'], {
    description: 'Version to preview, e.g. v1.1.0; leave empty for the next patch',
    required: false, type: 'string', default: ''
  });
});
