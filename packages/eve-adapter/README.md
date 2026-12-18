# @ewhauser/eve-ambient-eve

The official Eve ingress and delivery adapter for `@ewhauser/eve-ambient`.

```sh
pnpm add @ewhauser/eve-ambient @ewhauser/eve-ambient-eve eve@1.20.0
```

The adapter targets exactly Eve `1.20.0`, whose native channel delivery
idempotency handles retries across replay and session owner handoffs.

Eve 1.20.0 bundles Workflow 5.12.0. New runs use spec 11 on the bundled local and
Vercel Worlds. On `@ewhauser/world-celld@0.11.0`, Eve uses the World's spec 8
without an environment override. Eve sessions require atomic start hooks, so
use the asynchronous World factory and matching worker that advertises that
capability. The older celld 0.3.x line documented for standalone Ambient
workflows lacks it.

For Postgres, Eve pins `@workflow/world-postgres@5.8.0` upstream. Run its
`bootstrap` command before starting a build that upgrades the World so its
schema migrations apply. When old and new Eve workers share a Postgres queue,
set `WORKFLOW_ALLOW_SPECULATIVE_DECISIONS=0` until all workers run the new
version. See the [Workflow Worlds guide](https://eve.dev/docs/guides/deployment/workflow-worlds#use-the-postgres-world).

For self-hosted deployments without per-deployment routing, resolve pending
Eve approvals on the old version before upgrading. Eve 1.20.0 rejects answers
to sessions created by a different Eve version. See [Eve's self-hosted upgrade
guide](https://eve.dev/docs/guides/deployment/self-hosted-operations#upgrade-a-self-hosted-agent)
for session recovery and deployment routing.

## Attention route

```ts
import { createEveAttentionRoute } from "@ewhauser/eve-ambient-eve";

const eveRoute = createEveAttentionRoute({
  from: channelFrom,
  auth: wake => authForTenant(wake.tenantId),
});
```

By default, the route uses the rule's string `wake.target` as the Eve address.
Set `address` only for custom routing. Use the route in
`defineAmbientApplication({ rules, routes: [eveRoute] })`. It serializes
trusted instructions separately from untrusted evidence and maps the prepared
wake's `wakeKey` directly to Eve's `idempotencyKey`. A retry of the same
recorded wake does not start another turn while that Eve session owns the
address. Eve retains accepted delivery keys when it hands the session to a new owner.

Customize `renderMessage` only when the replacement preserves the trust
boundary and complete lineage needed by the receiving agent.

Stateful Eve channels also need initial channel state when a wake creates a
new session. Supply `state` to the generic route, or use the channel-specific
route below; the state becomes part of the prepared by-value target.

## GitHub ambient ingress

Use Eve's built-in GitHub channel directly instead of redefining GitHub webhook
schemas:

```ts
import { defineAmbientRule } from "@ewhauser/eve-ambient";
import {
  createEveGitHubAmbientChannel,
  createEveGitHubAttentionRoute,
  eveGitHubPullRequestActivity,
} from "@ewhauser/eve-ambient-eve";

const rule = defineAmbientRule({
  id: "pull-request-shepherd",
  version: "v1",
  channel: eveGitHubPullRequestActivity,
  policy,
  decide,
});

const ambient = defineAmbientApplication({
  applicationId: "engineering-agent",
  rules: [rule],
  routes: [createEveGitHubAttentionRoute({ from: githubFrom, auth })],
}).with(worldBackend);

export default createEveGitHubAmbientChannel({
  publisher: ambient,
  tenantId: context => context.repository.owner,
  credentials,
});
```

The returned value is Eve's normal `githubChannel()`. Eve verifies and
normalizes the webhook; the adapter publishes its typed `pull_request` and
`check_suite` hook values into one Ambient channel. Check suites associated
with multiple pull requests produce one stable event per PR. Other Eve GitHub
configuration, including normal comment invocation, remains available on the
same options object.

The adapter also assigns one stable Ambient partition per pull request, so the
rule's default workflow already groups all PR and check-suite activity for
that PR. Set a rule `correlationKey` only to create multiple independent
workflows inside a pull request.

Eve normally schedules inbound hooks after its HTTP acknowledgement and logs
hook failures. This adapter deliberately waits for those hooks and tracks
Ambient admission failures separately, returning `503` unless the complete
event reached durable custody. A standard `X-GitHub-Delivery` header is
therefore required. The canonical event retains Eve's full raw PR or
check-suite object along with normalized source, actor, repository, and
conversation identity. Its prepared target also carries the complete Eve
GitHub channel state required to create or resume the PR session; the GitHub
attention route validates that target and supplies the state to Eve.

## Direct dispatch

```ts
import { createEveDirectDispatchAdapter } from "@ewhauser/eve-ambient-eve";

const direct = createEveDirectDispatchAdapter({
  from: channelFrom,
  address: request => `agent:${request.tenantId}`,
  auth: request => authForTenant(request.tenantId),
});
```

Direct chat delivery is not part of the attention workflow. Configure it as
the publisher's optional `direct.adapter`. The adapter maps the request's
stable direct-dispatch key to Eve's admission key and returns an idempotent
receipt containing the matching key and input hash.

This package stores no events or workflow state. Durable correlation and
prepared-wake retry belong to the selected attention engine; durable final
admission belongs to Eve.
