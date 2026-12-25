# Erasing a deleted account from PostHog

When an account wipe completes, backend-sync asks PostHog to delete the person with all events and
session recordings. The wipe never waits for PostHog. Code:
`services/users/account_analytics_erasure.py` and `database/account_deletion_analytics.py`.

## How it runs

1. The write that completes a wipe sets `analytics_erase_due_at` on `account_deletions/{uid}`. A
   deletion that had finished before this shipped never gets the field, also when the T+7 check or a
   late VM makes its wipe run again.
2. Every five minutes one backend-sync instance sends the due accounts, at most 25 per pass.
3. Right before each request it checks that the marker still says `completed`, that nobody can sign in
   with the id, and that no legal hold is active. The hold gate stays closed until PostHog answers, for
   20 seconds at most. PostHog then deletes on its own: a hold placed after that comes too late.
4. The request repeats every 7 days for 90 days, and after that until one finds nobody. An app that was
   never signed out can keep sending under the old id, and PostHog then creates the person again.

**Limits**

- Events sent after the first accepted request stay in PostHog. A repeat removes the person and the
  recordings again, but PostHog queues the event deletion only once per person. Such an account gets
  `analytics_erase_returned_at` on its row and logs `outcome=returned`. Its late events need a deletion
  request by query in PostHog, which only an organization admin can make.
- Anything sent after the last request is not covered. That request is the first one more than 90 days
  after the deletion (`ANALYTICS_ERASE_WATCH_PERIOD`) that finds nobody.

| Case | What happens |
| --- | --- |
| PostHog fails or answers with an error | Retry after 5 minutes, doubling to 6 hours, without a limit |
| Active legal hold | Look again after one day |
| Somebody can sign in with the id | Send nothing, look again after 7 days |
| The marker is no longer `completed` | Stop. The next completion of the wipe starts it again |

PostHog removes the person within minutes and the events later in its own batches. Copies in its
backups expire after about two weeks for events and about 12 months for app data. Events sent without a
person profile stay: these are the events of our MCP server (`utils/mcp_analytics.py`,
`utils/mcp_daily_rollup.py`) for an account that never used an app.

## Key

| | |
| --- | --- |
| Name in PostHog | `omi-account-deletion` |
| Rights | `person:write` only, project 302298 only |
| Place | Secret Manager `POSTHOG_PERSON_ERASE_API_KEY` in the production project, pinned to version 1 |
| Reader | backend-sync, the only service with this variable |

- Before the change that names it is merged: create the secret with version 1, then give
  `backend-runtime@based-hardware.iam.gserviceaccount.com` the role
  `roles/secretmanager.secretAccessor` on this one secret. A missing version fails the deploy, and
  without the role the new backend-sync revision does not start.
- Never use a wider personal key here.
- To replace the key: add a version, change the pinned version in
  `deploy/runtime_env/prod.overlay.yaml`, deploy, then delete the old key in PostHog.
- Without the variable the job does not run, and due accounts wait.

## Watch

- `omi_scan_loop_rows_total{loop="account_analytics_erase"}`: `error` is a failed request, `progressed`
  is every other account handled, also held and stopped ones.
- `event=account_analytics_erase outcome=accepted|returned|failed|held|sign_in_exists|stopped` is logged
  for each account, without its id.
- Five failures in a row for one account, about an hour and a half, log
  `event=account_deletion_recheck_failed stage=analytics`, which the existing alert reads. The rows are
  those in `account_deletions` with `analytics_erase_failures >= 5`.
- An account that old code finished while a release was rolling out is never due. Count them once after
  the release: `wipe_completed_at` later than its start and no `analytics_erase_requests`.
- The Go deletion worker does not start this erase. Add it there before that worker completes real wipes.

After the key is in place, delete a QA account that has events. Its row must show
`analytics_erase_requests: 1`, and PostHog must no longer find the person after a few minutes.

## Other services

| Service | What stays after a wipe | Erased by the wipe |
| --- | --- | --- |
| Stripe | Customer and payment records | No: the subscription is cancelled, payment records are kept |
| Intercom | Contact with id, email, name and support chats | No |
| Klaviyo | Profile with id, email, name and push token | No |
| Superwall | Account id and the attributes sent with it | No |
| Firebase Crashlytics | Account id on crash reports, until Google's retention ends | No |
| Twilio | Verified caller ids | Yes |
