# Erasing a deleted account from PostHog

When an account wipe completes, backend-sync asks PostHog to delete the person with all events and
session recordings. The wipe never waits for PostHog. Code:
`services/users/account_analytics_erasure.py` and `database/account_deletion_analytics.py`.

## How it runs

1. The write that completes a wipe sets `analytics_erase_due_at` on `account_deletions/{uid}`. Wipes
   that completed before this shipped have no such field and are never picked up.
2. Every five minutes one backend-sync instance sends the due accounts, at most 25 per pass.
3. Right before each request it checks that the marker still says `completed`, that nobody can sign in
   with the id, and that no legal hold is active. The hold gate stays closed until PostHog answers.
4. The request repeats every 7 days until one after the first finds nobody. An app that was never
   signed out can keep sending under the old id, and PostHog then creates the person again.

| Case | What happens |
| --- | --- |
| PostHog fails or answers with an error | Retry after 5 minutes, doubling to 6 hours, without a limit |
| Active legal hold | Look again after one day |
| The account can sign in, or the marker is no longer `completed` | Stop. A new completed wipe starts it again |

PostHog removes the person within minutes and the events later in its own batches. Copies in its
backups expire after about two weeks for events and about 12 months for app data. Events sent without a
person profile are not covered.

## Key

| | |
| --- | --- |
| Name in PostHog | `omi-account-deletion` |
| Rights | `person:read` and `person:write`, project 302298 only |
| Place | Secret Manager `POSTHOG_PERSON_ERASE_API_KEY` in the production project, pinned to version 1 |
| Reader | backend-sync, the only service with this variable |

- Create the secret before the change that names it is merged. A missing version fails the deploy.
- Never use a wider personal key here.
- To replace the key: add a version, change the pinned version in
  `deploy/runtime_env/prod.overlay.yaml`, deploy, then delete the old key in PostHog.
- Without the variable the job does not run, and due accounts wait.

## Watch

- `omi_scan_loop_rows_total{loop="account_analytics_erase"}` counts requests by outcome.
- `event=account_analytics_erase outcome=...` is logged for each account, without its id.
- Five failures in a row for one account, about an hour and a half, log
  `event=account_deletion_recheck_failed stage=analytics`, which the existing alert reads.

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
