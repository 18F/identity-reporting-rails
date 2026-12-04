# Jobs

## Planned warehouse pauses

Warehouse-dependent jobs inherit from `WarehouseJob`. On sandbox hosts they
call `/usr/local/bin/warehouse-availability`, installed by identity-devops,
before execution. The shared probe reads the cluster's `WarehousePauseSchedule`
and `WarehousePauseTimezone` tags. Only `nightlypause` opts into skipping
`pausing`, `paused`, and `resuming` states. Heartbeat and QuickSight identity
sync remain independent of the warehouse. Production-account environments
(`prod`, `staging`, `dm`) retain their existing behavior.

Expected skips log `outcome: skipped` and `reason: warehouse_unavailable` without
claiming that the underlying work succeeded. They do not reschedule themselves;
the next normal cron run processes remaining work. Freshness checks also defer
during the weekday 08:00-08:30 local recovery window. Relevant connection errors
recheck availability before existing error logging; SQL and permission errors
remain failures. The infrastructure monitor independently alerts on failed resume
or missing monitor data.

Deploy identity-devops IAM, cluster tags, monitor/alarms, and the Chef-installed
probe before this app. A missing or failing probe is an actionable error, not a
silent opt-out. Direct Redshift user/masking sync and password-rotation services
also check availability and raise `WarehouseAvailability::Deferred` to their
operator when unavailable. Deployment migrations are guarded by the host launcher
and must be rerun after resume; no migration success is recorded when skipped.

## Logs extraction

`ExtractorRowCheckerEnqueueJob` starts at the configured
`extractor_row_checker_enqueue_cron` schedule. Every invocation enqueues
`PiiRowCheckerJob` for each table in the `logs` schema, even if work from a
previous invocation is still pending. Checks for target tables enqueue
`LogsColumnExtractorJob`. Per-table concurrency limits apply independently to
the checker and extractor jobs.

Extractor status messages include `job_id` for correlation. An empty source logs
`success: true` with `No source records to extract; skipping`. Caught extraction
errors log `success: false`, which matches the dedicated extractor failure
metric filter. These caught errors return normally, so inspect the application
logs rather than relying on GoodJob completion status alone.

## User Syncs (Redshift & QuickSight)

This app owns the **execution** logic for syncing users into the data
warehouse. The **configuration** (which humans exist and which AWS groups they
belong to) stays in `identity-devops`.

### Config vs. execution split

- **Config (in `identity-devops`):**
  - `terraform/master/global/users.yaml` — the source of truth for users and
    their `aws_groups`. Read locally via
    `IdentityConfig.identity_devops_users_yaml_path` (no runtime GitHub fetch).
- **Execution (in this repo):**
  - `config/redshift_config.yaml` — single source of truth for the DW role
    model shared by both syncs: `enabled_aws_groups` (which DW groups are active
    per environment), `aws_role_map` (`aws_group` → normalized DW role), and
    `role_priority` (which role wins when a user has several).
  - `config/quicksight_config.yaml` — QuickSight-specific mappings only
    (`quicksight_aws_role`, `quicksight_group`, `protected_accounts`,
    `non_human_accounts`, `default_email_domain`).
  - `quicksight_multi_account_allowlist` (an `IdentityConfig` value, set via the
    deployed `application.yml`) — `users.yaml` username → extra QS roles to
    create alongside a user's highest-priority account. It lives in deployed
    config rather than this public repo so individual usernames are not
    committed here. Defaults to `{}`.

### Redshift sync

- Service: `app/services/redshift_sync.rb`
- Job: `app/jobs/redshift_sync_job.rb` (`RedshiftSyncJob`, every 15 minutes)

### QuickSight sync

- Service: `app/services/quicksight_sync.rb`
- Job: `app/jobs/quicksight_sync_job.rb` (`QuicksightSyncJob`, every 15 minutes)

`QuicksightSync#sync`:

1. Reads `users.yaml` locally and filters users by
   `enabled_aws_groups[env_type]` (from `redshift_config.yaml`).
2. Maps each user's `aws_groups` to the highest-priority DW role and derives a
   QuickSight group (`QSAdmin`/`QSPowerUser`/`QSUser`) and QS username
   (`{role}/{email-localpart}`).
3. Diffs against the QuickSight API (`list_users`) and `register_user` +
   `create_group_membership` for new users, `delete_user` for removed ones
   (excluding protected accounts and `FullAdministrator/*`).
4. Logs a warning for any users with `*_PRO` roles (cost guard).

Each run is a full diff, so transient per-user failures self-heal on the next
run. Failures are aggregated per-user and the job raises at the end so GoodJob
marks it failed and the `reportingRails-*-failed` alert fires.

`env_type` derives `prod` for env ∈ `[prod, dm, staging]` and `sandbox`
otherwise (consistent with the Redshift sync), so `*nonprod` groups never reach
role mapping in prod.

#### Running / testing locally

QuickSight sync requires AWS credentials with QuickSight + STS access, so it is
not typically exercised end-to-end locally. To run the unit specs:

```sh
bundle exec rspec spec/services/quicksight_sync_spec.rb
bundle exec rspec spec/jobs/quicksight_sync_job_spec.rb
```

The service specs stub `Aws::QuickSight::Client`, `Aws::STS::Client`, and
`users_yaml`, so no live AWS or GitHub access is needed.

### Known follow-ups / tech debt

- **Unify the DW role model in one place.** The `aws_group` → DW role
  relationship is currently defined twice: declaratively in
  `config/redshift_config.yaml` (`aws_role_map`, consumed by
  `QuicksightSync`) and imperatively as the hardcoded
  `RedshiftMasking::UserResolver::IAM_ROLE_GROUPS` constant
  (`app/services/redshift_masking/user_resolver.rb`). These encode the same
  knowledge in two forms and can drift apart. A future change should drive
  `UserResolver` from `redshift_config.yaml`'s `aws_role_map` (or a shared
  loader) so there is a single source of truth. Verify all `UserResolver`
  consumers and the redshift masking specs when doing this.

## Backfilling flattened frd_events columns

`FraudOpsPiiDecryptJob` populates the flattened event columns (`event_type`,
`success`, `device_id`, `user_ip_address`, `agency_uuid`, `unique_session_id`)
for events ingested going forward. To populate historical rows from the retained
`message` blob, run the one-time, batched, idempotent backfill:

    bundle exec rails frd_events:backfill_columns          # default batch size 1000
    bundle exec rails frd_events:backfill_columns[5000]    # custom batch size

It only updates rows where `event_type IS NULL`, so it is safe to re-run and to
run while ingestion continues. No ingestion pause is required.
