# frozen_string_literal: true

namespace :historical_logs do
  module HistoricalLogs
    STAGING_SCHEMA = 'historical_logs'
    STAGING_TABLE = 'unextracted_historical_events'
    TARGET_SCHEMA = 'logs'
    TARGET_TABLE = 'historical_events'
    # Session-level advisory lock on the primary (Postgres) database. Redshift has no
    # advisory locks, and perform_now bypasses GoodJob's one-job-per-key limit.
    LOCK_KEY = 'historical_logs:extract'

    module_function

    def count(connection, qualified_table)
      connection.exec_query("SELECT COUNT(*) AS c FROM #{qualified_table}").first['c']
    end

    def table_exists?(connection, schema, table)
      connection.exec_query(
        ActiveRecord::Base.sanitize_sql_array(
          ['SELECT 1 FROM information_schema.tables WHERE table_schema = ? AND table_name = ?',
           schema, table],
        ),
      ).any?
    end

    def staging_table_exists?(connection)
      table_exists?(connection, STAGING_SCHEMA, STAGING_TABLE)
    end

    def target_table_exists?(connection)
      table_exists?(connection, TARGET_SCHEMA, TARGET_TABLE)
    end

    def create_target_table(connection)
      target = "#{TARGET_SCHEMA}.#{TARGET_TABLE}"
      connection.execute("CREATE TABLE IF NOT EXISTS #{target} (LIKE #{TARGET_SCHEMA}.events)")
    end

    def with_lock
      ApplicationRecord.with_connection do |lock_connection|
        key = lock_connection.quote(LOCK_KEY)
        unless lock_connection.select_value("SELECT pg_try_advisory_lock(hashtext(#{key}))")
          return false
        end

        begin
          yield
        ensure
          lock_connection.execute("SELECT pg_advisory_unlock(hashtext(#{key}))")
        end
        true
      end
    end
  end

  desc 'Extract historical_logs.unextracted_historical_events into logs.historical_events ' \
       '(pass dry_run to only report row counts)'
  task :extract, [:mode] => :environment do |_t, args|
    dry_run = args[:mode] == 'dry_run'
    abort("unknown mode #{args[:mode].inspect} (use dry_run or omit)") if args[:mode] && !dry_run

    connection = DataWarehouseApplicationRecord.connection
    staging = "#{HistoricalLogs::STAGING_SCHEMA}.#{HistoricalLogs::STAGING_TABLE}"
    target = "#{HistoricalLogs::TARGET_SCHEMA}.#{HistoricalLogs::TARGET_TABLE}"

    log = ->(message, **data) do
      payload = { task: 'historical_logs:extract', message: message }.merge(data)
      Rails.logger.info(payload.to_json)
      puts payload.to_json
    end

    unless HistoricalLogs.staging_table_exists?(connection)
      abort("#{staging} does not exist; load it with the historical events notebook first")
    end

    redshift_user = connection.select_value('SELECT current_user')
    source_before = HistoricalLogs.count(connection, staging)
    target_before =
      HistoricalLogs.target_table_exists?(connection) ? HistoricalLogs.count(connection, target) : 0
    log.call(
      dry_run ? 'Dry run' : 'Extraction starting',
      redshift_user: redshift_user,
      source_rows: source_before,
      target_rows: target_before,
    )
    next if dry_run || source_before.zero?

    ran = HistoricalLogs.with_lock do
      HistoricalLogs.create_target_table(connection)
      LogsColumnExtractorJob.perform_now(
        HistoricalLogs::TARGET_TABLE,
        HistoricalLogs::STAGING_SCHEMA,
      )
    end
    abort('Another historical_logs:extract run holds the lock; not starting') unless ran

    # The extractor logs and swallows query errors, so verify the outcome from the data.
    source_after = HistoricalLogs.count(connection, staging)
    target_after = HistoricalLogs.count(connection, target)
    log.call(
      'Extraction finished',
      source_rows: source_after,
      target_rows: target_after,
      extracted_rows: target_after - target_before,
    )
    if source_after.positive?
      abort(
        "#{source_after} rows remain in #{staging}; the extractor failed or rows have no id. " \
        "Check the job logs for the error.",
      )
    end

    DuplicateRowCheckerJob.perform_now(HistoricalLogs::TARGET_TABLE, 'logs')
  end
end
