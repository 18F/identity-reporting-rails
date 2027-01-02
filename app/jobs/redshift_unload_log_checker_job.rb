class RedshiftUnloadLogCheckerJob < ApplicationJob
  queue_as :admin # Requires superuser to read STL_UNLOAD_LOG

  def perform
    fetch_data_from_redshift
  end

  private

  def fetch_data_from_redshift
    build_params = {
      line_count_threshold: Identity::Hostdata.config.unload_line_count_threshold,
      five_minutes_ago: 5.minutes.ago.utc.strftime('%Y-%m-%d %H:%M'),
    }
    # Redshift writes one row for each file, and an UNLOAD usually writes many files, so add up the
    # rows of each query. Use the time it ended, because a large UNLOAD can run longer than the time
    # between two runs of this job.
    query = format(<<~SQL, build_params)
      SELECT userid, MIN(start_time) AS start_time, MAX(end_time) AS end_time,
             SUM(line_count) AS line_count, MIN(path) AS s3_path, query AS query_id
      FROM stl_unload_log
      GROUP BY userid, query
      HAVING SUM(line_count) > %{line_count_threshold}
        AND MAX(end_time) > '%{five_minutes_ago}'
      ORDER BY query
    SQL

    result = DataWarehouseApplicationRecord.connection.exec_query(query).to_a
    if result.present?
      merge_result = result.map do |row|
        {
          userid: row['userid'],
          starttime: row['start_time'].strftime('%Y-%m-%d %H:%M'),
          endtime: row['end_time'].strftime('%Y-%m-%d %H:%M'),
          s3_path: row['s3_path'],
          query_id: row['query_id'],
          line_count: row['line_count'].to_i,
        }
      end
      log_info(
        "RedshiftUnloadLogCheckerJob: Found #{result.count} unload logs above threshold", false,
        data: merge_result
      )
    else
      log_info('RedshiftUnloadLogCheckerJob: No unload logs found above threshold', true)
    end
  end

  def log_info(message, success, additional_info = {})
    Rails.logger.info(
      {
        job: self.class.name,
        success: success,
        message: message,
      }.merge(additional_info).to_json,
    )
  end
end
