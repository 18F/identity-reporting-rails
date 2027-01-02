# frozen_string_literal: true

module Reporting
  # Counts the people who went to a partner in the last 12 months, and how many partners each used
  # on average. People who deleted their account in the same 12 months are left out.
  class ActiveUsersReport
    attr_reader :time_range

    # @param [Date] month any day in the last month of the 12
    def initialize(month:)
      finish = month.to_date.in_time_zone('UTC').beginning_of_month.next_month
      @time_range = finish.prev_year...finish
    end

    # @return [Array<Array>]
    def as_table
      row = connection.select_all(query).to_a.first

      [
        ['Key Metrics', time_range.end.prev_month.strftime('%B %Y')],
        ['Reuse rate', row['average_partners']&.to_f],
        ['Rolling active users, 12 months', row['active_users'].to_i],
      ]
    end

    def query
      <<~SQL
        WITH user_partner_pairs AS (
          SELECT DISTINCT returns.user_id, returns.service_provider_id
          FROM marts.int_sp_return_logs AS returns
          WHERE #{in_range('returns.returned_at')}
            AND NOT EXISTS (
              SELECT 1
              FROM marts.stg_idp__deleted_users AS deleted
              WHERE deleted.deleted_user_id = returns.user_id
                AND #{in_range('deleted.deleted_at')}
            )
        )
        SELECT
          COUNT(DISTINCT user_id) AS active_users,
          ROUND(COUNT(*)::decimal / NULLIF(COUNT(DISTINCT user_id), 0), 4) AS average_partners
        FROM user_partner_pairs
      SQL
    end

    private

    def in_range(column)
      start, finish = [time_range.begin, time_range.end].map do |time|
        connection.quote(time.strftime('%Y-%m-%d %H:%M:%S'))
      end
      "#{column} >= #{start} AND #{column} < #{finish}"
    end

    def connection
      DataWarehouseApplicationRecord.connection
    end
  end
end
