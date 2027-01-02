# frozen_string_literal: true

require 'csv'
require 'reporting/active_users_report'
require 'reporting/api_transaction_count_report'

module Reports
  # Makes the monthly numbers that Team Data otherwise queries and types into sheets by hand.
  #
  # To make them again for an earlier month:
  #   Reports::MonthlyManualMetricsReport.perform_now(Date.new(2026, 12, 1))
  class MonthlyManualMetricsReport < BaseReport
    API_TRANSACTION_COUNTS = 'monthly-api-transaction-counts'
    ACTIVE_USERS = 'monthly-active-users'

    # @param [Date] month any day in the month to report on
    def perform(month = Time.zone.today.prev_month)
      start = month.to_date.in_time_zone('UTC').beginning_of_month
      finish = start.next_month
      raise ArgumentError, "#{start.strftime('%B %Y')} isn't over yet" if finish.future?

      save_table(API_TRANSACTION_COUNTS, start) do
        Reporting::ApiTransactionCountReport.new(time_range: start...finish).as_table
      end
      save_table(ACTIVE_USERS, start) do
        Reporting::ActiveUsersReport.new(month: start).as_table
      end
    end

    private

    # Files are named for the month they cover, not the day they were made, so making one again
    # replaces it.
    def save_table(name, month, &)
      table = transaction_with_timeout(&)
      path = "#{generate_base_s3_path(directory: name)}#{month.strftime('%Y/%Y-%m')}.#{name}.csv"
      body = CSV.generate { |csv| table.each { |row| csv << row } }
      upload_file_to_s3_bucket(path:, body:, content_type: 'text/csv')
    end
  end
end
