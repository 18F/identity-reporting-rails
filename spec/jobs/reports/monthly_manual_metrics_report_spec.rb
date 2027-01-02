# frozen_string_literal: true

require 'rails_helper'

RSpec.describe Reports::MonthlyManualMetricsReport do
  subject(:job) { described_class.new }

  let(:uploads) { {} }
  let(:transactions) { instance_double(Reporting::ApiTransactionCountReport) }
  let(:active_users) { instance_double(Reporting::ActiveUsersReport) }

  before do
    allow(Identity::Hostdata).to receive(:env).and_return('int')
    allow(job).to receive(:upload_file_to_s3_bucket) do |path:, body:, content_type:|
      uploads[path] = [content_type, body]
    end
    allow(Reporting::ApiTransactionCountReport).to receive(:new).and_return(transactions)
    allow(Reporting::ActiveUsersReport).to receive(:new).and_return(active_users)
    allow(transactions).to receive(:as_table).and_return([%w[Month GPO], ['December 2026', 22]])
    allow(active_users).to receive(:as_table).and_return([['Key Metrics', 'December 2026']])
  end

  it 'saves one file per report, named for the month it covers' do
    job.perform(Date.new(2026, 12, 15))

    december = Time.utc(2026, 12, 1)
    expect(Reporting::ApiTransactionCountReport).to have_received(:new).
      with(time_range: december...Time.utc(2027, 1, 1))
    expect(Reporting::ActiveUsersReport).to have_received(:new).with(month: december)

    transactions_path =
      'int/monthly-api-transaction-counts/2026/2026-12.monthly-api-transaction-counts.csv'
    expect(uploads).to eq(
      transactions_path => ['text/csv', "Month,GPO\nDecember 2026,22\n"],
      'int/monthly-active-users/2026/2026-12.monthly-active-users.csv' =>
        ['text/csv', "Key Metrics,December 2026\n"],
    )
  end

  it 'reports on last month by default' do
    travel_to(Time.utc(2027, 1, 3, 6)) { job.perform }

    expect(uploads.keys).to all(include('2026-12'))
  end

  it 'refuses a month that is not over' do
    travel_to(Time.utc(2026, 12, 31)) do
      expect { job.perform(Date.new(2026, 12, 1)) }.to raise_error(ArgumentError, /December 2026/)
    end
    expect(uploads).to be_empty
  end
end
