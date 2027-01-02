# frozen_string_literal: true

require 'rails_helper'
require 'reporting/active_users_report'

RSpec.describe Reporting::ActiveUsersReport do
  subject(:report) { described_class.new(month: Date.new(2026, 12, 15)) }

  let(:connection) { DataWarehouseApplicationRecord.connection }

  # dbt makes these tables, so the test database doesn't have them.
  before do
    connection.execute(<<~SQL)
      CREATE SCHEMA IF NOT EXISTS marts;
      CREATE TABLE marts.int_sp_return_logs (
        user_id bigint, service_provider_id bigint, returned_at timestamp
      );
      CREATE TABLE marts.stg_idp__deleted_users (deleted_user_id bigint, deleted_at timestamp);
    SQL
  end

  def visit(user_id, service_provider_id, at)
    connection.execute(<<~SQL)
      INSERT INTO marts.int_sp_return_logs
      VALUES (#{user_id}, #{service_provider_id}, #{connection.quote(at)})
    SQL
  end

  def delete_account(user_id, at)
    connection.execute(<<~SQL)
      INSERT INTO marts.stg_idp__deleted_users
      VALUES (#{user_id || 'NULL'}, #{connection.quote(at)})
    SQL
  end

  it 'counts each person once and averages the partners they used' do
    visit(1, 10, '2026-02-01')
    visit(1, 10, '2026-03-01')
    visit(1, 11, '2026-03-01')
    visit(2, 10, '2026-12-31 23:59:59')

    expect(report.as_table).to eq(
      [
        ['Key Metrics', 'December 2026'],
        ['Reuse rate', 1.5],
        ['Rolling active users, 12 months', 2],
      ],
    )
  end

  it 'covers the 12 months that end with the month' do
    visit(1, 10, '2025-12-31 23:59:59')
    visit(2, 10, '2026-01-01')
    visit(3, 10, '2027-01-01')

    expect(report.as_table.last.last).to eq(1)
  end

  it 'leaves out people who deleted their account in those 12 months' do
    visit(1, 10, '2026-02-01')
    visit(2, 10, '2026-02-01')
    visit(3, 10, '2026-02-01')
    delete_account(1, '2026-06-01')
    delete_account(2, '2027-01-02')
    delete_account(nil, '2026-06-01')

    expect(report.as_table.last.last).to eq(2)
  end

  it 'has no reuse rate when nobody was active' do
    expect(report.as_table.map(&:last)).to eq(['December 2026', nil, 0])
  end
end
