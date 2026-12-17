require 'rails_helper'
require 'rake'

RSpec.describe 'historical_logs:extract', type: :task do
  before(:all) do
    Rake.application.rake_require('tasks/historical_logs')
    Rake::Task.define_task(:environment)
  end

  let(:task) { Rake::Task['historical_logs:extract'] }
  let(:connection) { DataWarehouseApplicationRecord.connection }
  let(:ids) { ['07324b45-e043-45cd-8d17-33e8cc8c54e0', '07324b45-e043-45cd-8d17-33e8cc8c54e1'] }

  def create_staging_table
    connection.execute('CREATE SCHEMA IF NOT EXISTS historical_logs')
    connection.execute(<<~SQL)
      CREATE TABLE historical_logs.unextracted_historical_events (
        message JSONB,
        cloudwatch_timestamp TIMESTAMP
      )
    SQL
  end

  def insert_staged(message)
    connection.execute(
      ActiveRecord::Base.sanitize_sql_array(
        ['INSERT INTO historical_logs.unextracted_historical_events VALUES (?::jsonb, ?)',
         message.to_json, '2024-10-11 20:34:17'],
      ),
    )
  end

  def target_table_exists?
    connection.exec_query(
      "SELECT 1 FROM information_schema.tables " \
      "WHERE table_schema = 'logs' AND table_name = 'historical_events'",
    ).any?
  end

  def count(table)
    connection.exec_query("SELECT COUNT(*) AS c FROM #{table}").first['c']
  end

  before do
    allow($stdout).to receive(:puts)
  end

  after { task.reenable }

  context 'when the staging table does not exist' do
    it 'aborts with a pointer to the notebook' do
      expect { task.invoke }.to raise_error(SystemExit).and output(/notebook/).to_stderr
    end
  end

  context 'when the staging table exists' do
    before do
      create_staging_table
      ids.each { |id| insert_staged(id: id, name: 'Sign in page visited') }
    end

    it 'extracts staged rows into logs.historical_events and empties staging' do
      task.invoke

      expect(count('logs.historical_events')).to eq(2)
      expect(count('historical_logs.unextracted_historical_events')).to eq(0)
      expect(count('logs.events')).to eq(0)
    end

    it 'runs the duplicate check on the extracted table' do
      expect(DuplicateRowCheckerJob).to receive(:perform_now).with('historical_events', 'logs')

      task.invoke
    end

    it 'only reports counts on a dry run' do
      expect(LogsColumnExtractorJob).not_to receive(:perform_now)

      task.invoke('dry_run')

      expect(count('historical_logs.unextracted_historical_events')).to eq(2)
      expect(target_table_exists?).to eq(false)
    end

    it 'creates the target table when it is missing' do
      expect(target_table_exists?).to eq(false)

      task.invoke

      expect(target_table_exists?).to eq(true)
    end

    it 'keeps rows already in an existing target table' do
      connection.execute('CREATE TABLE logs.historical_events (LIKE logs.events)')
      connection.execute("INSERT INTO logs.historical_events (id) VALUES ('existing')")

      task.invoke

      expect(count('logs.historical_events')).to eq(3)
    end

    it 'rejects an unknown mode' do
      expect { task.invoke('go') }.to raise_error(SystemExit).and output(/unknown mode/).to_stderr
    end

    it 'aborts and extracts nothing when a staged row has no id' do
      # The target id column is NOT NULL, so one id-less row fails the whole extraction
      # transaction and every staged row stays in place.
      insert_staged(name: 'No id on this event')

      expect { task.invoke }.to raise_error(SystemExit).and output(/3 rows remain/).to_stderr
      expect(count('logs.historical_events')).to eq(0)
      expect(count('historical_logs.unextracted_historical_events')).to eq(3)
    end

    it 'does not start while another run holds the lock' do
      allow(HistoricalLogs).to receive(:with_lock).and_return(false)
      expect(LogsColumnExtractorJob).not_to receive(:perform_now)

      expect { task.invoke }.to raise_error(SystemExit).and output(/holds the lock/).to_stderr
    end
  end

  context 'when staging is empty' do
    before { create_staging_table }

    it 'skips the extractor' do
      expect(LogsColumnExtractorJob).not_to receive(:perform_now)

      task.invoke
    end
  end
end
