require 'rails_helper'
require 'factory_bot'

RSpec.describe LogsColumnExtractorJob, type: :job do
  let(:logs_job) { LogsColumnExtractorJob.new }
  let(:uuids) { ['07324b45-e043-45cd-8d17-33e8cc8c54e0', '07324b45-e043-45cd-8d17-33e8cc8c54e1'] }

  describe 'concurrency key' do
    it 'locks per logs target table' do
      job = LogsColumnExtractorJob.new('events')

      expect(job.good_job_concurrency_key).to eq('LogsColumnExtractorJob-default-logs-events')
    end
  end

  describe 'enqueue concurrency' do
    before do
      allow(described_class).to receive(:queue_adapter).
        and_return(GoodJob::Adapter.new(execution_mode: :external))
    end

    it 'rejects another job for a table that already has a queued job' do
      described_class.perform_later('events')

      expect { expect(described_class.perform_later('events')).to eq(false) }.
        not_to change(GoodJob::Job, :count)
    end

    it 'rejects another job for a table that already has a running job' do
      job = described_class.perform_later('events')
      record = GoodJob::Job.find(job.provider_job_id)
      record.update!(performed_at: Time.current)

      record.with_advisory_lock do
        expect { expect(described_class.perform_later('events')).to eq(false) }.
          not_to change(GoodJob::Job, :count)
      end
    end

    it 'allows another table while an extractor is running' do
      job = described_class.perform_later('events')
      record = GoodJob::Job.find(job.provider_job_id)
      record.update!(performed_at: Time.current)

      record.with_advisory_lock do
        expect { described_class.perform_later('production') }.
          to change(GoodJob::Job, :count).by(1)
      end
    end

    it 'allows the next job for a table after the previous job finishes' do
      job = described_class.perform_later('events')
      GoodJob::Job.find(job.provider_job_id).update!(finished_at: Time.current)

      expect { described_class.perform_later('events') }.
        to change(GoodJob::Job, :count).by(1)
    end
  end

  describe '#perform' do
    context 'when target table name is not recognized' do
      it 'confirm the job will not run' do
        allow(Rails.logger).to receive(:info).and_call_original
        msg = {
          job: 'LogsColumnExtractorJob',
          job_id: logs_job.job_id,
          success: false,
          message: 'Invalid table name',
          schema_name: 'logs',
          source_table_name: 'unextracted_random_name',
        }.to_json
        expect(Rails.logger).to receive(:info).with(msg)
        logs_job.perform('random_name')
      end
    end

    context 'when no data in tables' do
      ['events', 'production'].each do |table_name|
        it "logs a successful no-op with the job ID for #{table_name}" do
          messages = []
          allow(Rails.logger).to receive(:info) { |message| messages << JSON.parse(message) }
          expect(DataWarehouseApplicationRecord.connection).not_to receive(:execute)

          logs_job.perform(table_name)

          expected_messages = [
            {
              'job' => 'LogsColumnExtractorJob',
              'job_id' => logs_job.job_id,
              'success' => true,
              'message' => 'Processing records from source to target. Executing queries...',
              'schema_name' => 'logs',
              'source_table_name' => "unextracted_#{table_name}",
              'target_table_name' => table_name,
            },
            {
              'job' => 'LogsColumnExtractorJob',
              'job_id' => logs_job.job_id,
              'success' => true,
              'message' => 'No source records to extract; skipping',
              'schema_name' => 'logs',
              'source_table_name' => "unextracted_#{table_name}",
            },
          ]
          expect(messages).to eq(expected_messages)
        end
      end
    end

    context 'when target table is events' do
      before do
        uuids.each do |uuid|
          FactoryBot.create(
            :unextracted_event,
            cloudwatch_timestamp: '2024-05-29T20:34:17.933Z',
            message: {
              name: 'Sign in page visited',
              properties: {
                event_properties: {
                  flash: nil,
                },
                new_event: true,
                path: '/',
                session_duration: 0.000758357,
                user_id: 'anonymous-uuid',
                locale: 'en',
                user_ip: '50.116.19.65',
                hostname: 'idp.agnes.identitysandbox.gov',
                pid: 10330,
                service_provider: nil,
                trace_id: 'Root=1-66579145-6437417b34c76feb7f9e767b',
                git_sha: '78b1b6bb',
                git_branch: 'main',
                user_agent:
                  'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36',
                browser_name: 'Chrome',
                browser_version: '101.0.4951.61',
                browser_platform_name: 'Windows',
                browser_platform_version: '10.0',
                browser_device_name: 'Unknown',
                browser_mobile: false,
                browser_bot: false,
              },
              time: '2024-05-29T20:34:13.334Z',
              id: uuid,
              visitor_id: 'c41b33a5-f48b-42b9-aabd-617cec0db776',
              visit_id: '4f67f9da-2dc3-4049-86ce-49f005441091',
              log_filename: 'events.log',
            },
          )
        end
      end
      it 'confirm the column extraction is successful' do
        allow(Rails.logger).to receive(:info).and_call_original
        msg = {
          job: 'LogsColumnExtractorJob',
          job_id: logs_job.job_id,
          success: true,
          message: 'Query executed successfully',
          schema_name: 'logs',
          source_table_name: 'unextracted_events',
          target_table_name: 'events',
        }.to_json
        expect(Rails.logger).to receive(:info).with(msg)
        logs_job.perform('events')
        query = 'Select * from logs.events;'
        query_results = DataWarehouseApplicationRecord.connection.execute(query).to_a
        expect(query_results.length).to eq(2)
        expect(query_results.first['id']).to eq(uuids.first)
        expect(query_results.last['id']).to eq(uuids.last)
        expect(query_results.first['browser_mobile']).to eq(false)
        expect(query_results.first['pid']).to eq(10330)
        expect(query_results.first['service_provider']).to eq(nil)
      end
    end

    context 'when target table is production' do
      before do
        uuids.each do |uuid|
          FactoryBot.create(
            :unextracted_production,
            cloudwatch_timestamp: '2024-04-23T15:07:11.896Z',
            message: {
              method: 'GET',
              path: '/api/health',
              format: 'html',
              controller: 'Health::HealthController',
              action: 'index',
              status: 200,
              duration: 2.31,
              git_sha: '712c0ec1',
              git_branch: 'main',
              timestamp: '2024-04-23T15:07:11Z',
              uuid: uuid,
              pid: 8932,
              user_agent: 'ELB-HealthChecker/2.0',
              ip: '100.106.65.246',
              host: '100.106.122.235',
              trace_id: nil,
            },
          )
        end
      end
      it 'confirm the column extraction is successful' do
        allow(Rails.logger).to receive(:info).and_call_original
        msg = {
          job: 'LogsColumnExtractorJob',
          job_id: logs_job.job_id,
          success: true,
          message: 'Query executed successfully',
          schema_name: 'logs',
          source_table_name: 'unextracted_production',
          target_table_name: 'production',
        }.to_json
        expect(Rails.logger).to receive(:info).with(msg)
        logs_job.perform('production')
        query = 'Select * from logs.production;'
        query_results = DataWarehouseApplicationRecord.connection.execute(query).to_a
        expect(query_results.length).to eq(2)
        expect(query_results.first['uuid']).to eq(uuids.first)
        expect(query_results.last['uuid']).to eq(uuids.last)
        expect(query_results.first['duration']).to eq(2.31)
        expect(query_results.first['git_branch']).to eq('main')
        expect(query_results.first['trace_id']).to eq(nil)
      end
    end

    context 'when error happens while executing the job' do
      before do
        uuids.each do |uuid|
          FactoryBot.create(
            :unextracted_event,
            cloudwatch_timestamp: '2024-05-29T20:34:17.933Z',
            message: {},
          )
        end
      end
      it 'confirm the column extraction is unsuccessful' do
        allow(Rails.logger).to receive(:info).and_call_original
        expect(Rails.logger).to receive(:info).with(include('PG::NotNullViolation')) do |message|
          expect(JSON.parse(message)).to include(
            'job' => 'LogsColumnExtractorJob',
            'job_id' => logs_job.job_id,
            'success' => false,
          )
        end
        logs_job.perform('events')
      end
    end

    context 'when source table has duplicate ids (within-batch deduplication)' do
      let(:duplicate_id) { '07324b45-e043-45cd-8d17-33e8cc8c54e0' }

      before do
        # Create 3 records with the same id in unextracted_events
        3.times do |i|
          FactoryBot.create(
            :unextracted_event,
            cloudwatch_timestamp: "2024-05-29T20:34:#{10 + i}.933Z",
            message: {
              name: "Event #{i}",
              properties: {
                new_event: true,
                path: "/path#{i}",
                user_id: "user-#{i}",
                locale: 'en',
                user_ip: '50.116.19.65',
                hostname: 'idp.agnes.identitysandbox.gov',
                pid: 10330 + i,
              },
              time: "2024-05-29T20:34:#{10 + i}.334Z",
              id: duplicate_id,
              visitor_id: 'c41b33a5-f48b-42b9-aabd-617cec0db776',
              visit_id: '4f67f9da-2dc3-4049-86ce-49f005441091',
              log_filename: 'events.log',
            },
          )
        end
      end

      it 'inserts only one record when multiple records have the same id' do
        logs_job.perform('events')

        query = "SELECT * FROM logs.events WHERE id = '#{duplicate_id}';"
        query_results = DataWarehouseApplicationRecord.connection.execute(query).to_a

        # Should only insert the first occurrence (row_num = 1)
        expect(query_results.length).to eq(1)
        expect(query_results.first['id']).to eq(duplicate_id)
      end

      it 'deletes all duplicate records from source table after processing' do
        logs_job.perform('events')

        query = 'SELECT COUNT(*) as count FROM logs.unextracted_events;'
        count = DataWarehouseApplicationRecord.connection.exec_query(query).first['count']

        # All 3 duplicate records should be deleted from source
        expect(count).to eq(0)
      end
    end

    context 'when verifying source table cleanup' do
      before do
        uuids.each do |uuid|
          FactoryBot.create(
            :unextracted_event,
            cloudwatch_timestamp: '2024-05-29T20:34:17.933Z',
            message: {
              name: 'Test event',
              properties: {
                new_event: true,
                path: '/',
                locale: 'en',
                user_ip: '50.116.19.65',
                hostname: 'idp.agnes.identitysandbox.gov',
                pid: 10330,
              },
              time: '2024-05-29T20:34:13.334Z',
              id: uuid,
              visitor_id: 'c41b33a5-f48b-42b9-aabd-617cec0db776',
              visit_id: '4f67f9da-2dc3-4049-86ce-49f005441091',
              log_filename: 'events.log',
            },
          )
        end
      end

      it 'removes processed records from unextracted_events table' do
        # Verify records exist before processing
        before_count = DataWarehouseApplicationRecord.connection.exec_query(
          'SELECT COUNT(*) as count FROM logs.unextracted_events;',
        ).first['count']
        expect(before_count).to eq(2)

        logs_job.perform('events')

        # Verify records removed after processing
        after_count = DataWarehouseApplicationRecord.connection.exec_query(
          'SELECT COUNT(*) as count FROM logs.unextracted_events;',
        ).first['count']
        expect(after_count).to eq(0)
      end

      it 'inserts the correct number of records into target table' do
        logs_job.perform('events')

        target_count = DataWarehouseApplicationRecord.connection.exec_query(
          'SELECT COUNT(*) as count FROM logs.events;',
        ).first['count']
        expect(target_count).to eq(2)
      end
    end

    context 'when extracting the historical events staging table' do
      let(:connection) { DataWarehouseApplicationRecord.connection }
      let(:historical_job) { LogsColumnExtractorJob.new }

      def log_messages
        messages = []
        allow(Rails.logger).to receive(:info) { |message| messages << JSON.parse(message) }
        messages
      end

      before do
        connection.execute('CREATE SCHEMA IF NOT EXISTS historical_logs')
        connection.execute('CREATE TABLE logs.historical_events (LIKE logs.events)')
        connection.execute(<<~SQL)
          CREATE TABLE historical_logs.unextracted_historical_events (
            message JSONB,
            cloudwatch_timestamp TIMESTAMP
          )
        SQL
        uuids.each do |uuid|
          connection.execute(
            ActiveRecord::Base.sanitize_sql_array(
              [
                'INSERT INTO historical_logs.unextracted_historical_events ' \
                'VALUES (?::jsonb, ?)',
                { id: uuid, name: 'Sign in page visited', properties: { pid: 10330 } }.to_json,
                '2024-10-11 20:34:17',
              ],
            ),
          )
        end
      end

      it 'extracts into logs.historical_events and leaves logs.events alone' do
        messages = log_messages

        historical_job.perform('historical_events', 'historical_logs')

        expect(messages.last).to include(
          'success' => true,
          'message' => 'Query executed successfully',
          'schema_name' => 'historical_logs',
          'source_table_name' => 'unextracted_historical_events',
          'target_table_name' => 'historical_events',
        )
        rows = connection.exec_query('SELECT id, name, pid FROM logs.historical_events ORDER BY id')
        expect(rows.map { |row| row['id'] }).to eq(uuids)
        expect(rows.first['name']).to eq('Sign in page visited')
        expect(rows.first['pid']).to eq(10330)
        expect(connection.exec_query('SELECT COUNT(*) AS c FROM logs.events').first['c']).to eq(0)
      end

      it 'removes extracted rows from the staging table' do
        historical_job.perform('historical_events', 'historical_logs')

        count = connection.exec_query(
          'SELECT COUNT(*) AS c FROM historical_logs.unextracted_historical_events',
        ).first['c']
        expect(count).to eq(0)
      end

      it 'rejects the historical source in the default logs schema' do
        messages = log_messages

        historical_job.perform('historical_events')

        expect(messages.last).to include('success' => false, 'message' => 'Invalid table name')
        count = connection.exec_query('SELECT COUNT(*) AS c FROM logs.historical_events').first['c']
        expect(count).to eq(0)
      end

      it 'rejects a live source in the historical schema' do
        messages = log_messages

        historical_job.perform('events', 'historical_logs')

        expect(messages.last).to include('success' => false, 'message' => 'Invalid table name')
      end

      it 'rejects schemas outside the allowlist' do
        messages = log_messages

        historical_job.perform('events', 'idp')

        expect(messages.last).to include('success' => false, 'message' => 'Invalid table name')
      end

      it 'keys concurrency on the target table so it cannot collide with events' do
        job = LogsColumnExtractorJob.new('historical_events', 'historical_logs')

        expect(job.good_job_concurrency_key).
          to eq('LogsColumnExtractorJob-default-logs-historical_events')
      end
    end
  end
end
