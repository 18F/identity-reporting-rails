require 'rails_helper'
require 'factory_bot'

RSpec.describe DuplicateRowCheckerJob, type: :job do
  let(:idp_job) { DuplicateRowCheckerJob.new }
  let(:logs_job) { DuplicateRowCheckerJob.new }

  describe 'concurrency key' do
    it 'locks per schema and table' do
      job = DuplicateRowCheckerJob.new('events', 'logs')

      expect(job.good_job_concurrency_key).to eq('DuplicateRowCheckerJob-admin-logs-events')
    end
  end

  describe '#perform' do
    context 'when there are duplicate articles' do
      before do
        2.times do
          FactoryBot.create(:article, id: 1, title: 'Duplicate Title', content: 'Duplicate Content')
        end
      end

      it 'logs a warning' do
        expected_message = 'DuplicateRowCheckerJob: Found 1 duplicate(s) in "idp"."articles"'
        expect(Rails.logger).to receive(:warn).with(expected_message)
        idp_job.perform('articles', 'idp')
      end
    end

    context 'when there are duplicate events' do
      before do
        2.times do
          FactoryBot.create(:event, id: 1, name: 'Duplicate Title')
        end
      end

      it 'logs a warning' do
        expected_message = 'DuplicateRowCheckerJob: Found 1 duplicate(s) in "logs"."events"'
        expect(Rails.logger).to receive(:warn).with(expected_message)
        logs_job.perform('events', 'logs')
      end
    end

    context 'when there are no duplicate articles' do
      before do
        FactoryBot.create(:article, id: 1, title: 'Unique Title', content: 'Unique Content')
      end

      it 'does not log a warning' do
        expect(Rails.logger).not_to receive(:warn)
        idp_job.perform('articles', 'idp')
      end
    end

    context 'when there are no duplicate events' do
      before do
        FactoryBot.create(:event, id: '1', name: 'Sign in page2 visited')
      end

      it 'does not log a warning' do
        expect(Rails.logger).not_to receive(:warn)
        logs_job.perform('events', 'logs')
      end
    end

    context 'with logs.historical_events' do
      before do
        DataWarehouseApplicationRecord.connection.execute(
          'CREATE TABLE logs.historical_events (LIKE logs.events)',
        )
        2.times do
          DataWarehouseApplicationRecord.connection.execute(
            "INSERT INTO logs.historical_events (id, name) VALUES ('1', 'Duplicate')",
          )
        end
      end

      it 'still checks it when asked explicitly' do
        expected_message =
          'DuplicateRowCheckerJob: Found 1 duplicate(s) in "logs"."historical_events"'
        expect(Rails.logger).to receive(:warn).with(expected_message)
        logs_job.perform('historical_events', 'logs')
      end

      it 'skips it in the recurring run' do
        travel_to(Time.zone.local(2026, 1, 3, 2, 0, 0)) do
          expect(Rails.logger).not_to receive(:warn).with(/historical_events/)
          described_class.new.perform
        end
      end
    end

    context 'when performed without table arguments' do
      before do
        allow(SchemaTableService).to receive(:generate_schema_table_hash).and_return(
          'logs' => ['events'],
          'idp' => ['articles'],
        )
        allow(DataWarehouseApplicationRecord.connection).to receive(:columns).and_return(
          [instance_double(ActiveRecord::ConnectionAdapters::Column, name: 'id')],
        )
        allow(DataWarehouseApplicationRecord.connection).to receive(:exec_query).and_return(
          ActiveRecord::Result.new([], []),
        )
      end

      it 'runs duplicate checks for logs and idp on Saturday' do
        travel_to(Time.zone.local(2026, 1, 3, 2, 0, 0)) do
          expect(DataWarehouseApplicationRecord.connection).to receive(:exec_query).twice
          described_class.new.perform
        end
      end

      it 'runs duplicate checks for idp only when not Saturday' do
        travel_to(Time.zone.local(2026, 1, 5, 2, 0, 0)) do
          expect(DataWarehouseApplicationRecord.connection).to receive(:exec_query).once
          described_class.new.perform
        end
      end
    end
  end
end
