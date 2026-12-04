require 'rails_helper'

RSpec.describe WarehouseJob do
  let(:job_class) do
    Class.new(WarehouseJob) do
      def perform
        Production.maximum(:cloudwatch_timestamp)
      end
    end
  end

  before do
    stub_const('AvailabilityTestJob', job_class)
  end

  it 'skips SQL without emitting a failed-job notification' do
    allow(WarehouseAvailability).to receive(:check!).and_raise(
      WarehouseAvailability::Deferred,
      'paused',
    )
    expect(Production).not_to receive(:maximum)
    notifications = []
    subscriber = ActiveSupport::Notifications.subscribe('perform.active_job') do |*args|
      notifications << args.last
    end
    begin
      expect { AvailabilityTestJob.perform_now }.not_to raise_error
      expect(notifications.last[:exception_object]).to be_nil
    ensure
      ActiveSupport::Notifications.unsubscribe(subscriber)
    end
  end

  it 'runs normally when available' do
    allow(WarehouseAvailability).to receive(:check!)
    expect(Production).to receive(:maximum).with(:cloudwatch_timestamp)
    AvailabilityTestJob.perform_now
  end

  it 'preserves real failures' do
    allow(WarehouseAvailability).to receive(:check!)
    allow(Production).to receive(:maximum).and_raise(ActiveRecord::StatementInvalid, 'syntax error')
    expect { AvailabilityTestJob.perform_now }.to raise_error(ActiveRecord::StatementInvalid)
  end

  it 'does not guard heartbeat or QuickSight identity jobs' do
    expect(HeartbeatJob.ancestors).not_to include(WarehouseJob)
    expect(QuicksightSyncJob.ancestors).not_to include(WarehouseJob)
  end
end
